//! Perpl replay from the recorder's archive.
//!
//! Seeds from the newest snapshot at or before the replay start, then applies
//! the archived order events after it through the recorder's own book
//! ([`PerplMarketState::apply`]), so replay reproduces exactly what the live
//! feed published. Rows map to book events through the same effect table the
//! recorder uses.
use super::*;
use crate::avro_files::{
    discover_avro_files, ensure_avro_files_cover_end, ensure_avro_files_cover_start,
};
use crate::replay::avro_cursor::read_records;
use crate::replay::continuation::ReplayContinuation;
use crate::replay::{
    ChainPosition, blockchain_attrs, canonical_market_data_config_path, collect_packets,
    decimal_field, is_after_seed_position, long_field, optional_long_field, record_fields,
    replay_incremental_start_ns, side_field, union_record_field,
};
#[cfg(feature = "profiling")]
use crate::replay::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::BlockchainAttrs;
use apache_avro::types::Value as AvroValue;

pub(crate) struct PerplHistoricalSource {
    markets: Vec<MarketConfig>,
}

/// Carried across windows of a continuous replay.
#[derive(Default)]
pub(crate) struct PerplReplayState {
    book: PerplMarketState,
    /// The open transaction's hash and the expiry its order request named,
    /// for placements archived before `OrderPlaced` recorded its own expiry.
    request_context: Option<(Option<String>, Option<u64>)>,
}

/// One archived order event, ready to apply.
struct ReplayEvent {
    at: EventAt,
    book_event: Option<BookEvent>,
}

impl PerplHistoricalSource {
    pub(crate) fn new(market_data_config: Option<PathBuf>) -> Result<Self> {
        let path = market_data_config
            .unwrap_or_else(|| canonical_market_data_config_path("perpl-market-data.json"));
        Ok(Self {
            markets: parse_markets(PerplMarketDataConfigFile::load(&path)?)?,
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
        let config = self
            .markets
            .iter()
            .find(|market| instrument_id(market).as_str() == instrument.as_str())
            .ok_or_else(|| anyhow!("no Perpl market configured for instrument {instrument}"))?;
        let start_ns = i64::try_from(start_ns).context("start_ts exceeds i64")?;
        let end_ns = i64::try_from(end_ns).context("end_ts exceeds i64")?;

        #[cfg(feature = "profiling")]
        let snapshot_read_start = replay_profile_start(profile.as_deref());
        let seed = match continuing {
            true => None,
            false => newest_snapshot(market_data_root, config, start_ns)?,
        };
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            snapshot_read_start,
            usize::from(seed.is_some()),
        );

        let mut local = PerplReplayState::default();
        let mut continuation = continuation;
        let state: &mut PerplReplayState = match continuation.as_deref_mut() {
            Some(state) => state.book::<PerplReplayState>(),
            None => &mut local,
        };
        let mut packets = Vec::new();
        let mut seed_position = None;
        let mut snapshot_start_ns = start_ns;
        if let Some((book, _, snapshot_ns)) = seed {
            let (snapshot, position) = seed_book(&mut state.book, book, config, snapshot_ns)?;
            packets.push(MarketDataPacket::new(vec![snapshot]));
            seed_position = position;
            snapshot_start_ns = snapshot_ns;
        }

        let dataset_name = format!("{instrument} order events");
        #[cfg(feature = "profiling")]
        let event_read_start = replay_profile_start(profile.as_deref());
        let mut events = read_order_events(
            market_data_root,
            config,
            replay_incremental_start_ns(seed_position, snapshot_start_ns),
            end_ns,
            seed_position.is_some(),
            &dataset_name,
            require_end_coverage,
            &mut state.request_context,
        )?;
        events.retain(|event| is_after_seed_position(seed_position, event.at.attrs.as_ref()));
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), event_read_start, events.len());

        let book = &mut state.book;
        packets.extend(collect_packets(
            events,
            |event| event.at.timestamp_ns,
            i64::MAX,
            |event| apply_event(book, config, event),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?);
        if let Some(state) = continuation {
            state.initialized = true;
        }
        Ok(packets)
    }
}

/// Seed `book` from a recovered snapshot: drop orders already expired at its
/// position, and return the snapshot update and that position.
///
/// A market that has seen no event records no position, which the snapshot
/// writes as null and the recovery parser reads back as block 0. No Perpl
/// event sits in block 0, so that means "unknown": the caller must not ask
/// the archive to cover an incremental window before the snapshot, nor let
/// the events in it replay on top of the book it seeds.
fn seed_book(
    book: &mut PerplMarketState,
    mut seed: PerplMarketState,
    config: &MarketConfig,
    snapshot_ns: i64,
) -> Result<(MarketDataUpdate, Option<ChainPosition>)> {
    let position = seed
        .last_position
        .as_ref()
        .filter(|position| position.block_number != 0)
        .map(|position| ChainPosition {
            block_number: position.block_number,
            log_index: position.log_index,
        });
    if let Some(position) = position {
        seed.prune_expired_before(config, position.block_number, snapshot_ns, None)?;
    }
    let snapshot = MarketDataUpdate::book_snapshot(seed.book_snapshot(config, snapshot_ns)?);
    *book = seed;
    Ok((snapshot, position))
}

/// Apply one archived event: first expire what can no longer show at its
/// block (orders stay executable through their expiry block), then its own
/// change, if any.
fn apply_event(
    book: &mut PerplMarketState,
    config: &MarketConfig,
    event: ReplayEvent,
) -> Result<Vec<MarketDataUpdate>> {
    let mut updates =
        book.prune_expired_before(config, event.at.block_number, event.at.timestamp_ns, None)?;
    if let Some(book_event) = event.book_event {
        updates.extend(book.apply(config, book_event, &event.at)?);
    }
    Ok(updates)
}

fn read_order_events(
    root: &Path,
    config: &MarketConfig,
    start_ns: i64,
    end_ns: i64,
    require_start_coverage: bool,
    dataset_name: &str,
    require_end_coverage: bool,
    request_context: &mut Option<(Option<String>, Option<u64>)>,
) -> Result<Vec<ReplayEvent>> {
    let partition = market_data_partition_root(root, "order_events", config.id);
    let paths = discover_avro_files(&partition, start_ns, end_ns)?;
    if require_start_coverage {
        ensure_avro_files_cover_start(&paths, start_ns, dataset_name)?;
    }
    if require_end_coverage {
        ensure_avro_files_cover_end(&paths, end_ns, dataset_name)?;
    }
    let mut events = Vec::new();
    for path in paths {
        read_order_event_file(&path, start_ns, end_ns, &mut events, request_context)?;
    }
    Ok(events)
}

/// Read one archived order-event file's rows in `[start_ns, end_ns)`.
fn read_order_event_file(
    path: &Path,
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<ReplayEvent>,
    request_context: &mut Option<(Option<String>, Option<u64>)>,
) -> Result<()> {
    read_records(path, |value| {
        let fields = record_fields(&value)?;
        let timestamp_ns = long_field(fields, "timestampNs")?;
        if timestamp_ns < start_ns || timestamp_ns >= end_ns {
            return Ok(());
        }
        let attrs = blockchain_attrs(fields)?;
        if request_context
            .as_ref()
            .is_some_and(|(tx, _)| *tx != attrs.transaction_hash)
        {
            *request_context = None;
        }
        let (index, payload) = union_record_field(fields, "payload")?;
        let kind = PayloadKind::from_union_index(index as usize)?;
        match kind {
            PayloadKind::OrderRequest => {
                *request_context = Some((
                    attrs.transaction_hash.clone(),
                    optional_u64(payload, "expiryBlock")?,
                ));
            }
            PayloadKind::OrderBatchCompleted => *request_context = None,
            _ => {}
        }
        let book_event = book_event_from_row(kind, payload, request_context)?;
        events.push(ReplayEvent {
            at: event_at(timestamp_ns, attrs),
            book_event,
        });
        Ok(())
    })
}

fn event_at(timestamp_ns: i64, attrs: BlockchainAttrs) -> EventAt {
    EventAt {
        timestamp_ns,
        block_number: attrs.block_number,
        log_index: attrs.log_index,
        attrs: Some(attrs),
    }
}

fn optional_u64(fields: &[(String, AvroValue)], name: &str) -> Result<Option<u64>> {
    optional_long_field(fields, name)?
        .map(|value| u64::try_from(value).with_context(|| format!("{name} must be non-negative")))
        .transpose()
}

fn u64_field(fields: &[(String, AvroValue)], name: &str) -> Result<u64> {
    u64::try_from(long_field(fields, name)?).with_context(|| format!("{name} must be non-negative"))
}

fn biguint_field(fields: &[(String, AvroValue)], name: &str) -> Result<BigUint> {
    decimal_field(fields, name)?
        .to_biguint()
        .with_context(|| format!("{name} must be non-negative"))
}

/// An archived decimal that older rows leave out.
fn optional_biguint_field(fields: &[(String, AvroValue)], name: &str) -> Result<Option<BigUint>> {
    let Some(value) = fields
        .iter()
        .find_map(|(field, value)| (field == name).then_some(value))
    else {
        return Ok(None);
    };
    let decimal = match value {
        AvroValue::Null => return Ok(None),
        AvroValue::Union(_, inner) => match inner.as_ref() {
            AvroValue::Null => return Ok(None),
            inner => inner,
        },
        other => other,
    };
    let AvroValue::Decimal(decimal) = decimal else {
        bail!("field {name} expected an optional decimal, got {value:?}");
    };
    let raw: BigInt = decimal.clone().into();
    raw.to_biguint()
        .map(Some)
        .with_context(|| format!("{name} must be non-negative"))
}

fn string_field(fields: &[(String, AvroValue)], name: &str) -> Result<String> {
    match fields
        .iter()
        .find_map(|(field, value)| (field == name).then_some(value))
    {
        Some(AvroValue::String(value)) => Ok(value.clone()),
        Some(AvroValue::Enum(_, value)) => Ok(value.clone()),
        Some(other) => bail!("field {name} expected string, got {other:?}"),
        None => bail!("missing field {name}"),
    }
}

/// An archived row's change to the book, by the recorder's effect table.
fn book_event_from_row(
    kind: PayloadKind,
    fields: &[(String, AvroValue)],
    request_context: &Option<(Option<String>, Option<u64>)>,
) -> Result<Option<BookEvent>> {
    let remaining_lock = kind == PayloadKind::ClearingOrder
        && string_field(fields, "reason")? == "RemainingLockBeyondBalance";
    let order = |placed: bool| -> Result<BookOrder> {
        let account_id = u64_field(fields, "accountId")?;
        let order_id = u64_field(fields, "orderId")?;
        let side = match side_field(fields, "side")? {
            Side::Buy => BookSide::Buy,
            Side::Sell => BookSide::Sell,
        };
        let has_expiry = fields.iter().any(|(name, _)| name == "expiryBlock");
        let expiry_block = match (placed, has_expiry) {
            (true, false) => request_context.as_ref().and_then(|(_, expiry)| *expiry),
            _ => optional_u64(fields, "expiryBlock")?,
        };
        // Rows do not record the order type, and replay never reads it; name
        // the plain open on the order's side.
        let order_type = match side {
            BookSide::Buy => OrderType::OpenLong,
            BookSide::Sell => OrderType::OpenShort,
        };
        Ok(BookOrder {
            account_id,
            order_id,
            order_type,
            side,
            price_raw: biguint_field(fields, "priceRaw")?,
            lot_raw: biguint_field(fields, "lotRaw")?,
            expiry_block,
        })
    };
    Ok(match book_effect(kind, remaining_lock) {
        BookEffect::Place => Some(BookEvent::Place(order(true)?)),
        BookEffect::Change => Some(BookEvent::Change(order(false)?)),
        BookEffect::Remove(source) => Some(BookEvent::Remove {
            account_id: u64_field(fields, "accountId")?,
            order_id: u64_field(fields, "orderId")?,
            source,
        }),
        BookEffect::MakerFill => Some(BookEvent::MakerFill {
            account_id: u64_field(fields, "accountId")?,
            order_id: u64_field(fields, "orderId")?,
            price_raw: biguint_field(fields, "priceRaw")?,
            filled_lot_raw: biguint_field(fields, "filledLotRaw")?,
            remaining_lot_raw: optional_biguint_field(fields, "remainingLotRaw")?,
        }),
        BookEffect::None => None,
    })
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
