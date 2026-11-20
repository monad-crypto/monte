//! Perpl replay from the recorder's archive.
//!
//! Seeds from the newest snapshot at or before the replay start, then applies
//! the archived order events after it through the recorder's own book
//! ([`PerplMarketState::apply`]), so replay reproduces exactly what the live
//! feed published. Rows map to book events through the same effect table the
//! recorder uses.
use super::*;
use crate::avro_decode::{Hex, UnscaledDecimal};
use crate::avro_files::{
    discover_avro_files, ensure_avro_files_cover_start, ensure_partition_covers_end,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
use crate::replay::{
    ChainPosition, collect_packets, is_after_seed_position, mark_received,
    replay_incremental_start_ns,
};
#[cfg(feature = "profiling")]
use crate::replay::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use algo_mm_core::{InstrumentId, Timestamp};
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};
use algo_mm_feed::BlockchainAttrs;
use serde::de::IgnoredAny;

pub(crate) struct PerplHistoricalSource;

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
    received_timestamp_ns: Option<i64>,
    book_event: Option<BookEvent>,
}

impl PerplHistoricalSource {
    /// The market `instrument` names, from its market directory's newest
    /// segment header or, for segments recorded before definitions were
    /// written, its sidecar, which holds the market's entry in the retired
    /// config.
    fn market(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<MarketConfig> {
        let stream = market_data_root
            .join(PERPL_DATA_DIR_NAME)
            .join("order_events");
        let (_, recorded) = recorded_market::<
            algo_mm_venues::perpl::definition::MarketDefinition,
            LegacyMarketEntry,
        >(&stream, instrument.as_str())?
        .ok_or_else(|| {
            anyhow!(
                "no Perpl market recorded under {} for instrument {instrument}",
                stream.display()
            )
        })?;
        match recorded {
            RecordedMarket::Definition(definition) => {
                Ok(MarketConfig::from_definition(&definition))
            }
            RecordedMarket::Legacy(legacy) => parse_legacy_market(legacy.market),
        }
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
        let config = &self.market(market_data_root, instrument)?;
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
        let mut transient = Segments::transient();
        let (state, segments) = match continuation.as_deref_mut() {
            Some(state) => state.book_and_segments::<PerplReplayState>(),
            None => (&mut local, &mut transient),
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
            segments,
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
    let snapshot =
        MarketDataUpdate::perpl_order_book_snapshot(seed.book_snapshot(config, snapshot_ns)?);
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
    mark_received(&mut updates, event.received_timestamp_ns);
    Ok(updates)
}

#[allow(clippy::too_many_arguments)]
fn read_order_events(
    segments: &mut Segments,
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
        ensure_partition_covers_end(&partition, &paths, end_ns, dataset_name)?;
    }
    segments.retain(&paths);
    let mut events = Vec::new();
    for path in &paths {
        read_order_event_rows(
            segments.rows(path)?,
            start_ns,
            end_ns,
            &mut events,
            request_context,
        )?;
    }
    Ok(events)
}

/// Read one archived order-event file's rows in `[start_ns, end_ns)`.
fn read_order_event_rows(
    rows: &[ArchivedOrderEvent],
    start_ns: i64,
    end_ns: i64,
    events: &mut Vec<ReplayEvent>,
    request_context: &mut Option<(Option<String>, Option<u64>)>,
) -> Result<()> {
    for row in rows {
        if row.timestamp_ns < start_ns || row.timestamp_ns >= end_ns {
            continue;
        }
        let attrs =
            BlockchainAttrs::new_optional(row.block_number, row.transaction_index, row.log_index)
                .with_transaction_hash(row.transaction_hash.to_hex());
        if request_context
            .as_ref()
            .is_some_and(|(tx, _)| *tx != attrs.transaction_hash)
        {
            *request_context = None;
        }
        match &row.payload {
            ArchivedPayload::OrderRequest(request) => {
                *request_context = Some((attrs.transaction_hash.clone(), request.expiry_block));
            }
            ArchivedPayload::OrderBatchCompleted(_) => *request_context = None,
            _ => {}
        }
        let book_event = book_event_from_row(&row.payload, request_context)?;
        events.push(ReplayEvent {
            at: event_at(row.timestamp_ns, attrs),
            received_timestamp_ns: row.received_timestamp_ns,
            book_event,
        });
    }
    Ok(())
}

fn event_at(timestamp_ns: i64, attrs: BlockchainAttrs) -> EventAt {
    EventAt {
        timestamp_ns,
        block_number: attrs.block_number,
        log_index: attrs.log_index,
        attrs: Some(attrs),
    }
}

/// An archived order event, as far as replay reads it.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderEvent {
    block_number: u64,
    transaction_index: Option<u64>,
    log_index: u64,
    timestamp_ns: i64,
    transaction_hash: Hex,
    payload: ArchivedPayload,
    /// Absent from rows written before the field existed.
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

/// The payload union, read by branch index in `PayloadKind` order. Branches
/// that never change the book are skipped unread.
#[derive(Deserialize)]
enum ArchivedPayload {
    OrderRequest(ArchivedOrderRequest),
    OrderPlaced(ArchivedOrder),
    OrderChanged(ArchivedOrder),
    OrderCancelled(ArchivedOrderId),
    OrderCancelledByAuthority(ArchivedOrderId),
    MakerOrderFilled(ArchivedMakerFill),
    TakerOrderFilled(IgnoredAny),
    ClearingOrder(ArchivedClearing),
    OrderPostFailed(IgnoredAny),
    UnableToCancelOrder(IgnoredAny),
    MakerOrderSettlementFailed(ArchivedOrderId),
    OrderBatchCompleted(IgnoredAny),
    PositionClosed(IgnoredAny),
    OrderExpired(ArchivedOrderId),
}

impl ArchivedPayload {
    fn kind(&self) -> PayloadKind {
        match self {
            Self::OrderRequest(_) => PayloadKind::OrderRequest,
            Self::OrderPlaced(_) => PayloadKind::OrderPlaced,
            Self::OrderChanged(_) => PayloadKind::OrderChanged,
            Self::OrderCancelled(_) => PayloadKind::OrderCancelled,
            Self::OrderCancelledByAuthority(_) => PayloadKind::OrderCancelledByAuthority,
            Self::MakerOrderFilled(_) => PayloadKind::MakerOrderFilled,
            Self::TakerOrderFilled(_) => PayloadKind::TakerOrderFilled,
            Self::ClearingOrder(_) => PayloadKind::ClearingOrder,
            Self::OrderPostFailed(_) => PayloadKind::OrderPostFailed,
            Self::UnableToCancelOrder(_) => PayloadKind::UnableToCancelOrder,
            Self::MakerOrderSettlementFailed(_) => PayloadKind::MakerOrderSettlementFailed,
            Self::OrderBatchCompleted(_) => PayloadKind::OrderBatchCompleted,
            Self::PositionClosed(_) => PayloadKind::PositionClosed,
            Self::OrderExpired(_) => PayloadKind::OrderExpired,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderRequest {
    expiry_block: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrder {
    account_id: u64,
    order_id: u64,
    side: ArchivedSide,
    price_raw: UnscaledDecimal,
    lot_raw: UnscaledDecimal,
    /// The outer `None` is a row written before the payload recorded its own
    /// expiry; the inner one is an order with no expiry.
    #[serde(default, deserialize_with = "present")]
    expiry_block: Option<Option<u64>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderId {
    account_id: u64,
    order_id: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedMakerFill {
    account_id: u64,
    order_id: u64,
    price_raw: UnscaledDecimal,
    filled_lot_raw: UnscaledDecimal,
    /// Older rows leave it out.
    remaining_lot_raw: Option<UnscaledDecimal>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedClearing {
    reason: String,
    account_id: u64,
    order_id: u64,
}

#[derive(Deserialize)]
enum ArchivedSide {
    Buy,
    Sell,
}

/// A field the writer schema has, as `Some` even when its value is null.
fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn biguint(value: &UnscaledDecimal, name: &str) -> Result<BigUint> {
    value
        .value()
        .to_biguint()
        .with_context(|| format!("{name} must be non-negative"))
}

impl ArchivedOrder {
    fn book_order(
        &self,
        placed: bool,
        request_context: &Option<(Option<String>, Option<u64>)>,
    ) -> Result<BookOrder> {
        let side = match self.side {
            ArchivedSide::Buy => BookSide::Buy,
            ArchivedSide::Sell => BookSide::Sell,
        };
        let expiry_block = match (placed, self.expiry_block) {
            (true, None) => request_context.as_ref().and_then(|(_, expiry)| *expiry),
            (_, expiry) => expiry.flatten(),
        };
        // Rows do not record the order type, and replay never reads it; name
        // the plain open on the order's side.
        let order_type = match side {
            BookSide::Buy => OrderType::OpenLong,
            BookSide::Sell => OrderType::OpenShort,
        };
        Ok(BookOrder {
            account_id: self.account_id,
            order_id: self.order_id,
            order_type,
            side,
            price_raw: biguint(&self.price_raw, "priceRaw")?,
            lot_raw: biguint(&self.lot_raw, "lotRaw")?,
            expiry_block,
        })
    }
}

/// An archived row's change to the book, by the recorder's effect table.
fn book_event_from_row(
    payload: &ArchivedPayload,
    request_context: &Option<(Option<String>, Option<u64>)>,
) -> Result<Option<BookEvent>> {
    let remaining_lock = matches!(
        payload,
        ArchivedPayload::ClearingOrder(clearing) if clearing.reason == "RemainingLockBeyondBalance"
    );
    let kind = payload.kind();
    Ok(match (book_effect(kind, remaining_lock), payload) {
        (BookEffect::Place, ArchivedPayload::OrderPlaced(order)) => {
            Some(BookEvent::Place(order.book_order(true, request_context)?))
        }
        (BookEffect::Change, ArchivedPayload::OrderChanged(order)) => {
            Some(BookEvent::Change(order.book_order(false, request_context)?))
        }
        (
            BookEffect::Remove(source),
            ArchivedPayload::OrderCancelled(order)
            | ArchivedPayload::OrderCancelledByAuthority(order)
            | ArchivedPayload::MakerOrderSettlementFailed(order)
            | ArchivedPayload::OrderExpired(order),
        ) => Some(BookEvent::Remove {
            account_id: order.account_id,
            order_id: order.order_id,
            source,
        }),
        (BookEffect::Remove(source), ArchivedPayload::ClearingOrder(clearing)) => {
            Some(BookEvent::Remove {
                account_id: clearing.account_id,
                order_id: clearing.order_id,
                source,
            })
        }
        (BookEffect::MakerFill, ArchivedPayload::MakerOrderFilled(fill)) => {
            Some(BookEvent::MakerFill {
                account_id: fill.account_id,
                order_id: fill.order_id,
                price_raw: biguint(&fill.price_raw, "priceRaw")?,
                filled_lot_raw: biguint(&fill.filled_lot_raw, "filledLotRaw")?,
                remaining_lot_raw: fill
                    .remaining_lot_raw
                    .as_ref()
                    .map(|raw| biguint(raw, "remainingLotRaw"))
                    .transpose()?,
            })
        }
        (BookEffect::None, _) => None,
        (effect, _) => bail!("Perpl {kind:?} row has no reader for {effect:?}"),
    })
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
