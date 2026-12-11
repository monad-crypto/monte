//! Aftermath Perpetuals replay from the recorder's Avro archive.
//!
//! Seeds from the newest `orderbook_snapshots` row at or before the replay
//! start, then applies every `order_events` row from checkpoints strictly
//! after the snapshot's checkpoint through the same [`PerpsBook`] and
//! [`normalize`] pipeline used by the live recorder, guaranteeing bit-for-bit
//! parity with the live feed.

use std::path::Path;

use anyhow::{Context, Result, anyhow, ensure};
use monte_core::{InstrumentId, Timestamp};
use monte_engine::{MarketDataPacket, MarketDataUpdate};
use monte_venues::aftermath_perps::definition::MarketDefinition;
use serde::Deserialize;
use serde::de::IgnoredAny;

use crate::avro_decode::RawBytes;
use crate::avro_files::{
    discover_avro_files, ensure_avro_files_cover_start, ensure_partition_covers_end,
};
use crate::replay::continuation::ReplayContinuation;
use crate::replay::recorded_markets::{RecordedMarket, recorded_market};
use crate::replay::segments::Segments;
#[cfg(feature = "profiling")]
use crate::replay::{HistoricalReplayProfile, record_replay_avro_read, replay_profile_start};
use crate::replay::{collect_packets, mark_received};

use super::DATA_DIR_NAME;
use super::book::{EventContext, PerpsBook};
use super::config::MarketConfig;
use super::events::{CanceledOrder, FilledMakerOrder, IFixed, PostedOrder};
use super::normalize;
use super::recover::{market_data_partition_root, newest_snapshot};

pub(crate) struct AftermathPerpsHistoricalSource;

/// Carried across windows of a continuous replay.
#[derive(Default)]
pub(crate) struct AftermathPerpsReplayState {
    book: PerpsBook,
}

impl AftermathPerpsHistoricalSource {
    fn market(&self, market_data_root: &Path, instrument: &InstrumentId) -> Result<MarketConfig> {
        let stream = market_data_root.join(DATA_DIR_NAME).join("order_events");
        let (_, recorded) =
            recorded_market::<MarketDefinition, IgnoredAny>(&stream, instrument.as_str())?
                .ok_or_else(|| {
                    anyhow!(
                        "no AFPERPS market recorded under {} for instrument {instrument}",
                        stream.display()
                    )
                })?;
        match recorded {
            RecordedMarket::Definition(definition) => MarketConfig::from_definition(&definition),
            RecordedMarket::Legacy(_) => {
                anyhow::bail!("AFPERPS does not use legacy sidecars for {instrument}")
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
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
            false => newest_snapshot(market_data_root, &config.clearing_house_id, start_ns)?,
        };
        #[cfg(feature = "profiling")]
        record_replay_avro_read(
            profile.as_deref_mut(),
            snapshot_read_start,
            usize::from(seed.is_some()),
        );

        let mut local = AftermathPerpsReplayState::default();
        let mut continuation = continuation;
        let mut transient = Segments::transient();
        let (state, segments) = match continuation.as_deref_mut() {
            Some(state) => state.book_and_segments::<AftermathPerpsReplayState>(),
            None => (&mut local, &mut transient),
        };

        let mut packets = Vec::new();
        let mut seed_checkpoint = None;
        let mut snapshot_start_ns = start_ns;
        if let Some(recovered) = seed {
            state.book = recovered.book;
            let snapshot_ts = u64::try_from(recovered.timestamp_ns).with_context(|| {
                format!("negative snapshot timestamp {}", recovered.timestamp_ns)
            })?;
            packets.push(MarketDataPacket::new(vec![normalize::order_book_snapshot(
                &config.instrument,
                snapshot_ts,
                &state.book,
            )]));
            seed_checkpoint = Some(recovered.checkpoint);
            snapshot_start_ns = recovered.timestamp_ns;
        }

        let dataset_name = format!("{instrument} order events");
        #[cfg(feature = "profiling")]
        let event_read_start = replay_profile_start(profile.as_deref());
        let events = read_order_events(
            segments,
            market_data_root,
            config,
            snapshot_start_ns,
            end_ns,
            seed_checkpoint,
            &dataset_name,
            require_end_coverage,
        )?;
        #[cfg(feature = "profiling")]
        record_replay_avro_read(profile.as_deref_mut(), event_read_start, events.len());

        let book = &mut state.book;
        packets.extend(collect_packets(
            events,
            |event| event.timestamp_ns,
            i64::MAX,
            |event| apply_replay_event(book, config, event),
            #[cfg(feature = "profiling")]
            profile.as_deref_mut(),
        )?);
        if let Some(state) = continuation {
            state.initialized = true;
        }
        Ok(packets)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ArchivedOrderEvent {
    event_type: ArchivedEventType,
    transaction_digest: String,
    transaction_index: i64,
    timestamp_ns: i64,
    order_id: String,
    account_id: i64,
    taker_account_id: Option<i64>,
    client_order_id: Option<String>,
    size_raw: i64,
    remaining_size_raw: Option<i64>,
    canceled_size_raw: Option<i64>,
    maker_fees: Option<RawBytes>,
    pnl: Option<RawBytes>,
    mark_price: Option<RawBytes>,
    integrator_fee_paid_usd: Option<RawBytes>,
    cancelation_reason: Option<i32>,
    reduce_only: Option<bool>,
    expiration_timestamp_ms: Option<i64>,
    integrator_id: Option<i64>,
    integrator_fee_rate: Option<i64>,
    book_price_raw: Option<i64>,
    checkpoint: i64,
    event_index: i64,
    event_sub_index: i64,
    #[serde(default)]
    received_timestamp_ns: Option<i64>,
}

#[derive(Clone, Copy, Deserialize)]
enum ArchivedEventType {
    #[serde(rename = "PostedOrder")]
    Posted,
    #[serde(rename = "CanceledOrder")]
    Canceled,
    #[serde(rename = "FilledMakerOrder")]
    FilledMaker,
}

struct ReplayEvent {
    ctx: EventContext,
    timestamp_ns: i64,
    sub_index: u32,
    received_timestamp_ns: Option<i64>,
    payload: ReplayPayload,
}

enum ReplayPayload {
    Posted(PostedOrder),
    Canceled(CanceledOrder),
    FilledMaker(FilledMakerOrder),
}

fn non_negative_u64(value: i64, field: &str) -> Result<u64> {
    u64::try_from(value).with_context(|| format!("negative {field} ({value})"))
}

fn decode_ifixed(bytes: Option<&RawBytes>, field: &str) -> Result<IFixed> {
    match bytes {
        Some(raw) => {
            let slice = raw.as_slice();
            ensure!(
                slice.len() == 32,
                "{field} expected 32 bytes, got {}",
                slice.len()
            );
            let mut arr = [0u8; 32];
            arr.copy_from_slice(slice);
            Ok(IFixed(arr))
        }
        None => Ok(IFixed([0u8; 32])),
    }
}

fn parse_optional_u64_str(value: Option<&str>, field: &str) -> Result<Option<u64>> {
    value
        .map(|s| {
            s.parse::<u64>()
                .with_context(|| format!("invalid {field} {s:?}"))
        })
        .transpose()
}

fn to_replay_event(row: &ArchivedOrderEvent, config: &MarketConfig) -> Result<ReplayEvent> {
    let checkpoint = non_negative_u64(row.checkpoint, "checkpoint")?;
    let transaction_index = non_negative_u64(row.transaction_index, "transactionIndex")?;
    let event_index = non_negative_u64(row.event_index, "eventIndex")?;
    let sub_index = u32::try_from(row.event_sub_index)
        .with_context(|| format!("invalid eventSubIndex {}", row.event_sub_index))?;
    let timestamp_u64 = non_negative_u64(row.timestamp_ns, "timestampNs")?;
    let order_id: u128 = row
        .order_id
        .parse()
        .with_context(|| format!("invalid orderId {:?}", row.order_id))?;
    let account_id = non_negative_u64(row.account_id, "accountId")?;
    let size_raw = non_negative_u64(row.size_raw, "sizeRaw")?;
    let client_order_id = parse_optional_u64_str(row.client_order_id.as_deref(), "clientOrderId")?;
    let book_price = row
        .book_price_raw
        .map(|v| non_negative_u64(v, "bookPriceRaw"))
        .transpose()?;
    let integrator_id = row
        .integrator_id
        .map(|v| u32::try_from(v).with_context(|| format!("invalid integratorId {v}")))
        .transpose()?;

    let payload = match row.event_type {
        ArchivedEventType::Posted => ReplayPayload::Posted(PostedOrder {
            market: config.market_id,
            account_id,
            order_id,
            client_order_id,
            order_size: size_raw,
            reduce_only: row.reduce_only.unwrap_or(false),
            expiration_timestamp_ms: row
                .expiration_timestamp_ms
                .map(|v| non_negative_u64(v, "expirationTimestampMs"))
                .transpose()?,
            integrator_id,
            integrator_fee_rate: row
                .integrator_fee_rate
                .map(|v| u32::try_from(v).with_context(|| format!("invalid integratorFeeRate {v}")))
                .transpose()?
                .unwrap_or(0),
            mark_price: decode_ifixed(row.mark_price.as_ref(), "markPrice")?,
            book_price,
        }),
        ArchivedEventType::Canceled => ReplayPayload::Canceled(CanceledOrder {
            market: config.market_id,
            account_id,
            size: size_raw,
            order_id,
            client_order_id,
            cancelation_reason: row
                .cancelation_reason
                .map(|v| u8::try_from(v).with_context(|| format!("invalid cancelationReason {v}")))
                .transpose()?
                .unwrap_or(0),
            book_price,
        }),
        ArchivedEventType::FilledMaker => {
            let taker_account_id = non_negative_u64(
                row.taker_account_id
                    .context("FilledMakerOrder row missing takerAccountId")?,
                "takerAccountId",
            )?;
            let remaining_size = non_negative_u64(
                row.remaining_size_raw
                    .context("FilledMakerOrder row missing remainingSizeRaw")?,
                "remainingSizeRaw",
            )?;
            let canceled_size = non_negative_u64(
                row.canceled_size_raw
                    .context("FilledMakerOrder row missing canceledSizeRaw")?,
                "canceledSizeRaw",
            )?;
            let cancelation_reason = row
                .cancelation_reason
                .map(|v| u8::try_from(v).with_context(|| format!("invalid cancelationReason {v}")))
                .transpose()?;
            ReplayPayload::FilledMaker(FilledMakerOrder {
                market: config.market_id,
                maker_account_id: account_id,
                taker_account_id,
                order_id,
                client_order_id,
                filled_size: size_raw,
                remaining_size,
                canceled_size,
                cancelation_reason,
                pnl: decode_ifixed(row.pnl.as_ref(), "pnl")?,
                maker_fees: decode_ifixed(row.maker_fees.as_ref(), "makerFees")?,
                mark_price: decode_ifixed(row.mark_price.as_ref(), "markPrice")?,
                integrator_id,
                integrator_fee_paid_usd: decode_ifixed(
                    row.integrator_fee_paid_usd.as_ref(),
                    "integratorFeePaidUsd",
                )?,
            })
        }
    };

    Ok(ReplayEvent {
        ctx: EventContext {
            timestamp_ns: timestamp_u64,
            checkpoint,
            transaction_index,
            event_index,
            transaction_digest: row.transaction_digest.clone(),
        },
        timestamp_ns: row.timestamp_ns,
        sub_index,
        received_timestamp_ns: row.received_timestamp_ns,
        payload,
    })
}

#[allow(clippy::too_many_arguments)]
fn read_order_events(
    segments: &mut Segments,
    root: &Path,
    config: &MarketConfig,
    start_ns: i64,
    end_ns: i64,
    seed_checkpoint: Option<u64>,
    dataset_name: &str,
    require_end_coverage: bool,
) -> Result<Vec<ReplayEvent>> {
    let partition = market_data_partition_root(root, "order_events", &config.clearing_house_id);
    let paths = discover_avro_files(&partition, start_ns, end_ns)?;
    if seed_checkpoint.is_some() {
        ensure_avro_files_cover_start(&paths, start_ns, dataset_name)?;
    }
    if require_end_coverage {
        ensure_partition_covers_end(&partition, &paths, end_ns, dataset_name)?;
    }
    segments.retain(&paths);
    let mut events = Vec::new();
    for path in &paths {
        let rows: &[ArchivedOrderEvent] = segments.rows(path)?;
        for row in rows {
            if row.timestamp_ns < start_ns || row.timestamp_ns >= end_ns {
                continue;
            }
            let cp = non_negative_u64(row.checkpoint, "checkpoint")?;
            if seed_checkpoint.is_some_and(|seed_cp| cp <= seed_cp) {
                continue;
            }
            events.push(to_replay_event(row, config)?);
        }
    }
    Ok(events)
}

fn apply_replay_event(
    book: &mut PerpsBook,
    config: &MarketConfig,
    event: ReplayEvent,
) -> Result<Vec<MarketDataUpdate>> {
    let update = match event.payload {
        ReplayPayload::Posted(order) => {
            let applied = book.apply_posted(&order);
            normalize::posted_order(&config.instrument, &event.ctx, &applied)
        }
        ReplayPayload::Canceled(order) => {
            let applied = book.apply_canceled(&order);
            normalize::canceled_order(&config.instrument, &event.ctx, &applied)
        }
        ReplayPayload::FilledMaker(fill) => {
            let applied = book.apply_fill(&fill);
            normalize::maker_fill(&config.instrument, &event.ctx, event.sub_index, &applied)
        }
    };
    let mut updates: Vec<MarketDataUpdate> = update.into_iter().collect();
    mark_received(&mut updates, event.received_timestamp_ns);
    Ok(updates)
}
