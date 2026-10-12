//! Bounded and follow-mode runs of the engine, configured from the environment.
use super::OnchainVenue;
use super::engine::{Engine, EngineSettings};
use super::files::codec_from_env;
use super::live::{LiveSink, NatsLiveSink};
use super::source::{LogSource, RpcLogSource};
use crate::evm_rpc::EvmRpcClient;
use crate::monad_blocks::MonadBlockTracker;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::Codec;
use std::{env, path::PathBuf};

const SECOND_NS: i64 = 1_000_000_000;
const SNAPSHOT_SECONDS: i64 = 60;

/// Settings every on-chain writer reads the same way.
pub(crate) struct RunConfig {
    pub root: PathBuf,
    /// `None` in follow mode means start at the finalized head, for a writer
    /// whose services never set it because they resume from a checkpoint.
    pub start: Option<u64>,
    /// Inclusive; `None` follows finalized blocks indefinitely.
    pub end: Option<u64>,
    segment_seconds: i64,
    batch: u64,
    codec: Codec,
    spool: Option<PathBuf>,
}

fn env_u64(name: &str) -> Result<Option<u64>> {
    env::var(name)
        .ok()
        .map(|value| {
            value
                .trim()
                .parse()
                .with_context(|| format!("invalid {name}"))
        })
        .transpose()
}

impl RunConfig {
    /// `MARKET_DATA_ROOT`, `START_BLOCK`, `END_BLOCK` / `FOLLOW`,
    /// `SEGMENT_SECONDS` (default 900), `BATCH_BLOCKS` (default 100),
    /// `AVRO_CODEC`, and `MARKET_DATA_SEGMENT_SPOOL`.
    pub(crate) fn from_env() -> Result<Self> {
        Self::from_env_default_follow(false)
    }

    /// As [`Self::from_env`], but `default_follow` decides what an unset
    /// `FOLLOW` means. Writers that predate the engine treat "no `END_BLOCK`"
    /// as live mode, so their deployed services set neither.
    pub(crate) fn from_env_default_follow(default_follow: bool) -> Result<Self> {
        let root =
            PathBuf::from(env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
        let start = env_u64("START_BLOCK")?;
        let end = env_u64("END_BLOCK")?;
        let follow = match env::var("FOLLOW") {
            Err(_) => default_follow,
            Ok(value) => match value.as_str() {
                "true" => true,
                "false" => false,
                other => bail!("FOLLOW must be true or false, got {other}"),
            },
        };
        ensure!(
            follow != end.is_some(),
            "set exactly one of END_BLOCK or FOLLOW=true"
        );
        ensure!(
            end.is_none() || start.is_some(),
            "START_BLOCK is required with END_BLOCK"
        );
        ensure!(
            !matches!((start, end), (Some(start), Some(end)) if end < start),
            "END_BLOCK precedes START_BLOCK"
        );
        for ignored in ["CONFIRMATIONS", "CRYSTAL_SNAPSHOT_INTERVAL_BLOCKS"] {
            if env::var_os(ignored).is_some() {
                eprintln!(
                    "{ignored} is ignored: capture follows finalized blocks and snapshots every minute"
                );
            }
        }
        let segment_seconds = env_u64("SEGMENT_SECONDS")?.unwrap_or(900);
        ensure!(
            segment_seconds > 0 && 86_400 % segment_seconds == 0 && segment_seconds % 60 == 0,
            "SEGMENT_SECONDS must be a whole number of minutes that divides a day"
        );
        let batch = env_u64("BATCH_BLOCKS")?.unwrap_or(100);
        ensure!(
            (1..=10_000).contains(&batch),
            "BATCH_BLOCKS must be 1..10000"
        );
        Ok(Self {
            root,
            start,
            end,
            segment_seconds: segment_seconds as i64,
            batch,
            codec: codec_from_env()?,
            spool: crate::avro_files::segment_spool_from_env(),
        })
    }

    fn settings(&self, follow: bool) -> EngineSettings<'_> {
        EngineSettings {
            root: &self.root,
            segment_ns: self.segment_seconds * SECOND_NS,
            snapshot_ns: SNAPSHOT_SECONDS * SECOND_NS,
            batch: self.batch,
            codec: self.codec,
            spool: self.spool.as_deref(),
            follow,
        }
    }
}

/// Run `venue` as configured: a bounded backfill, or follow-mode capture that
/// publishes to the live feed as `publisher`.
pub(crate) async fn run<V: OnchainVenue>(
    venue: V,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
) -> Result<()> {
    let source = RpcLogSource::new(rpc.clone());
    match config.end {
        Some(end) => {
            let (finalized, _) = rpc.finalized_head().await?;
            ensure!(
                end <= finalized,
                "END_BLOCK {end} is not finalized yet (finalized: {finalized})"
            );
            let start = config
                .start
                .context("START_BLOCK is required with END_BLOCK")?;
            let settings = config.settings(false);
            let mut engine = Engine::open(venue, &source, &settings, start).await?;
            let mut no_live = NoLive;
            engine
                .capture_to(&source, &settings, &mut no_live, end)
                .await?;
            engine.finish(&source, &settings).await
        }
        None => {
            let label = venue.exchange();
            let mut sink = NatsLiveSink::from_env(publisher, &label.to_ascii_lowercase());
            let start = match config.start {
                Some(start) => start,
                None => {
                    let (finalized, _) = rpc.finalized_head().await?;
                    eprintln!("{label}: no START_BLOCK; starting at finalized block {finalized}");
                    finalized
                }
            };
            let mut tracker = MonadBlockTracker::new(rpc, label);
            follow(
                venue,
                &source,
                &config.settings(true),
                start,
                &mut tracker,
                &mut sink,
            )
            .await
        }
    }
}

/// Capture each block once it is finalized. Live publishing starts after the
/// first catch-up, so a restart's re-fetch of the open window stays silent.
async fn follow<V: OnchainVenue>(
    venue: V,
    source: &impl LogSource,
    settings: &EngineSettings<'_>,
    start: u64,
    tracker: &mut MonadBlockTracker,
    sink: &mut impl LiveSink,
) -> Result<()> {
    let label = venue.exchange();
    let mut engine = Engine::open(venue, source, settings, start).await?;
    eprintln!("{label} capture starting at block {}", engine.next_block());
    let mut live = false;
    loop {
        let finalized = tracker
            .finalized_after(engine.next_block().saturating_sub(1))
            .await?;
        engine.capture_to(source, settings, sink, finalized).await?;
        if !live {
            engine.start_live(sink);
            live = true;
        }
    }
}

struct NoLive;

impl LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &super::MarketKey,
        _: i64,
        _: Vec<algo_mm_engine::MarketDataUpdate>,
    ) {
    }
}
