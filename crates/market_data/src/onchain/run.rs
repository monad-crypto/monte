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
    ///
    /// `END_BLOCK` makes the run a bounded backfill; without it the writer
    /// follows, which is what every on-chain writer meant before the engine
    /// existed. `FOLLOW` is accepted for clarity but only has to agree.
    pub(crate) fn from_env() -> Result<Self> {
        let root =
            PathBuf::from(env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
        let start = env_u64("START_BLOCK")?;
        let end = env_u64("END_BLOCK")?;
        let follow = end.is_none();
        match env::var("FOLLOW").as_deref() {
            Err(_) => {}
            Ok("true") if follow => {}
            Ok("false") if !follow => {}
            Ok("true") | Ok("false") => bail!(
                "FOLLOW contradicts END_BLOCK: END_BLOCK makes the run a bounded backfill, \
                 omitting it follows"
            ),
            Ok(other) => bail!("FOLLOW must be true or false, got {other}"),
        }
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
            spool: crate::avro_files::require_segment_spool()?,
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
    run_with_source(venue, &source, rpc, config, publisher).await
}

/// As [`run`], but reading logs from `source`. Block headers still come from
/// `rpc`, and so does finality.
pub(crate) async fn run_with_source<V: OnchainVenue>(
    venue: V,
    source: &impl LogSource,
    rpc: EvmRpcClient,
    config: &RunConfig,
    publisher: &str,
) -> Result<()> {
    // Claim the tree before anything is written, so a second writer on the
    // same root stops here rather than halfway through a window.
    crate::archive_lock::claim(&config.root.join(venue.datasets().root_dir))?;
    // Report the mode the environment resolved to. A misspelled END_BLOCK
    // silently becomes a live run, which no amount of validation can catch,
    // so say plainly which one is starting.
    match config.end {
        Some(end) => eprintln!(
            "{}: bounded backfill of blocks {:?}..={end}",
            venue.exchange(),
            config.start
        ),
        None => eprintln!(
            "{}: following finalized blocks, from {}",
            venue.exchange(),
            match config.start {
                Some(start) => format!("block {start} if there is no checkpoint"),
                None => "the checkpoint, else the finalized head".to_string(),
            }
        ),
    }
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
            let mut engine = Engine::open(venue, source, &settings, start).await?;
            let mut no_live = NoLive;
            engine
                .capture_to(source, &settings, &mut no_live, end)
                .await?;
            engine.finish(source, &settings).await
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
                source,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// `RunConfig::from_env` reads process-wide state, so these run under one
    /// lock and restore what they touched.
    fn with_env(vars: &[(&str, Option<&str>)], body: impl FnOnce()) {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let saved: Vec<_> = vars
            .iter()
            .map(|(key, _)| (*key, env::var(key).ok()))
            .collect();
        for (key, value) in vars {
            match value {
                Some(value) => unsafe { env::set_var(key, value) },
                None => unsafe { env::remove_var(key) },
            }
        }
        body();
        for (key, value) in saved {
            match value {
                Some(value) => unsafe { env::set_var(key, value) },
                None => unsafe { env::remove_var(key) },
            }
        }
    }

    /// A writer with no spool captures into a tree nothing ever registers or
    /// uploads, which looks identical to working. Refuse it rather than warn.
    #[test]
    fn an_unset_segment_spool_is_refused() {
        with_env(&env_with(&[("MARKET_DATA_SEGMENT_SPOOL", None)]), || {
            let Err(error) = RunConfig::from_env() else {
                panic!("unset spool must be refused");
            };
            assert!(
                format!("{error:#}").contains("MARKET_DATA_SEGMENT_SPOOL is required"),
                "unexpected error: {error:#}"
            );
        });
    }

    const BASE: [(&str, Option<&str>); 5] = [
        ("MARKET_DATA_ROOT", Some("/tmp/onchain-run-tests")),
        ("START_BLOCK", None),
        ("END_BLOCK", None),
        ("FOLLOW", None),
        ("MARKET_DATA_SEGMENT_SPOOL", Some("none")),
    ];

    fn env_with(overrides: &[(&str, Option<&str>)]) -> Vec<(&'static str, Option<&'static str>)> {
        let mut vars = BASE.to_vec();
        for (key, value) in overrides {
            let key: &'static str = Box::leak(key.to_string().into_boxed_str());
            let value = value.map(|v| &*Box::leak(v.to_string().into_boxed_str()));
            vars.retain(|(existing, _)| existing != &key);
            vars.push((key, value));
        }
        vars
    }

    #[test]
    fn end_block_alone_decides_the_mode_for_every_venue() {
        // No END_BLOCK means follow, which is what every on-chain writer meant
        // before the engine existed; no venue has to opt in with FOLLOW.
        with_env(&env_with(&[]), || {
            let config = RunConfig::from_env().unwrap();
            assert!(config.end.is_none());
            assert!(config.start.is_none(), "start at the finalized head");
        });
        with_env(
            &env_with(&[("START_BLOCK", Some("10")), ("END_BLOCK", Some("20"))]),
            || {
                let config = RunConfig::from_env().unwrap();
                assert_eq!((config.start, config.end), (Some(10), Some(20)));
            },
        );
    }

    #[test]
    fn start_block_without_end_block_is_a_follow_mode_fallback() {
        with_env(&env_with(&[("START_BLOCK", Some("10"))]), || {
            let config = RunConfig::from_env().unwrap();
            assert_eq!((config.start, config.end), (Some(10), None));
        });
    }

    #[test]
    fn follow_must_agree_with_end_block_rather_than_override_it() {
        for (follow, end) in [("false", None), ("true", Some("20"))] {
            with_env(
                &env_with(&[
                    ("FOLLOW", Some(follow)),
                    ("END_BLOCK", end),
                    ("START_BLOCK", Some("10")),
                ]),
                || {
                    let error = match RunConfig::from_env() {
                        Err(error) => error.to_string(),
                        Ok(_) => panic!("FOLLOW contradicting END_BLOCK must be rejected"),
                    };
                    assert!(error.contains("contradicts END_BLOCK"), "{error}");
                },
            );
        }
        // Agreeing is accepted, so existing services that set it keep working.
        with_env(&env_with(&[("FOLLOW", Some("true"))]), || {
            assert!(RunConfig::from_env().unwrap().end.is_none());
        });
    }

    #[test]
    fn end_block_still_requires_a_start_block() {
        with_env(&env_with(&[("END_BLOCK", Some("20"))]), || {
            let error = match RunConfig::from_env() {
                Err(error) => error.to_string(),
                Ok(_) => panic!("END_BLOCK without START_BLOCK must be rejected"),
            };
            assert!(error.contains("START_BLOCK is required"), "{error}");
        });
    }
}
