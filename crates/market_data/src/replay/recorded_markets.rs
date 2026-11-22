//! Find an instrument's market directory, and what reading it needs, from
//! what the archive itself says.
//!
//! A market directory holds one market's segments for one stream, e.g.
//! `perpl/order_events/31/`, each under `YYYY/MM/DD/`. Readers look in two
//! places, in order:
//!
//! 1. The newest segment's header. A recorder that resolves its own markets
//!    writes each market's definition into every segment's header as JSON
//!    under [`MARKET_DEFINITION_KEY`]. Every definition has an `instrument`
//!    field holding the instrument ID; the rest is the venue's.
//! 2. The market directory's sidecar, [`LEGACY_MARKET_FILE`]. Segments
//!    recorded before their venue wrote definitions have no header; a
//!    one-time migration wrote what the venue's old checked-in config said
//!    about each such market beside its segments.
//!
//! Never a checked-in config. See `docs/architecture/market-definitions.md`.

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
};

/// The segment header key holding a market's definition.
pub(crate) const MARKET_DEFINITION_KEY: &str = "market_definition";

/// The sidecar file in a market directory recorded before its venue wrote
/// definitions.
pub(crate) const LEGACY_MARKET_FILE: &str = "legacy-market.json";

/// The [`LegacyMarket`] schema version this build reads.
pub(crate) const LEGACY_MARKET_SCHEMA_VERSION: u32 = 1;

/// A market directory's sidecar: what the venue's checked-in config said
/// about its market when the config was retired.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LegacyMarket<M> {
    pub schema_version: u32,
    /// The venue, as the archive's top-level directory names it (`perpl`).
    #[allow(dead_code)]
    pub venue: String,
    /// The full instrument ID, `PERPL.SOLAUSDP`. Lookups match it on the
    /// raw JSON, before parsing the rest.
    #[allow(dead_code)]
    pub instrument: String,
    /// The market's entry in the old config, verbatim.
    pub market: M,
    /// The old config's venue-level keys replay read (Perpl's
    /// `instance_address`), verbatim; empty for most venues.
    #[serde(default)]
    #[allow(dead_code)]
    pub venue_config: serde_json::Map<String, serde_json::Value>,
}

/// What a market directory says about its market.
#[derive(Clone, Debug)]
pub(crate) enum RecordedMarket<D, M> {
    /// The definition in its newest segment's header.
    Definition(D),
    /// Its sidecar.
    Legacy(LegacyMarket<M>),
}

/// The market directory under `stream_root` holding `instrument`, by its
/// name, and what it says about the market: its newest segment's header if a
/// directory's names `instrument`, else its sidecar if one does. `None` when
/// neither does. `stream_root` holds one market directory per market.
///
/// A found market is remembered for the life of the process: a continuous
/// replay asks once per window, and finding it reads a header from every
/// market directory of the stream.
pub(crate) fn recorded_market<D: DeserializeOwned, M: DeserializeOwned>(
    stream_root: &Path,
    instrument: &str,
) -> Result<Option<(String, RecordedMarket<D, M>)>> {
    let key = (stream_root.to_path_buf(), instrument.to_owned());
    let cached = found_markets().lock().unwrap().get(&key).cloned();
    let found = match cached {
        Some(found) => found,
        None => {
            let Some(found) = find_market(stream_root, instrument)? else {
                return Ok(None);
            };
            found_markets().lock().unwrap().insert(key, found.clone());
            found
        }
    };
    Ok(Some(match found {
        Found::Header { dir, raw } => {
            let definition = serde_json::from_slice(&raw).with_context(|| {
                format!(
                    "the market_definition in {}'s newest segment does not parse",
                    stream_root.join(&dir).display()
                )
            })?;
            (dir, RecordedMarket::Definition(definition))
        }
        Found::Sidecar { dir, raw } => {
            let path = stream_root.join(&dir).join(LEGACY_MARKET_FILE);
            (dir, RecordedMarket::Legacy(parse_sidecar(&path, &raw)?))
        }
    }))
}

/// The name of the market directory under `stream_root` holding
/// `instrument`, by its header or its sidecar, for a venue that needs nothing
/// else from either.
pub(crate) fn market_dir_name(stream_root: &Path, instrument: &str) -> Result<Option<String>> {
    Ok(
        recorded_market::<serde::de::IgnoredAny, serde::de::IgnoredAny>(stream_root, instrument)?
            .map(|(dir, _)| dir),
    )
}

/// The market directory `instrument` is recorded in, under the first of
/// `categories` whose `{market_data_root}/{venue_dir}/{category}/events`
/// stream names it. `label` names the venue in the error when none does.
pub(crate) fn find_market_dir(
    market_data_root: &Path,
    venue_dir: &str,
    categories: &[&str],
    label: &str,
    instrument: &str,
) -> Result<PathBuf> {
    let venue_root = market_data_root.join(venue_dir);
    for category in categories {
        let events = venue_root.join(category).join("events");
        if let Some(dir) = market_dir_name(&events, instrument)? {
            return Ok(events.join(dir));
        }
    }
    Err(anyhow::anyhow!(
        "no {label} market recorded under {} for instrument {instrument}",
        venue_root.display()
    ))
}

/// Where a market was found, and the raw JSON that named it.
#[derive(Clone)]
enum Found {
    Header { dir: String, raw: Vec<u8> },
    Sidecar { dir: String, raw: Vec<u8> },
}

type FoundMarkets = Mutex<HashMap<(PathBuf, String), Found>>;

fn found_markets() -> &'static FoundMarkets {
    static FOUND: OnceLock<FoundMarkets> = OnceLock::new();
    FOUND.get_or_init(Default::default)
}

fn find_market(stream_root: &Path, instrument: &str) -> Result<Option<Found>> {
    if let Some((dir, raw)) = header_naming(stream_root, instrument) {
        return Ok(Some(Found::Header { dir, raw }));
    }
    Ok(sidecar_naming(stream_root, instrument)?.map(|(dir, raw)| Found::Sidecar { dir, raw }))
}

/// The market directory whose newest segment's definition names
/// `instrument`, and that definition's raw JSON.
fn header_naming(stream_root: &Path, instrument: &str) -> Option<(String, Vec<u8>)> {
    market_dirs(stream_root).into_iter().find_map(|dir| {
        let raw = definition_json(&newest_avro_file(&dir)?)?;
        names(&raw, instrument).then(|| (dir_name(&dir), raw))
    })
}

/// The market directory whose sidecar names `instrument`, and the sidecar's
/// raw JSON. A sidecar that is not JSON is an error.
fn sidecar_naming(stream_root: &Path, instrument: &str) -> Result<Option<(String, Vec<u8>)>> {
    for dir in market_dirs(stream_root) {
        let path = dir.join(LEGACY_MARKET_FILE);
        let Ok(raw) = fs::read(&path) else {
            continue;
        };
        serde_json::from_slice::<serde_json::Value>(&raw)
            .with_context(|| format!("failed to parse {}", path.display()))?;
        if names(&raw, instrument) {
            return Ok(Some((dir_name(&dir), raw)));
        }
    }
    Ok(None)
}

/// Whether the JSON object `raw` has `instrument` as its `instrument`. An
/// archived name under a renamed venue (`KURU.MONUSDC`) matches its current
/// name (`KURU1.MONUSDC`).
fn names(raw: &[u8], instrument: &str) -> bool {
    let instrument = algo_mm_core::canonical_id(instrument);
    serde_json::from_slice::<serde_json::Value>(raw)
        .ok()
        .and_then(|value| {
            value
                .get("instrument")
                .and_then(|name| name.as_str())
                .map(|name| algo_mm_core::canonical_id(name) == instrument)
        })
        .unwrap_or(false)
}

fn parse_sidecar<M: DeserializeOwned>(path: &Path, raw: &[u8]) -> Result<LegacyMarket<M>> {
    let legacy: LegacyMarket<M> = serde_json::from_slice(raw)
        .with_context(|| format!("failed to parse {}", path.display()))?;
    ensure!(
        legacy.schema_version == LEGACY_MARKET_SCHEMA_VERSION,
        "{} has schema_version {}; this build reads {LEGACY_MARKET_SCHEMA_VERSION}",
        path.display(),
        legacy.schema_version
    );
    Ok(legacy)
}

/// The market directories under `stream_root`, sorted so a lookup is
/// deterministic.
fn market_dirs(stream_root: &Path) -> Vec<PathBuf> {
    let Ok(entries) = fs::read_dir(stream_root) else {
        return Vec::new();
    };
    let mut dirs: Vec<PathBuf> = entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|path| path.is_dir())
        .collect();
    dirs.sort();
    dirs
}

fn dir_name(dir: &Path) -> String {
    dir.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

/// The newest segment under `dir`. Newest, because a market directory's
/// older segments may predate the definition header.
pub(crate) fn newest_avro_file(dir: &Path) -> Option<PathBuf> {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .ok()?
        .flatten()
        .map(|entry| entry.path())
        .collect();
    entries.sort();
    entries.into_iter().rev().find_map(|path| {
        if path.is_dir() {
            newest_avro_file(&path)
        } else {
            (path
                .extension()
                .is_some_and(|extension| extension == "avro"))
            .then_some(path)
        }
    })
}

/// The raw definition in the header of the segment at `path`, if any.
pub(crate) fn definition_json(path: &Path) -> Option<Vec<u8>> {
    let reader = apache_avro::Reader::new(fs::File::open(path).ok()?).ok()?;
    reader.user_metadata().get(MARKET_DEFINITION_KEY).cloned()
}

/// Write `instrument`'s sidecar into the market directory `dir`, as the
/// migration does, for tests that build an archive without headers.
#[cfg(test)]
pub(crate) fn write_legacy_market(
    dir: &Path,
    venue: &str,
    instrument: &str,
    market: serde_json::Value,
    venue_config: serde_json::Value,
) {
    fs::create_dir_all(dir).unwrap();
    let sidecar = serde_json::json!({
        "schema_version": LEGACY_MARKET_SCHEMA_VERSION,
        "venue": venue,
        "instrument": instrument,
        "market": market,
        "venue_config": venue_config,
    });
    fs::write(
        dir.join(LEGACY_MARKET_FILE),
        serde_json::to_vec_pretty(&sidecar).unwrap(),
    )
    .unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Entry {
        id: u64,
    }

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn a_sidecar_names_its_market_directory() {
        let root = scratch("legacy_market_lookup");
        write_legacy_market(
            &root.join("1"),
            "perpl",
            "PERPL.BTCAUSDP",
            json!({"id": 1}),
            json!({}),
        );
        write_legacy_market(
            &root.join("10"),
            "perpl",
            "PERPL.MONAUSDP",
            json!({"id": 10}),
            json!({}),
        );
        let (dir, found) = recorded_market::<serde_json::Value, Entry>(&root, "PERPL.MONAUSDP")
            .unwrap()
            .unwrap();
        assert_eq!(dir, "10");
        let RecordedMarket::Legacy(legacy) = found else {
            panic!("a sidecar names a legacy market");
        };
        assert_eq!(legacy.market, Entry { id: 10 });
        assert!(
            recorded_market::<serde_json::Value, Entry>(&root, "PERPL.ETHAUSDP")
                .unwrap()
                .is_none()
        );
        let found = recorded_market::<serde_json::Value, Entry>(&root, "PERPL.BTCAUSDP")
            .unwrap()
            .unwrap();
        assert_eq!(found.0, "1");
        assert!(matches!(found.1, RecordedMarket::Legacy(_)));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_sidecar_of_another_schema_version_is_refused() {
        let root = scratch("legacy_market_version");
        let dir = root.join("1");
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(LEGACY_MARKET_FILE),
            json!({"schema_version": 2, "venue": "perpl", "instrument": "PERPL.BTCAUSDP",
                   "market": {"id": 1}, "venue_config": {}})
            .to_string(),
        )
        .unwrap();
        let error = recorded_market::<serde_json::Value, Entry>(&root, "PERPL.BTCAUSDP")
            .err()
            .expect("an unknown schema version is refused");
        assert!(error.to_string().contains("schema_version 2"), "{error}");
        let _ = fs::remove_dir_all(&root);
    }
}
