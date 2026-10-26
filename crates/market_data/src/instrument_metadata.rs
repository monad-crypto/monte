//! Conversion from decoded venue quantities to underlying units.
use anyhow::{Context, Result, anyhow, ensure};
use serde::Deserialize;
use std::{collections::BTreeMap, fs, path::Path, sync::OnceLock};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentMetadata {
    /// Applied after the venue's wire-format decimal/lot decoding.
    pub quantity_multiplier: f64,
}

#[derive(Debug)]
pub struct InstrumentMetadataCatalog {
    instruments: BTreeMap<String, InstrumentMetadata>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MetadataFile {
    schema_version: u32,
    instruments: BTreeMap<String, InstrumentMetadata>,
}

impl InstrumentMetadataCatalog {
    pub fn from_json(raw: &str) -> Result<Self> {
        let file: MetadataFile =
            serde_json::from_str(raw).context("invalid instrument metadata")?;
        ensure!(
            file.schema_version == 1,
            "unsupported instrument metadata schema"
        );
        for (instrument, metadata) in &file.instruments {
            ensure!(
                instrument
                    .split_once('.')
                    .is_some_and(|(e, s)| !e.is_empty() && !s.is_empty()),
                "invalid metadata instrument {instrument}"
            );
            ensure!(
                metadata.quantity_multiplier.is_finite() && metadata.quantity_multiplier > 0.0,
                "quantity_multiplier must be finite and positive: {instrument}"
            );
        }
        Ok(Self {
            instruments: file.instruments,
        })
    }

    pub fn load(path: &Path) -> Result<Self> {
        Self::from_json(
            &fs::read_to_string(path)
                .with_context(|| format!("read instrument metadata {}", path.display()))?,
        )
    }

    /// Overrides contain the full catalog, not a patch. Loaded once per process.
    pub fn configured() -> Result<&'static Self> {
        static CATALOG: OnceLock<std::result::Result<InstrumentMetadataCatalog, String>> =
            OnceLock::new();
        CATALOG
            .get_or_init(|| {
                let result = match std::env::var_os("INSTRUMENT_METADATA_PATH") {
                    Some(path) => Self::load(Path::new(&path)),
                    None => Self::from_json(include_str!("../config/instrument-metadata.json")),
                };
                result.map_err(|e| format!("{e:#}"))
            })
            .as_ref()
            .map_err(|e| anyhow!("{e}"))
    }

    pub fn instruments(&self) -> impl Iterator<Item = &str> {
        self.instruments.keys().map(String::as_str)
    }

    pub fn get(&self, instrument: &str) -> Result<InstrumentMetadata> {
        self.instruments
            .get(instrument)
            .copied()
            .with_context(|| format!("missing instrument metadata for {instrument}"))
    }

    pub fn quantity_multiplier(&self, instrument: &str) -> Result<f64> {
        Ok(self.get(instrument)?.quantity_multiplier)
    }
}

#[cfg(test)]
mod tests;
