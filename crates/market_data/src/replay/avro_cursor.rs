//! Read one Avro archive file, buffering the decompressor rather than the file.
use anyhow::{Context, Result};
use apache_avro::{Reader, types::Value};
use std::{fs::File, io::BufReader, path::Path};

/// Scan `path` in file order and hand every record to `consume`.
///
/// Window membership is the caller's decision, made from each record's own
/// timestamp. Archives are not guaranteed to be sorted -- live recordings
/// interleave streams keyed by exchange event time -- so a reader must never
/// infer a record's window from its position in the file.
pub(crate) fn read_records(
    path: &Path,
    mut consume: impl FnMut(Value) -> Result<()>,
) -> Result<()> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(BufReader::new(file))
        .with_context(|| format!("failed to read {}", path.display()))?;
    for value in reader {
        consume(value.with_context(|| format!("failed to decode {}", path.display()))?)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "avro_cursor_tests.rs"]
mod tests;
