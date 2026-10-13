//! Immutable window files.
use crate::avro_files::write_segment_spool_event;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Codec, Reader, Schema, Writer, types::Value as AvroValue};
use chrono::{Datelike, TimeZone, Utc};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

/// Avro OCF codec from `AVRO_CODEC`, matching the other writers (default
/// `zstandard`).
pub(crate) fn codec_from_env() -> Result<Codec> {
    match std::env::var("AVRO_CODEC") {
        Ok(value) => match value.trim().to_ascii_lowercase().as_str() {
            "null" => Ok(Codec::Null),
            "deflate" => Ok(Codec::Deflate),
            "zstandard" | "zstd" => Ok(Codec::Zstandard(Default::default())),
            other => bail!("unsupported AVRO_CODEC {other}"),
        },
        Err(_) => Ok(Codec::Zstandard(Default::default())),
    }
}

/// One file to publish: `<market_dir>/YYYY/MM/DD/<start_ns>_<end_ns>.avro`.
pub(crate) struct WindowFile<'a> {
    pub market_dir: PathBuf,
    pub start_ns: i64,
    pub end_ns: i64,
    pub schema: &'a Schema,
    pub rows: &'a [AvroValue],
    pub metadata: &'a [(&'static str, String)],
}

impl WindowFile<'_> {
    pub(crate) fn path(&self) -> PathBuf {
        let date = Utc.timestamp_nanos(self.start_ns);
        self.market_dir
            .join(format!("{:04}", date.year()))
            .join(format!("{:02}", date.month()))
            .join(format!("{:02}", date.day()))
            .join(format!("{}_{}.avro", self.start_ns, self.end_ns))
    }
}

/// Publish `file` complete and immutable, then announce it to `spool`.
///
/// A file that already exists (a restart republishing the same window) is kept
/// only if it holds exactly the same rows; anything else stops capture rather
/// than silently dropping or replacing data.
pub(crate) fn publish(
    file: &WindowFile<'_>,
    codec: Codec,
    spool: Option<&Path>,
) -> Result<PathBuf> {
    let path = file.path();
    if path.exists() {
        // Compare like for like: encode the candidate the same way, so both
        // sides have been through the writer and the reader.
        let candidate = encode(file, Codec::Null)?;
        let candidate = read_all(&mut candidate.as_slice(), &path)?;
        let existing = read_all(&mut File::open(&path)?, &path)?;
        ensure!(
            existing == candidate,
            "refusing to replace {}: the existing file has different rows",
            path.display()
        );
    } else {
        write_new(&path, file, codec)?;
    }
    if let Some(spool) = spool {
        write_segment_spool_event(spool, &path, file.start_ns, file.end_ns)?;
    }
    Ok(path)
}

fn read_all(source: &mut impl std::io::Read, path: &Path) -> Result<Vec<AvroValue>> {
    Reader::new(source)?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("failed to read {}", path.display()))
}

/// Encode the window into memory, which is also how a row is validated: the
/// writer rejects one that does not fit the schema. `Value::resolve` is not
/// used for that, because it rejects decimals the writer accepts.
fn encode(file: &WindowFile<'_>, codec: Codec) -> Result<Vec<u8>> {
    let mut writer = Writer::builder()
        .schema(file.schema)
        .writer(Vec::new())
        .codec(codec)
        .build();
    let window = [
        ("window_start_ns", file.start_ns.to_string()),
        ("window_end_ns", file.end_ns.to_string()),
    ];
    for (key, value) in file.metadata.iter().cloned().chain(window) {
        writer.add_user_metadata(key.to_string(), value)?;
    }
    for (index, row) in file.rows.iter().enumerate() {
        // Name the row: a schema mismatch is otherwise opaque.
        writer
            .append(row.clone())
            .with_context(|| format!("row {index} does not match its schema"))?;
    }
    writer.into_inner().map_err(anyhow::Error::from)
}

fn write_new(path: &Path, file: &WindowFile<'_>, codec: Codec) -> Result<()> {
    let dir = path.parent().context("window file has no directory")?;
    fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;
    let name = path.file_name().context("window file has no name")?;
    let partial = dir.join(format!(".{}.partial", name.to_string_lossy()));
    let encoded =
        encode(file, codec).with_context(|| format!("failed to encode {}", path.display()))?;
    let mut output = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&partial)
        .with_context(|| format!("failed to create {}", partial.display()))?;
    output.write_all(&encoded)?;
    output.flush()?;
    output.sync_all()?;
    // Publish atomically: the final name appears only once the file is complete.
    fs::hard_link(&partial, path)
        .with_context(|| format!("failed to publish {}", path.display()))?;
    fs::remove_file(&partial)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    static ROW: LazyLock<Schema> = LazyLock::new(|| {
        Schema::parse_str(r#"{"type":"record","name":"Row","fields":[{"name":"n","type":"long"}]}"#)
            .unwrap()
    });

    fn row(n: i64) -> AvroValue {
        AvroValue::Record(vec![("n".into(), AvroValue::Long(n))])
    }

    #[test]
    fn republishing_keeps_identical_files_and_refuses_different_ones() {
        let root = std::env::temp_dir().join(format!("onchain_files_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let spool = root.join("spool");
        let rows = [row(1), row(2)];
        let file = WindowFile {
            market_dir: root.join("incremental").join("m"),
            start_ns: 1_699_999_200_000_000_000,
            end_ns: 1_700_000_100_000_000_000,
            schema: &ROW,
            rows: &rows,
            metadata: &[("exchange", "TEST".into())],
        };
        let path = publish(&file, Codec::Null, Some(&spool)).unwrap();
        assert!(path.ends_with("2023/11/14/1699999200000000000_1700000100000000000.avro"));
        // A restart republishing the same window: kept, announced again.
        publish(&file, Codec::Null, Some(&spool)).unwrap();
        assert_eq!(fs::read_dir(&spool).unwrap().count(), 2);

        let other = [row(1)];
        let conflicting = WindowFile {
            rows: &other,
            ..file
        };
        let error = publish(&conflicting, Codec::Null, None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("different rows"), "{error}");
        let stored: Vec<_> = Reader::new(File::open(&path).unwrap())
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(stored, rows);
        let _ = fs::remove_dir_all(&root);
    }
}

/// How far publishing got under `market_dir`: the end of the newest window
/// file. The engine names every file `{start_ns}_{end_ns}.avro`, so this needs
/// no index. `None` when nothing has been published.
pub(crate) fn published_through(market_dir: &Path) -> Result<Option<i64>> {
    let mut newest: Option<i64> = None;
    let mut dirs = vec![market_dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry?.path();
            if path.is_dir() {
                dirs.push(path);
                continue;
            }
            let Some(name) = path.file_stem().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some((_, end)) = name.split_once('_') else {
                continue;
            };
            let Ok(end) = end.parse::<i64>() else {
                continue;
            };
            newest = Some(newest.map_or(end, |seen: i64| seen.max(end)));
        }
    }
    Ok(newest)
}
