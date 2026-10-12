//! Immutable window files.
use crate::avro_files::write_segment_spool_event;
use anyhow::{Context, Result, bail, ensure};
use apache_avro::{Codec, Reader, Schema, Writer, types::Value as AvroValue};
use chrono::{Datelike, TimeZone, Utc};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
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
    let rows = file
        .rows
        .iter()
        .map(|row| {
            row.clone()
                .resolve(file.schema)
                .map_err(anyhow::Error::from)
        })
        .collect::<Result<Vec<_>>>()
        .context("row does not match its schema")?;
    if path.exists() {
        let existing = Reader::new(File::open(&path)?)?
            .collect::<Result<Vec<_>, _>>()
            .with_context(|| format!("failed to read {}", path.display()))?;
        ensure!(
            existing == rows,
            "refusing to replace {}: the existing file has different rows",
            path.display()
        );
    } else {
        write_new(&path, file, &rows, codec)?;
    }
    if let Some(spool) = spool {
        write_segment_spool_event(spool, &path, file.start_ns, file.end_ns)?;
    }
    Ok(path)
}

fn write_new(path: &Path, file: &WindowFile<'_>, rows: &[AvroValue], codec: Codec) -> Result<()> {
    let dir = path.parent().context("window file has no directory")?;
    fs::create_dir_all(dir).with_context(|| format!("failed to create {}", dir.display()))?;
    let name = path.file_name().context("window file has no name")?;
    let partial = dir.join(format!(".{}.partial", name.to_string_lossy()));
    let output = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&partial)
        .with_context(|| format!("failed to create {}", partial.display()))?;
    let mut writer = Writer::builder()
        .schema(file.schema)
        .writer(BufWriter::new(output))
        .codec(codec)
        .build();
    let window = [
        ("window_start_ns", file.start_ns.to_string()),
        ("window_end_ns", file.end_ns.to_string()),
    ];
    for (key, value) in file.metadata.iter().cloned().chain(window) {
        writer.add_user_metadata(key.to_string(), value)?;
    }
    for row in rows {
        writer.append(row.clone())?;
    }
    let mut output = writer.into_inner()?;
    output.flush()?;
    output.get_ref().sync_all()?;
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
