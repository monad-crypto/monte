//! Immutable window files.
use crate::avro_files::{
    DAY_NS, dated_partition_dir, floor_to_utc_day_start, write_segment_spool_event,
};
use anyhow::{Context, Result, ensure};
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
    Ok(crate::recorder_common::AvroCodecChoice::from_env()?.codec())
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
/// only if it holds exactly the same rows; anything else stops recording rather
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
        .block_size(crate::avro_files::AVRO_BLOCK_SIZE)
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

    static EVENT: LazyLock<Schema> = LazyLock::new(|| {
        Schema::parse_str(
            r#"{"type":"record","name":"Event","fields":[
                 {"name":"blockNumber","type":"long"},
                 {"name":"timestampNs","type":"long"}]}"#,
        )
        .unwrap()
    });

    fn event(block: i64, stamp: i64) -> AvroValue {
        AvroValue::Record(vec![
            ("blockNumber".into(), AvroValue::Long(block)),
            ("timestampNs".into(), AvroValue::Long(stamp)),
        ])
    }

    /// A quiet market's own last event lags, so the resume point has to come
    /// from the newest event across the venue. Market `b` here stopped
    /// trading a window earlier; the answer must still be `a`'s block.
    #[test]
    fn the_derived_block_is_the_newest_across_markets_before_the_target() {
        let root = std::env::temp_dir().join(format!("onchain_derive_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let window = 1_699_999_200_000_000_000_i64;
        let incremental = root.join("incremental");
        for (market, rows) in [
            ("a", vec![event(500, window + 1), event(900, window + 800)]),
            ("b", vec![event(100, window - 600)]),
        ] {
            let file = WindowFile {
                market_dir: incremental.join(market),
                start_ns: window - 900 * 1_000_000_000,
                end_ns: window + 900 * 1_000_000_000,
                schema: &EVENT,
                rows: &rows,
                metadata: &[],
            };
            publish(&file, Codec::Null, None).unwrap();
        }
        let markets = ["a".to_string(), "b".to_string()];

        let at = newest_event_block_before(&incremental, &markets, window + 900)
            .unwrap()
            .expect("an event precedes the target");
        assert_eq!(at, 900, "the venue's newest event, not the quiet market's");

        // Events at or after the target belong to the next snapshot.
        let earlier = newest_event_block_before(&incremental, &markets, window + 500)
            .unwrap()
            .expect("an earlier event still precedes it");
        assert_eq!(earlier, 500);

        assert_eq!(
            newest_event_block_before(&incremental, &markets, window - 1_000).unwrap(),
            None,
            "nothing before the first event"
        );
        let _ = fs::remove_dir_all(&root);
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

    /// Each market's snapshot stamps, read the way a venue reads its archive:
    /// the newest at or before the target, labelled with the market and stamp.
    fn common(archive: &[&[i64]], target_ns: i64) -> Option<Vec<Option<String>>> {
        at_common_snapshot(archive.len(), target_ns, |market, target| {
            Ok(archive[market]
                .iter()
                .copied()
                .filter(|stamp| *stamp <= target)
                .max()
                .map(|stamp| (format!("{market}@{stamp}"), stamp)))
        })
        .unwrap()
    }

    fn labels(labels: &[Option<&str>]) -> Option<Vec<Option<String>>> {
        Some(
            labels
                .iter()
                .map(|label| label.map(str::to_owned))
                .collect(),
        )
    }

    #[test]
    fn markets_that_agree_are_read_at_their_newest() {
        assert_eq!(
            common(&[&[60, 120], &[60, 120]], i64::MAX),
            labels(&[Some("0@120"), Some("1@120")])
        );
        assert_eq!(
            common(&[&[60, 120], &[60, 120]], 119),
            labels(&[Some("0@60"), Some("1@60")])
        );
    }

    /// A writer stopped partway through publishing a window left market 1 a
    /// window behind; the others must be read back at market 1's boundary.
    #[test]
    fn a_market_ahead_is_read_at_the_boundary_every_market_reached() {
        assert_eq!(
            common(&[&[60, 120, 180], &[60, 120], &[60, 120, 180]], i64::MAX),
            labels(&[Some("0@120"), Some("1@120"), Some("2@120")])
        );
    }

    /// Market 0 has no snapshot at market 1's newest stamp, so reading it
    /// there lands earlier still, and every market is read again there.
    #[test]
    fn a_market_that_skipped_the_common_boundary_pulls_it_back_again() {
        assert_eq!(
            common(&[&[60, 180], &[60, 120, 240]], i64::MAX),
            labels(&[Some("0@60"), Some("1@60")])
        );
    }

    /// A market whose archive starts later neither holds the others back nor
    /// is read from a snapshot after the one they resume from.
    #[test]
    fn a_market_that_joined_later_does_not_hold_the_others_back() {
        assert_eq!(
            common(&[&[60, 120], &[], &[120]], i64::MAX),
            labels(&[Some("0@120"), None, Some("2@120")])
        );
        assert_eq!(
            common(&[&[60, 120], &[180]], i64::MAX),
            labels(&[Some("0@120"), None])
        );
        assert_eq!(common(&[&[], &[]], i64::MAX), None);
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

/// Publish `rows` as one window file under `market_dir`, as the engine does,
/// for tests that build a venue's archive by hand.
#[cfg(test)]
pub(crate) fn write_test_window(
    market_dir: PathBuf,
    schema: &Schema,
    window_ns: (i64, i64),
    rows: &[AvroValue],
) -> PathBuf {
    let file = WindowFile {
        market_dir,
        start_ns: window_ns.0,
        end_ns: window_ns.1,
        schema,
        rows,
        metadata: &[],
    };
    publish(&file, Codec::Null, None).unwrap()
}

/// Every market's archived snapshot from the newest boundary all of them
/// reached at or before `target_ns`, or `None` when no market has one.
///
/// `newest(market, target_ns)` reads one market's newest snapshot at or before
/// `target_ns`, with its stamp. Markets snapshot together, so these normally
/// agree, but a writer stopped partway through publishing a window leaves some
/// markets a window ahead of others. Recording resumes after one block for
/// every market, so a market ahead is read again at the oldest stamp, until
/// all agree; taking each market's own newest would replay the window onto a
/// book that already holds it. A market with nothing at or before the common
/// stamp gets `None` and does not hold the others back: it joined the archive
/// later.
pub(crate) fn at_common_snapshot<T>(
    markets: usize,
    target_ns: i64,
    mut newest: impl FnMut(usize, i64) -> Result<Option<(T, i64)>>,
) -> Result<Option<Vec<Option<T>>>> {
    let mut found = (0..markets)
        .map(|market| newest(market, target_ns))
        .collect::<Result<Vec<_>>>()?;
    loop {
        let Some(common) = found.iter().flatten().map(|(_, stamp)| *stamp).min() else {
            return Ok(None);
        };
        // A market reread at `common` lands on an older stamp only if it
        // skipped that boundary, which lowers `common` for another pass.
        let mut settled = true;
        for (market, slot) in found.iter_mut().enumerate() {
            if slot.as_ref().is_some_and(|(_, stamp)| *stamp > common) {
                *slot = newest(market, common)?;
                settled &= slot.as_ref().is_none_or(|(_, stamp)| *stamp == common);
            }
        }
        if settled {
            return Ok(Some(
                found
                    .into_iter()
                    .map(|slot| slot.map(|(snapshot, _)| snapshot))
                    .collect(),
            ));
        }
    }
}

/// How far back to look for an event when the target day holds none. A
/// snapshot is taken by a running engine, so events are normally in the same
/// day; this only covers a venue that went quiet across a boundary.
const DERIVE_LOOKBACK_DAYS: i64 = 7;

/// The newest block any market saw an event in before `target_ns`.
///
/// Snapshots written before `snapshotBlockNumber` existed do not say which
/// block they are valid as of, and each market's own `lastBlockNumber` is the
/// last event *that market* saw, which lags arbitrarily when it is quiet. The
/// engine's cursor is venue-wide, so recover it the same way: the newest event
/// across every market, which is what the engine had applied when it took the
/// snapshot.
///
/// Blocks between that event and the boundary carried nothing, so resuming
/// there re-scans them and finds nothing. An incomplete archive only pushes
/// the answer earlier, which costs replay rather than correctness.
///
/// The archive path encodes the date, so the day holding `target_ns` is
/// addressed directly and only that day's files are read. Enumerating the
/// partition instead sorts thousands of names to pick one.
pub(crate) fn newest_event_block_before(
    incremental_root: &Path,
    market_dirs: &[String],
    target_ns: i64,
) -> Result<Option<u64>> {
    let mut newest: Option<u64> = None;
    for dir in market_dirs {
        let partition = incremental_root.join(dir);
        let mut day_ns = floor_to_utc_day_start(target_ns);
        for _ in 0..=DERIVE_LOOKBACK_DAYS {
            if let Some(block) = newest_event_block_in_day(&partition, day_ns, target_ns)? {
                newest = Some(newest.map_or(block, |seen: u64| seen.max(block)));
                break;
            }
            day_ns -= DAY_NS;
        }
    }
    Ok(newest)
}

/// The newest qualifying block in one day directory, newest window first.
fn newest_event_block_in_day(partition: &Path, day_ns: i64, target_ns: i64) -> Result<Option<u64>> {
    let day_dir = dated_partition_dir(partition, day_ns)?;
    if !day_dir.exists() {
        return Ok(None);
    }
    // One file per window, so this is bounded by the windows in a day.
    let mut candidates = Vec::new();
    for entry in fs::read_dir(&day_dir)
        .with_context(|| format!("failed to read directory {}", day_dir.display()))?
    {
        let path = entry
            .with_context(|| format!("failed to read entry in {}", day_dir.display()))?
            .path();
        match window_start_of(&path) {
            Some(start_ns) if start_ns <= target_ns => candidates.push((start_ns, path)),
            _ => {}
        }
    }
    candidates.sort_by(|left, right| right.0.cmp(&left.0));
    for (_, path) in candidates {
        if let Some(block) = newest_event_block_in_file(&path, target_ns)? {
            return Ok(Some(block));
        }
    }
    Ok(None)
}

fn window_start_of(path: &Path) -> Option<i64> {
    if path.extension()? != "avro" {
        return None;
    }
    path.file_stem()?.to_str()?.split('_').next()?.parse().ok()
}

fn newest_event_block_in_file(path: &Path, target_ns: i64) -> Result<Option<u64>> {
    let mut newest: Option<u64> = None;
    for value in Reader::new(File::open(path)?)? {
        let AvroValue::Record(fields) = value? else {
            continue;
        };
        let (mut block, mut stamp) = (None, None);
        for (name, value) in &fields {
            match (name.as_str(), value) {
                ("blockNumber", AvroValue::Long(value)) => block = Some(*value),
                ("timestampNs", AvroValue::Long(value)) => stamp = Some(*value),
                _ => {}
            }
        }
        let (Some(block), Some(stamp)) = (block, stamp) else {
            continue;
        };
        if stamp < target_ns && block >= 0 {
            let block = block as u64;
            newest = Some(newest.map_or(block, |seen: u64| seen.max(block)));
        }
    }
    Ok(newest)
}
