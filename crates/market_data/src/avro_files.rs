use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Reader, types::Value as AvroValue};
use chrono::Datelike;
use serde_json::json;
use std::{
    env,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process,
    time::{SystemTime, UNIX_EPOCH},
};

pub const DAY_NS: i64 = 24 * 60 * 60 * 1_000_000_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AvroFileWindow {
    pub path: PathBuf,
    pub start_ns: i64,
    pub stop_ns: Option<i64>,
}

pub fn floor_to_utc_day_start(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(DAY_NS) * DAY_NS
}

pub fn next_utc_day_start(timestamp_ns: i64) -> i64 {
    floor_to_utc_day_start(timestamp_ns) + DAY_NS
}

pub fn live_segment_end_for(segment_start_ns: i64, segment_duration_ns: Option<i64>) -> i64 {
    let Some(segment_duration_ns) = segment_duration_ns.filter(|duration_ns| *duration_ns > 0)
    else {
        return next_utc_day_start(segment_start_ns);
    };
    segment_start_ns
        .div_euclid(segment_duration_ns)
        .saturating_add(1)
        .saturating_mul(segment_duration_ns)
}

pub fn live_segment_start_for(
    timestamp_ns: i64,
    capture_start_ns: i64,
    segment_duration_ns: Option<i64>,
) -> i64 {
    let Some(segment_duration_ns) = segment_duration_ns.filter(|duration_ns| *duration_ns > 0)
    else {
        let first_segment_end_ns = next_utc_day_start(capture_start_ns);
        if timestamp_ns < first_segment_end_ns {
            return capture_start_ns;
        }
        return floor_to_utc_day_start(timestamp_ns);
    };
    let first_segment_end_ns = live_segment_end_for(capture_start_ns, Some(segment_duration_ns));
    if timestamp_ns < first_segment_end_ns {
        return capture_start_ns;
    }
    timestamp_ns.div_euclid(segment_duration_ns) * segment_duration_ns
}

/// Name a finalized file for the interval it actually covers, `start_ns` to
/// `stop_ns`. Callers that know their window pass its cutoff; the repair tool,
/// which only has the file, derives one from the rows (see
/// [`finalize_avro_file`]). A caller deriving a stop has to read the same
/// clock the file was segmented on, which for off-chain venues is receive
/// time, not the exchange's event time.
pub fn finalize_avro_file_at(path: &Path, start_ns: i64, stop_ns: i64) -> Result<Option<PathBuf>> {
    finalize_to(path, start_ns, stop_ns)
}

pub fn finalize_avro_file(
    path: &Path,
    start_ns: i64,
    timestamp_fields: &[&str],
) -> Result<Option<PathBuf>> {
    let Some(stop_ns) = last_avro_timestamp_ns(path, timestamp_fields)? else {
        return Ok(None);
    };
    finalize_to(path, start_ns, stop_ns)
}

fn finalize_to(path: &Path, start_ns: i64, stop_ns: i64) -> Result<Option<PathBuf>> {
    let finalized_path = finalized_avro_file_path(path, start_ns, stop_ns)?;
    if finalized_path == path {
        return Ok(Some(finalized_path));
    }
    if finalized_path.exists() {
        bail!(
            "refusing to rename {} to existing {}",
            path.display(),
            finalized_path.display()
        );
    }
    fs::rename(path, &finalized_path).with_context(|| {
        format!(
            "failed to rename {} -> {}",
            path.display(),
            finalized_path.display()
        )
    })?;
    write_finalized_segment_event(&finalized_path, start_ns, stop_ns)?;
    Ok(Some(finalized_path))
}

fn write_finalized_segment_event(path: &Path, start_ns: i64, stop_ns: i64) -> Result<()> {
    match segment_spool_from_env() {
        Some(spool_root) => write_segment_spool_event(&spool_root, path, start_ns, stop_ns),
        None => Ok(()),
    }
}

/// `MARKET_DATA_SEGMENT_SPOOL` value meaning "no spool, on purpose".
pub const NO_SEGMENT_SPOOL: &str = "none";

/// Segment spool directory from `MARKET_DATA_SEGMENT_SPOOL`, or `None` for
/// [`NO_SEGMENT_SPOOL`].
///
/// Unset is an error rather than a quiet `None`. A writer without a spool
/// keeps capturing while every file it finalizes goes unannounced: never
/// registered in `market_data_segments`, never uploaded, never on the
/// dashboard. From the outside that is indistinguishable from working, so it
/// has to be said out loud either way. A backfill that registers its files
/// afterwards sets `none`.
pub fn require_segment_spool() -> Result<Option<PathBuf>> {
    let spool_root = env::var("MARKET_DATA_SEGMENT_SPOOL").map_err(|_| {
        anyhow!(
            "MARKET_DATA_SEGMENT_SPOOL is required: without it finalized files are never \
             registered for upload. Set it to the spool directory, or to `{NO_SEGMENT_SPOOL}` \
             to capture without one on purpose."
        )
    })?;
    let spool_root = spool_root.trim();
    ensure!(
        !spool_root.is_empty(),
        "MARKET_DATA_SEGMENT_SPOOL is blank: set it to the spool directory, or to \
         `{NO_SEGMENT_SPOOL}` to capture without one on purpose."
    );
    Ok((!spool_root.eq_ignore_ascii_case(NO_SEGMENT_SPOOL)).then(|| PathBuf::from(spool_root)))
}

/// The spool for a writer already past [`require_segment_spool`] at startup.
pub fn segment_spool_from_env() -> Option<PathBuf> {
    require_segment_spool().ok().flatten()
}

/// Announce a finalized segment to spool ingestion, which registers it in
/// `market_data_segments` for upload. Writers that publish files without
/// [`finalize_avro_file`] must call this for every published file, or the file
/// is never cataloged or uploaded.
pub fn write_segment_spool_event(
    spool_root: &Path,
    path: &Path,
    start_ns: i64,
    stop_ns: i64,
) -> Result<()> {
    fs::create_dir_all(spool_root)
        .with_context(|| format!("failed to create segment spool {}", spool_root.display()))?;
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the Unix epoch")?;
    let basename = format!(
        "segment-{start_ns}-{stop_ns}-{}-{}.json",
        process::id(),
        now.as_nanos()
    );
    let tmp_path = spool_root.join(format!(".{basename}.tmp"));
    let event_path = spool_root.join(basename);
    let payload = json!({
        "schema_version": 1,
        "local_path": path.to_string_lossy(),
        "segment_start_ns": start_ns,
        "segment_end_ns": stop_ns,
        "created_at": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    {
        let mut file = File::create(&tmp_path).with_context(|| {
            format!(
                "failed to create segment spool event {}",
                tmp_path.display()
            )
        })?;
        serde_json::to_writer(&mut file, &payload).with_context(|| {
            format!("failed to write segment spool event {}", tmp_path.display())
        })?;
        file.write_all(b"\n").with_context(|| {
            format!(
                "failed to finish segment spool event {}",
                tmp_path.display()
            )
        })?;
        file.sync_all().with_context(|| {
            format!("failed to sync segment spool event {}", tmp_path.display())
        })?;
    }
    fs::rename(&tmp_path, &event_path).with_context(|| {
        format!(
            "failed to rename segment spool event {} -> {}",
            tmp_path.display(),
            event_path.display()
        )
    })?;
    Ok(())
}

pub fn find_avro_file_by_start(active_path: &Path, start_ns: i64) -> Result<Option<PathBuf>> {
    if active_path.exists() {
        return Ok(Some(active_path.to_path_buf()));
    }
    let Some(parent) = active_path.parent() else {
        return Ok(None);
    };
    if !parent.exists() {
        return Ok(None);
    }

    let mut matches = Vec::new();
    for entry in fs::read_dir(parent)
        .with_context(|| format!("failed to read directory {}", parent.display()))?
    {
        let entry =
            entry.with_context(|| format!("failed to read entry in {}", parent.display()))?;
        let path = entry.path();
        let Some(window) = parse_avro_file_name(&path) else {
            continue;
        };
        if window.start_ns == start_ns {
            matches.push(path);
        }
    }
    matches.sort();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(matches.pop()),
        _ => bail!(
            "found multiple Avro files for start {start_ns} in {}",
            parent.display()
        ),
    }
}

/// How far outside the requested range to look for files.
///
/// A file is named for the interval it covers, but archives written before
/// that was true are named from their last row's timestamp, and off-chain
/// archives are named on a clock replay no longer searches by. Either way a
/// row inside the range can sit in a file whose name falls outside it, so
/// widen the search and let each reader's own row filter decide what is in
/// range. A second is far wider than the worst observed gap.
const FILE_SEARCH_SLACK_NS: i64 = 1_000_000_000;

pub fn discover_avro_files(
    partition_root: &Path,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<PathBuf>> {
    if start_ns >= end_ns {
        return Ok(Vec::new());
    }
    let search_start_ns = start_ns.saturating_sub(FILE_SEARCH_SLACK_NS);
    let search_end_ns = end_ns.saturating_add(FILE_SEARCH_SLACK_NS);

    let mut files = Vec::new();
    let mut day_start_ns = floor_to_utc_day_start(search_start_ns);
    let end_day_start_ns = floor_to_utc_day_start(search_end_ns);
    while day_start_ns <= end_day_start_ns {
        let day_dir = dated_partition_dir(partition_root, day_start_ns)?;
        if day_dir.exists() {
            for entry in fs::read_dir(&day_dir)
                .with_context(|| format!("failed to read directory {}", day_dir.display()))?
            {
                let entry = entry
                    .with_context(|| format!("failed to read entry in {}", day_dir.display()))?;
                let path = entry.path();
                let Some(window) = parse_avro_file_name(&path) else {
                    continue;
                };
                if window_overlaps(
                    window.start_ns,
                    window.stop_ns,
                    search_start_ns,
                    search_end_ns,
                ) {
                    files.push(window);
                }
            }
        }
        day_start_ns += DAY_NS;
    }

    files.sort_by(|left, right| {
        (left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path).cmp(&(
            right.start_ns,
            right.stop_ns.unwrap_or(i64::MAX),
            &right.path,
        ))
    });
    Ok(files.into_iter().map(|window| window.path).collect())
}

pub fn ensure_avro_files_cover_start(
    files: &[PathBuf],
    start_ns: i64,
    dataset_name: &str,
) -> Result<()> {
    for path in files {
        let Some(window) = parse_avro_file_name(path) else {
            continue;
        };
        if window.start_ns <= start_ns
            && window
                .stop_ns
                .map(|stop_ns| stop_ns >= start_ns)
                .unwrap_or(true)
        {
            return Ok(());
        }
    }

    let first = files
        .iter()
        .filter_map(|path| parse_avro_file_name(path))
        .min_by(|left, right| {
            (left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path).cmp(&(
                right.start_ns,
                right.stop_ns.unwrap_or(i64::MAX),
                &right.path,
            ))
        });
    let first_text = first
        .map(|window| format!("; first discovered segment starts at {}", window.start_ns))
        .unwrap_or_default();
    bail!("missing {dataset_name} Avro segment covering replay start {start_ns}{first_text}")
}

pub fn ensure_avro_files_cover_end(
    files: &[PathBuf],
    end_ns: i64,
    dataset_name: &str,
) -> Result<()> {
    for path in files {
        let Some(window) = parse_avro_file_name(path) else {
            continue;
        };
        if window.start_ns <= end_ns
            && window
                .stop_ns
                .map(|stop_ns| stop_ns >= end_ns)
                .unwrap_or(true)
        {
            return Ok(());
        }
    }

    let latest = files
        .iter()
        .filter_map(|path| parse_avro_file_name(path))
        .filter_map(|window| window.stop_ns.map(|stop_ns| (stop_ns, window.path)))
        .max_by(|left, right| (left.0, &left.1).cmp(&(right.0, &right.1)));
    let latest_text = latest
        .map(|(stop_ns, _)| format!("; latest discovered segment ends at {stop_ns}"))
        .unwrap_or_else(|| "; no finalized Avro segments discovered".to_owned());
    bail!("data for {dataset_name} cuts off before replay end {end_ns}{latest_text}")
}

pub fn discover_avro_files_at_or_before(
    partition_root: &Path,
    target_ns: i64,
) -> Result<Vec<PathBuf>> {
    if !partition_root.exists() {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();
    for year_entry in fs::read_dir(partition_root)
        .with_context(|| format!("failed to read directory {}", partition_root.display()))?
    {
        let year_entry = year_entry
            .with_context(|| format!("failed to read entry in {}", partition_root.display()))?;
        let year_path = year_entry.path();
        if !year_path.is_dir() {
            continue;
        }
        for month_entry in fs::read_dir(&year_path)
            .with_context(|| format!("failed to read directory {}", year_path.display()))?
        {
            let month_entry = month_entry
                .with_context(|| format!("failed to read entry in {}", year_path.display()))?;
            let month_path = month_entry.path();
            if !month_path.is_dir() {
                continue;
            }
            for day_entry in fs::read_dir(&month_path)
                .with_context(|| format!("failed to read directory {}", month_path.display()))?
            {
                let day_entry = day_entry
                    .with_context(|| format!("failed to read entry in {}", month_path.display()))?;
                let day_path = day_entry.path();
                if !day_path.is_dir() {
                    continue;
                }
                for file_entry in fs::read_dir(&day_path)
                    .with_context(|| format!("failed to read directory {}", day_path.display()))?
                {
                    let file_entry = file_entry.with_context(|| {
                        format!("failed to read entry in {}", day_path.display())
                    })?;
                    let path = file_entry.path();
                    let Some(window) = parse_avro_file_name(&path) else {
                        continue;
                    };
                    if window.start_ns <= target_ns {
                        files.push(window);
                    }
                }
            }
        }
    }

    files.sort_by(|left, right| {
        (
            right.start_ns,
            right.stop_ns.unwrap_or(i64::MAX),
            &right.path,
        )
            .cmp(&(left.start_ns, left.stop_ns.unwrap_or(i64::MAX), &left.path))
    });
    Ok(files.into_iter().map(|window| window.path).collect())
}

fn last_avro_timestamp_ns(path: &Path, timestamp_fields: &[&str]) -> Result<Option<i64>> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader = Reader::new(file).with_context(|| format!("failed to read {}", path.display()))?;
    let mut last_timestamp_ns = None;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        let fields = record_fields(&value)?;
        last_timestamp_ns = Some(timestamp_field(fields, timestamp_fields)?);
    }
    Ok(last_timestamp_ns)
}

fn timestamp_field(fields: &[(String, AvroValue)], timestamp_fields: &[&str]) -> Result<i64> {
    for name in timestamp_fields {
        let Some((_, value)) = fields.iter().find(|(field_name, _)| field_name == name) else {
            continue;
        };
        return match value {
            AvroValue::Long(value) => Ok(*value),
            other => bail!("field {name} expected long timestamp, got {other:?}"),
        };
    }
    bail!("record has none of timestamp fields {timestamp_fields:?}")
}

fn record_fields(value: &AvroValue) -> Result<&[(String, AvroValue)]> {
    match value {
        AvroValue::Record(fields) => Ok(fields),
        other => bail!("expected record, got {other:?}"),
    }
}

fn finalized_avro_file_path(path: &Path, start_ns: i64, stop_ns: i64) -> Result<PathBuf> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow!("Avro file path has no parent: {}", path.display()))?;
    Ok(parent.join(format!("{start_ns}_{stop_ns}.avro")))
}

fn parse_avro_file_name(path: &Path) -> Option<AvroFileWindow> {
    if path.extension().and_then(|extension| extension.to_str()) != Some("avro") {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    let (start, stop) = match stem.split_once('_') {
        Some((start, stop)) => (start, Some(stop)),
        None => (stem, None),
    };
    let start_ns = start.parse().ok()?;
    let stop_ns = stop.map(str::parse).transpose().ok()?;
    Some(AvroFileWindow {
        path: path.to_path_buf(),
        start_ns,
        stop_ns,
    })
}

fn window_overlaps(
    file_start_ns: i64,
    file_stop_ns: Option<i64>,
    start_ns: i64,
    end_ns: i64,
) -> bool {
    if file_start_ns > end_ns {
        return false;
    }
    file_stop_ns
        .map(|stop_ns| stop_ns >= start_ns)
        .unwrap_or(true)
}

pub fn dated_partition_dir(root: &Path, timestamp_ns: i64) -> Result<PathBuf> {
    let seconds = timestamp_ns.div_euclid(1_000_000_000);
    let dt = chrono::DateTime::from_timestamp(seconds, 0)
        .ok_or_else(|| anyhow!("timestamp out of range: {timestamp_ns}"))?;
    Ok(root
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day())))
}

#[cfg(test)]
mod tests {

    /// The spool is process-wide state, so these run under one lock and
    /// restore what they touched.
    fn with_spool(value: Option<&str>, body: impl FnOnce()) {
        static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let saved = env::var("MARKET_DATA_SEGMENT_SPOOL").ok();
        match value {
            Some(value) => unsafe { env::set_var("MARKET_DATA_SEGMENT_SPOOL", value) },
            None => unsafe { env::remove_var("MARKET_DATA_SEGMENT_SPOOL") },
        }
        body();
        match saved {
            Some(value) => unsafe { env::set_var("MARKET_DATA_SEGMENT_SPOOL", value) },
            None => unsafe { env::remove_var("MARKET_DATA_SEGMENT_SPOOL") },
        }
    }

    /// Unset and blank both mean "nobody said", which is the case that
    /// stranded archives on a capture host. Only the sentinel opts out.
    #[test]
    fn only_the_sentinel_opts_out_of_the_segment_spool() {
        for missing in [None, Some(""), Some("   ")] {
            with_spool(missing, || {
                assert!(
                    require_segment_spool().is_err(),
                    "{missing:?} must be refused"
                );
            });
        }
        for sentinel in ["none", "NONE", " None "] {
            with_spool(Some(sentinel), || {
                assert_eq!(require_segment_spool().unwrap(), None, "{sentinel:?}");
            });
        }
        with_spool(Some(" /data/spool "), || {
            assert_eq!(
                require_segment_spool().unwrap(),
                Some(PathBuf::from("/data/spool"))
            );
        });
    }

    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    const FIVE_MIN_NS: i64 = 5 * 60 * 1_000_000_000;

    #[test]
    fn live_segment_duration_ends_at_next_even_boundary() {
        let start_ns = 7 * 60 * 1_000_000_000 + 37 * 1_000_000_000;

        assert_eq!(
            live_segment_end_for(start_ns, Some(FIVE_MIN_NS)),
            10 * 60 * 1_000_000_000
        );
        assert_eq!(
            live_segment_end_for(10 * 60 * 1_000_000_000, Some(FIVE_MIN_NS)),
            15 * 60 * 1_000_000_000
        );
    }

    #[test]
    fn discover_avro_files_at_or_before_returns_newest_first() {
        let root = unique_temp_dir("algo-mm-avro-before");
        let day = root.join("2026").join("06").join("29");
        fs::create_dir_all(&day).unwrap();
        fs::write(day.join("100_199.avro"), b"").unwrap();
        fs::write(day.join("200.avro"), b"").unwrap();
        fs::write(day.join("300.avro"), b"").unwrap();
        fs::write(day.join("not-avro.txt"), b"").unwrap();

        let files = discover_avro_files_at_or_before(&root, 250).unwrap();
        let names = files
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(names, vec!["200.avro", "100_199.avro"]);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn discover_avro_files_includes_segment_starting_at_replay_end() {
        let root = unique_temp_dir("algo-mm-avro-end-boundary");
        let start_ns = 1_782_694_800_000_000_000;
        let end_ns = 1_782_695_700_000_000_000;
        let day = dated_partition_dir(&root, start_ns).unwrap();
        fs::create_dir_all(&day).unwrap();
        fs::write(
            day.join(format!("{start_ns}_1782695699516000000.avro")),
            b"",
        )
        .unwrap();
        fs::write(day.join(format!("{end_ns}_1782696599144000000.avro")), b"").unwrap();

        let files = discover_avro_files(&root, start_ns, end_ns).unwrap();
        let names = files
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            vec![
                "1782694800000000000_1782695699516000000.avro",
                "1782695700000000000_1782696599144000000.avro",
            ]
        );
        ensure_avro_files_cover_end(&files, end_ns, "feed").unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    /// A legacy file is named from its last row rather than from its window,
    /// so a row inside the replay range can sit in a file whose name ends
    /// just before it. The search has to reach past the range to find it.
    #[test]
    fn discover_avro_files_reaches_past_the_requested_range() {
        let root = unique_temp_dir("algo-mm-avro-slack");
        let start_ns = 1_782_694_800_000_000_000;
        let end_ns = start_ns + 60 * 1_000_000_000;
        let day = dated_partition_dir(&root, start_ns).unwrap();
        fs::create_dir_all(&day).unwrap();
        // Ends 200ms before the range opens, but holds rows received inside it.
        let before_stop = start_ns - 200_000_000;
        fs::write(
            day.join(format!("{}_{before_stop}.avro", start_ns - 900_000_000_000)),
            b"",
        )
        .unwrap();
        // Starts 200ms after the range closes, for the same reason.
        let after_start = end_ns + 200_000_000;
        fs::write(
            day.join(format!("{after_start}_{}.avro", after_start + 1)),
            b"",
        )
        .unwrap();
        // Two seconds out on either side is beyond what mis-naming explains.
        fs::write(
            day.join(format!(
                "{}_{}.avro",
                start_ns - 10_000_000_000,
                start_ns - 2_000_000_000
            )),
            b"",
        )
        .unwrap();
        let far = end_ns + 2_000_000_000;
        fs::write(day.join(format!("{far}_{}.avro", far + 1)), b"").unwrap();

        let names = discover_avro_files(&root, start_ns, end_ns)
            .unwrap()
            .iter()
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect::<Vec<_>>();

        assert_eq!(
            names,
            vec![
                format!("{}_{before_stop}.avro", start_ns - 900_000_000_000),
                format!("{after_start}_{}.avro", after_start + 1),
            ]
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ensure_avro_files_cover_start_requires_covering_segment() {
        let root = unique_temp_dir("algo-mm-avro-cover");
        fs::create_dir_all(&root).unwrap();
        let first = root.join("100_199.avro");
        let second = root.join("200_299.avro");
        fs::write(&first, b"").unwrap();
        fs::write(&second, b"").unwrap();

        ensure_avro_files_cover_start(&[first.clone(), second], 150, "incremental").unwrap();
        let error = ensure_avro_files_cover_start(&[first], 99, "incremental").unwrap_err();

        assert!(
            error
                .to_string()
                .contains("missing incremental Avro segment covering replay start 99")
        );
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn ensure_avro_files_cover_end_requires_covering_segment() {
        let root = unique_temp_dir("algo-mm-avro-cover-end");
        fs::create_dir_all(&root).unwrap();
        let first = root.join("100_199.avro");
        let second = root.join("200_299.avro");
        fs::write(&first, b"").unwrap();
        fs::write(&second, b"").unwrap();

        ensure_avro_files_cover_end(&[first.clone(), second.clone()], 250, "feed").unwrap();
        let error = ensure_avro_files_cover_end(&[first, second], 350, "feed").unwrap_err();

        assert!(
            error
                .to_string()
                .contains("data for feed cuts off before replay end 350")
        );
        assert!(
            error
                .to_string()
                .contains("latest discovered segment ends at 299")
        );
        fs::remove_dir_all(root).unwrap();
    }

    fn unique_temp_dir(prefix: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("{prefix}-{nanos}"))
    }

    #[test]
    fn live_segment_start_keeps_first_short_segment_then_aligns() {
        let capture_start_ns = 7 * 60 * 1_000_000_000 + 37 * 1_000_000_000;

        assert_eq!(
            live_segment_start_for(8 * 60 * 1_000_000_000, capture_start_ns, Some(FIVE_MIN_NS)),
            capture_start_ns
        );
        assert_eq!(
            live_segment_start_for(10 * 60 * 1_000_000_000, capture_start_ns, Some(FIVE_MIN_NS)),
            10 * 60 * 1_000_000_000
        );
        assert_eq!(
            live_segment_start_for(14 * 60 * 1_000_000_000, capture_start_ns, Some(FIVE_MIN_NS)),
            10 * 60 * 1_000_000_000
        );
    }
}
