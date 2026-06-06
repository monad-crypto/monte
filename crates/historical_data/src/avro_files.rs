use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Reader, types::Value as AvroValue};
use chrono::Datelike;
use std::{
    fs::{self, File},
    path::{Path, PathBuf},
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

pub fn finalize_avro_file(
    path: &Path,
    start_ns: i64,
    timestamp_fields: &[&str],
) -> Result<Option<PathBuf>> {
    let Some(stop_ns) = last_avro_timestamp_ns(path, timestamp_fields)? else {
        return Ok(None);
    };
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
    Ok(Some(finalized_path))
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

pub fn discover_avro_files(
    partition_root: &Path,
    start_ns: i64,
    end_ns: i64,
) -> Result<Vec<PathBuf>> {
    if start_ns >= end_ns {
        return Ok(Vec::new());
    }

    let mut files = Vec::new();
    let mut day_start_ns = floor_to_utc_day_start(start_ns);
    let end_day_start_ns = floor_to_utc_day_start(end_ns.saturating_sub(1));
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
                if window_overlaps(window.start_ns, window.stop_ns, start_ns, end_ns) {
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
    if file_start_ns >= end_ns {
        return false;
    }
    file_stop_ns
        .map(|stop_ns| stop_ns >= start_ns)
        .unwrap_or(true)
}

fn dated_partition_dir(root: &Path, timestamp_ns: i64) -> Result<PathBuf> {
    let seconds = timestamp_ns.div_euclid(1_000_000_000);
    let dt = chrono::DateTime::from_timestamp(seconds, 0)
        .ok_or_else(|| anyhow!("timestamp out of range: {timestamp_ns}"))?;
    Ok(root
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day())))
}
