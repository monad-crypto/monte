use super::*;
use apache_avro::{Codec, Schema, Writer};
use std::time::{SystemTime, UNIX_EPOCH};

fn timestamp(value: &Value) -> Result<i64> {
    match value {
        Value::Long(value) => Ok(*value),
        _ => anyhow::bail!("expected timestamp"),
    }
}

/// Collect the records a reader keeps for `[start, end)`, the way every
/// exchange reader filters: on the record's own timestamp, in file order.
fn read_range(path: &Path, start: i64, end: i64) -> Result<Vec<i64>> {
    let mut kept = Vec::new();
    read_records(path, |value| {
        let time = timestamp(&value)?;
        if time >= start && time < end {
            kept.push(time);
        }
        Ok(())
    })?;
    Ok(kept)
}

#[test]
fn windowing_an_unsorted_archive_keeps_every_record_the_full_range_keeps() -> Result<()> {
    let path = std::env::temp_dir().join(format!(
        "replay-cursor-{}-{}.avro",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    let schema = Schema::Long;
    let mut writer = Writer::with_codec(&schema, File::create(&path)?, Codec::Deflate);
    // Live recordings key records on exchange event time, so a later record can
    // carry an earlier timestamp. 10 trails 11 and 12 here.
    for value in [1, 11, 12, 10, 15, 17] {
        writer.append(Value::Long(value))?;
        writer.flush()?; // Separate compressed blocks exercise block boundaries.
    }
    drop(writer);

    let whole = read_range(&path, 0, 16)?;
    assert_eq!(whole, [1, 11, 12, 10, 15]);
    // No chunk boundary may drop, duplicate, or reject the out-of-order record.
    for chunk in [1, 2, 3, 4, 5, 8, 16] {
        let mut windowed = Vec::new();
        let mut start = 0;
        while start < 16 {
            let end = (start + chunk).min(16);
            windowed.extend(read_range(&path, start, end)?);
            start = end;
        }
        windowed.sort_unstable();
        let mut expected = whole.clone();
        expected.sort_unstable();
        assert_eq!(windowed, expected, "chunk {chunk}");
    }
    std::fs::remove_file(&path)?;
    Ok(())
}
