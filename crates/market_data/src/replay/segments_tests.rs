use super::*;
use apache_avro::{Schema, Writer, types::Value};
use std::process;

fn write_longs(path: &Path, values: &[i64]) {
    let schema = Schema::Long;
    let mut writer = Writer::new(&schema, Vec::new());
    for value in values {
        writer.append(Value::Long(*value)).unwrap();
    }
    fs::write(path, writer.into_inner().unwrap()).unwrap();
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("replay_segments_{name}_{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// Read `path` through `segments`, counting the rows decoded to do it.
fn read(segments: &mut Segments, path: &Path, decoded: &mut usize) -> Vec<i64> {
    segments
        .rows_as(path, |row: i64| {
            *decoded += 1;
            Ok(row)
        })
        .unwrap()
        .to_vec()
}

#[test]
fn kept_segments_decode_once_for_every_window_that_reads_them() {
    let dir = temp_dir("kept");
    let first = dir.join("first.avro");
    let second = dir.join("second.avro");
    write_longs(&first, &[3, 1, 2]);
    write_longs(&second, &[5, 4]);
    let mut segments = Segments::kept();
    let mut decoded = 0;

    // Three windows over the first segment, then one that reaches the second.
    for _ in 0..3 {
        segments.retain(std::slice::from_ref(&first));
        // Every window sees every row, in file order.
        assert_eq!(read(&mut segments, &first, &mut decoded), [3, 1, 2]);
    }
    assert_eq!(decoded, 3);
    let both = [first.clone(), second.clone()];
    segments.retain(&both);
    assert_eq!(read(&mut segments, &first, &mut decoded), [3, 1, 2]);
    assert_eq!(read(&mut segments, &second, &mut decoded), [5, 4]);
    assert_eq!(decoded, 5);

    // A window past the first segment drops it.
    segments.retain(std::slice::from_ref(&second));
    assert_eq!(read(&mut segments, &second, &mut decoded), [5, 4]);
    assert_eq!(decoded, 5);
    assert_eq!(read(&mut segments, &first, &mut decoded), [3, 1, 2]);
    assert_eq!(decoded, 8);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn transient_segments_decode_for_each_read() {
    let dir = temp_dir("transient");
    let path = dir.join("rows.avro");
    write_longs(&path, &[1, 2]);
    let mut segments = Segments::transient();
    let mut decoded = 0;
    read(&mut segments, &path, &mut decoded);
    read(&mut segments, &dir.join("rows.avro"), &mut decoded);
    // The second read hit the one segment still held; a different one evicts it.
    assert_eq!(decoded, 2);
    let other = dir.join("other.avro");
    write_longs(&other, &[7]);
    read(&mut segments, &other, &mut decoded);
    read(&mut segments, &path, &mut decoded);
    assert_eq!(decoded, 5);
    fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_rewritten_segment_is_decoded_again() {
    let dir = temp_dir("rewritten");
    let path = dir.join("rows.avro");
    write_longs(&path, &[1]);
    let mut segments = Segments::kept();
    let mut decoded = 0;
    assert_eq!(read(&mut segments, &path, &mut decoded), [1]);
    write_longs(&path, &[1, 2, 3]);
    assert_eq!(read(&mut segments, &path, &mut decoded), [1, 2, 3]);
    assert_eq!(decoded, 4);
    fs::remove_dir_all(&dir).unwrap();
}
