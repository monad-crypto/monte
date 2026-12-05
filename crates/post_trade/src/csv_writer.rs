//! A buffered CSV writer that escapes fields as RFC 4180 requires.

use std::{
    fmt::{Display, Write as FmtWrite},
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::Path,
};

const CSV_BUFFER_CAPACITY: usize = 1024 * 1024;

pub struct CsvFile<W> {
    file: W,
    scratch: String,
}

impl CsvFile<BufWriter<File>> {
    pub fn create(path: &Path, header: &[&str]) -> io::Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let mut file = BufWriter::with_capacity(CSV_BUFFER_CAPACITY, File::create(path)?);
        write_csv_line(&mut file, header.iter().copied())?;
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
        })
    }

    pub fn append(path: &Path, header: &[&str]) -> io::Result<Self> {
        let file_is_empty = match fs::metadata(path) {
            Ok(metadata) => metadata.len() == 0,
            Err(error) if error.kind() == io::ErrorKind::NotFound => true,
            Err(error) => return Err(error),
        };
        let mut file = open_append_file(path)?;
        if file_is_empty {
            write_csv_line(&mut file, header.iter().copied())?;
        }
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
        })
    }
}

impl<W: Write> CsvFile<W> {
    #[cfg(test)]
    pub(crate) fn with_header(mut file: W, header: &[&str]) -> io::Result<Self> {
        write_csv_line(&mut file, header.iter().copied())?;
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
        })
    }

    #[cfg(test)]
    pub(crate) fn into_inner(self) -> W {
        self.file
    }

    pub fn write_row(
        &mut self,
        write_fields: impl FnOnce(&mut CsvRow<'_, W>) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut row = CsvRow {
            file: &mut self.file,
            first: true,
            scratch: &mut self.scratch,
        };
        write_fields(&mut row)?;
        row.finish()
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

pub struct CsvRow<'a, W> {
    file: &'a mut W,
    first: bool,
    scratch: &'a mut String,
}

impl<W: Write> CsvRow<'_, W> {
    pub fn empty_field(&mut self) -> io::Result<()> {
        self.field_str("")
    }

    pub fn field_str(&mut self, field: &str) -> io::Result<()> {
        self.write_separator()?;
        write_csv_field(self.file, field)
    }

    pub fn field_option_str(&mut self, field: Option<&str>) -> io::Result<()> {
        self.field_str(field.unwrap_or_default())
    }

    pub fn field_display(&mut self, value: impl Display) -> io::Result<()> {
        self.write_separator()?;
        write!(self.file, "{value}")
    }

    pub fn field_option_display<T: Display>(&mut self, value: Option<T>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_display(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_f64(&mut self, value: f64) -> io::Result<()> {
        self.write_separator()?;
        if value.is_finite() {
            let mut buf = ryu::Buffer::new();
            let s = buf.format_finite(value);
            if !s.as_bytes().contains(&b'e') {
                let s = s.strip_suffix(".0").unwrap_or(s);
                return self.file.write_all(s.as_bytes());
            }
        }
        write!(self.file, "{value}")
    }

    pub fn field_option_f64(&mut self, value: Option<f64>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_f64(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_i64(&mut self, value: i64) -> io::Result<()> {
        self.write_separator()?;
        write_i64(self.file, value)
    }

    pub fn field_option_i64(&mut self, value: Option<i64>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_i64(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_u64(&mut self, value: u64) -> io::Result<()> {
        self.write_separator()?;
        write_u64(self.file, value)
    }

    pub fn field_option_u64(&mut self, value: Option<u64>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_u64(value)
        } else {
            self.empty_field()
        }
    }

    pub fn field_bool(&mut self, value: bool) -> io::Result<()> {
        self.write_separator()?;
        self.file.write_all(if value { b"true" } else { b"false" })
    }

    pub fn field_display_escaped(&mut self, value: impl Display) -> io::Result<()> {
        self.write_separator()?;
        self.scratch.clear();
        write!(self.scratch, "{value}").expect("write to string");
        write_csv_field(self.file, self.scratch)
    }

    fn finish(&mut self) -> io::Result<()> {
        self.file.write_all(b"\n")
    }

    fn write_separator(&mut self) -> io::Result<()> {
        if self.first {
            self.first = false;
            Ok(())
        } else {
            self.file.write_all(b",")
        }
    }
}

pub(crate) fn open_append_file(path: &Path) -> io::Result<BufWriter<File>> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new().create(true).append(true).open(path)?;
    Ok(BufWriter::with_capacity(CSV_BUFFER_CAPACITY, file))
}

fn write_csv_line(
    file: &mut impl Write,
    fields: impl IntoIterator<Item = impl AsRef<str>>,
) -> io::Result<()> {
    for (index, field) in fields.into_iter().enumerate() {
        if index > 0 {
            file.write_all(b",")?;
        }
        write_csv_field(file, field.as_ref())?;
    }
    file.write_all(b"\n")
}

fn write_csv_field(file: &mut impl Write, field: &str) -> io::Result<()> {
    if !field
        .bytes()
        .any(|byte| matches!(byte, b',' | b'"' | b'\n' | b'\r'))
    {
        return file.write_all(field.as_bytes());
    }

    file.write_all(b"\"")?;
    for (index, chunk) in field.split('"').enumerate() {
        if index > 0 {
            file.write_all(b"\"\"")?;
        }
        file.write_all(chunk.as_bytes())?;
    }
    file.write_all(b"\"")
}

fn write_u64(file: &mut impl Write, mut value: u64) -> io::Result<()> {
    let mut buf = [0u8; 24];
    let mut i = buf.len();
    loop {
        i -= 1;
        buf[i] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    file.write_all(&buf[i..])
}

fn write_i64(file: &mut impl Write, value: i64) -> io::Result<()> {
    let mut buf = [0u8; 24];
    let mut i = buf.len();
    let negative = value < 0;
    let mut mag = value.unsigned_abs();
    loop {
        i -= 1;
        buf[i] = b'0' + (mag % 10) as u8;
        mag /= 10;
        if mag == 0 {
            break;
        }
    }
    if negative {
        i -= 1;
        buf[i] = b'-';
    }
    file.write_all(&buf[i..])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn single_field(write_fn: impl FnOnce(&mut CsvRow<'_, Vec<u8>>) -> io::Result<()>) -> String {
        let mut csv = CsvFile::with_header(Vec::new(), &["v"]).unwrap();
        csv.write_row(write_fn).unwrap();
        let output = String::from_utf8(csv.into_inner()).unwrap();
        output.lines().nth(1).unwrap().to_owned()
    }

    #[test]
    fn field_f64_matches_display() {
        let values = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            100.0,
            99.97,
            0.00001,
            0.000001,
            1e-12,
            1e15,
            1e16,
            1e20,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            79557.7,
            0.018783,
            -0.0005099999999999998,
            f64::MIN,
            f64::MAX,
            f64::MIN_POSITIVE,
            f64::EPSILON,
            5e-324,
        ];
        for v in values {
            assert_eq!(
                single_field(|row| row.field_f64(v)),
                format!("{v}"),
                "mismatch for f64 {v:?}"
            );
            assert_eq!(
                single_field(|row| row.field_option_f64(Some(v))),
                format!("{v}"),
                "mismatch for Some({v:?})"
            );
        }
        assert_eq!(single_field(|row| row.field_option_f64(None)), "");
    }

    #[test]
    fn field_i64_and_u64_match_display() {
        for v in [
            i64::MIN,
            i64::MIN + 1,
            -1_000_000_000,
            -1,
            0,
            1,
            1_000_000_000,
            1_796_299_750_363_611_191,
            i64::MAX,
        ] {
            assert_eq!(
                single_field(|row| row.field_i64(v)),
                format!("{v}"),
                "mismatch for i64 {v}"
            );
            assert_eq!(
                single_field(|row| row.field_option_i64(Some(v))),
                format!("{v}"),
                "mismatch for Option<i64> Some({v})"
            );
        }
        assert_eq!(single_field(|row| row.field_option_i64(None)), "");

        for v in [0u64, 1, 42, 1_796_299_750_363_611_191, u64::MAX] {
            assert_eq!(
                single_field(|row| row.field_u64(v)),
                format!("{v}"),
                "mismatch for u64 {v}"
            );
            assert_eq!(
                single_field(|row| row.field_option_u64(Some(v))),
                format!("{v}"),
                "mismatch for Option<u64> Some({v})"
            );
        }
        assert_eq!(single_field(|row| row.field_option_u64(None)), "");
    }

    #[test]
    fn field_bool_matches_display() {
        assert_eq!(single_field(|row| row.field_bool(true)), "true");
        assert_eq!(single_field(|row| row.field_bool(false)), "false");
    }
}
