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
