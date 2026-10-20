use crate::records::SimulationStateRecord;
use std::{
    fmt::Display,
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::Path,
};

const CSV_BUFFER_CAPACITY: usize = 1024 * 1024;

pub(crate) fn write_state_csv_log(
    states: &[SimulationStateRecord],
    state_log_path: &Path,
) -> io::Result<()> {
    let mut states_csv = CsvFile::create(
        state_log_path,
        &[
            "timestamp",
            "state",
            "pnl",
            "high_water_mark",
            "drawdown",
            "fair_value",
            "fair_value_is_valid",
        ],
    )?;
    for record in states {
        states_csv.write_row(|row| write_state_csv_row(row, record))?;
    }
    states_csv.flush()
}

fn write_state_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    record: &SimulationStateRecord,
) -> io::Result<()> {
    row.field_display(record.timestamp)?;
    row.field_str(strategy_mode_text(record.mode.into()))?;
    row.field_option_display(record.pnl)?;
    row.field_display(record.high_water_mark)?;
    row.field_option_display(record.drawdown)?;
    row.field_option_display(record.fair_value)?;
    row.field_display(record.fair_value_is_valid)
}

struct CsvFile<W> {
    file: W,
}

impl CsvFile<BufWriter<File>> {
    fn create(path: &Path, header: &[&str]) -> io::Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        let mut file = BufWriter::with_capacity(CSV_BUFFER_CAPACITY, File::create(path)?);
        write_csv_line(&mut file, header.iter().copied())?;
        Ok(Self { file })
    }
}

impl<W: Write> CsvFile<W> {
    fn write_row(
        &mut self,
        write_fields: impl FnOnce(&mut CsvRow<'_, W>) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut row = CsvRow {
            file: &mut self.file,
            first: true,
        };
        write_fields(&mut row)?;
        row.finish()
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct CsvRow<'a, W> {
    file: &'a mut W,
    first: bool,
}

impl<W: Write> CsvRow<'_, W> {
    fn empty_field(&mut self) -> io::Result<()> {
        self.field_str("")
    }

    fn field_str(&mut self, field: &str) -> io::Result<()> {
        self.write_separator()?;
        write_csv_field(self.file, field)
    }

    fn field_display(&mut self, value: impl Display) -> io::Result<()> {
        self.write_separator()?;
        write!(self.file, "{value}")
    }

    fn field_option_display<T: Display>(&mut self, value: Option<T>) -> io::Result<()> {
        if let Some(value) = value {
            self.field_display(value)
        } else {
            self.empty_field()
        }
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

fn strategy_mode_text(mode: algo_mm_post_trade::RecordStrategyMode) -> &'static str {
    match mode {
        algo_mm_post_trade::RecordStrategyMode::Normal => "normal",
        algo_mm_post_trade::RecordStrategyMode::ReducePosition => "reduce_position",
        algo_mm_post_trade::RecordStrategyMode::NormalPaused => "normal_paused",
        algo_mm_post_trade::RecordStrategyMode::ReducePositionPaused => "reduce_position_paused",
        algo_mm_post_trade::RecordStrategyMode::Stopped => "stopped",
    }
}
