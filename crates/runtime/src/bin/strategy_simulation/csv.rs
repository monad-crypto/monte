use crate::records::SimulationStateRecord;
use algo_mm_post_trade::{CsvFile, CsvRow};
use std::{
    io::{self, Write},
    path::Path,
};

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
    row.field_str(algo_mm_post_trade::RecordStrategyMode::from(record.mode).as_str())?;
    row.field_option_display(record.pnl)?;
    row.field_display(record.high_water_mark)?;
    row.field_option_display(record.drawdown)?;
    row.field_option_display(record.fair_value)?;
    row.field_display(record.fair_value_is_valid)
}
