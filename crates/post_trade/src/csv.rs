use crate::{
    ActionRecord, ActionTriggerType, ActionType, BboRecord, FillRecord, PostTradeRecord,
    PostTradeSink, RecordStrategyMode,
};
use algo_mm_core::{OrderType, ResponseLifecycleTimestamps, Side, TimeInForce, Timestamp};
use algo_mm_execution::OrderEvent;
use std::{
    collections::BTreeMap,
    fmt::{Display, Write as FmtWrite},
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

const CSV_BUFFER_CAPACITY: usize = 1024 * 1024;

const ACTIONS_CSV_HEADER: &[&str] = &[
    "timestamp",
    "source_event_ts",
    "feed_receive_ts",
    "packet_publish_ts",
    "packet_receive_ts",
    "decision_ts",
    "action_enqueue_ts",
    "rpc_submit_start_ts",
    "rpc_submit_done_ts",
    "receipt_poll_start_ts",
    "strategy_id",
    "prod_strategy_id",
    "actor_id",
    "actor_type",
    "strategy_mode",
    "action_type",
    "trigger_type",
    "client_order_id",
    "instrument",
    "side",
    "price",
    "quantity",
    "order_type",
    "time_in_force",
    "position_instr",
    "fair_value_signal_id",
    "fair_value",
    "fair_value_is_valid",
    "best_bid_price",
    "best_bid_quantity",
    "best_ask_price",
    "best_ask_quantity",
];

const RESPONSES_CSV_HEADER: &[&str] = &[
    "timestamp",
    "receipt_observed_ts",
    "chain_block_ts",
    "response_apply_ts",
    "latest_market_data_source_ts_seen",
    "latest_market_data_receive_ts_seen",
    "response_type",
    "response_detail",
    "strategy_id",
    "prod_strategy_id",
    "actor_id",
    "actor_type",
    "client_order_id",
    "venue_order_id",
    "transaction_hash",
    "instrument",
    "side",
    "price",
    "quantity",
    "remaining_quantity",
    "fee_quote",
    "position_instr_after_fill",
    "fair_value_signal_id",
    "fair_value",
    "fair_value_is_valid",
    "fill_edge_bps",
    "best_bid_price",
    "best_bid_quantity",
    "best_ask_price",
    "best_ask_quantity",
];

#[derive(Clone, Debug)]
pub enum PostTradeResponseRecord {
    Accepted {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        venue_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    Rejected {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        reject_reason: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    CancelAccepted {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    CancelRejected {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        reject_reason: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    ModifyAccepted {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    ModifyRejected {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        reject_reason: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    Expired {
        timestamp: Timestamp,
        prod_strategy_id: u64,
        client_order_id: String,
        transaction_hash: Option<String>,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    },
    Fill(FillRecord),
}

impl PostTradeResponseRecord {
    pub fn from_order_event(
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Option<Self> {
        Self::from_order_event_with_bbo(event, fill_record, prod_strategy_id, None)
    }

    pub fn from_order_event_with_bbo(
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Option<Self> {
        Self::from_order_event_with_bbo_and_timing(
            event,
            fill_record,
            prod_strategy_id,
            bbo,
            ResponseLifecycleTimestamps::default(),
        )
    }

    pub fn from_order_event_with_bbo_and_timing(
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Option<Self> {
        match event {
            OrderEvent::Accepted {
                timestamp,
                client_order_id,
                venue_order_id,
                transaction_hash,
            } => Some(Self::Accepted {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                venue_order_id: venue_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::Rejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            } => Some(Self::Rejected {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                reject_reason: reason.clone(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::CancelAccepted {
                timestamp,
                client_order_id,
                transaction_hash,
            } => Some(Self::CancelAccepted {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::CancelRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            } => Some(Self::CancelRejected {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                reject_reason: reason.clone(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::ModifyAccepted {
                timestamp,
                client_order_id,
                transaction_hash,
                ..
            } => Some(Self::ModifyAccepted {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::ModifyRejected {
                timestamp,
                client_order_id,
                reason,
                transaction_hash,
            } => Some(Self::ModifyRejected {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                reject_reason: reason.clone(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::Expired {
                timestamp,
                client_order_id,
                transaction_hash,
            } => Some(Self::Expired {
                timestamp: *timestamp,
                prod_strategy_id,
                client_order_id: client_order_id.to_string(),
                transaction_hash: transaction_hash.clone(),
                bbo,
                timing,
            }),
            OrderEvent::Filled { .. } => fill_record.cloned().map(|mut record| {
                record.response_lifecycle_timestamps = timing;
                Self::Fill(record)
            }),
        }
    }
}

pub struct CsvPostTradeWriter<A, R> {
    actions_csv: CsvFile<A>,
    responses_csv: CsvFile<R>,
    context: PostTradeCsvContext,
    flush_on_write: bool,
}

impl CsvPostTradeWriter<BufWriter<File>, BufWriter<File>> {
    pub fn create(actions_path: &Path, responses_path: &Path) -> io::Result<Self> {
        Ok(Self {
            actions_csv: CsvFile::create(actions_path, ACTIONS_CSV_HEADER)?,
            responses_csv: CsvFile::create(responses_path, RESPONSES_CSV_HEADER)?,
            context: PostTradeCsvContext::default(),
            flush_on_write: true,
        })
    }

    pub fn append(actions_path: &Path, responses_path: &Path) -> io::Result<Self> {
        Ok(Self {
            actions_csv: CsvFile::append(actions_path, ACTIONS_CSV_HEADER)?,
            responses_csv: CsvFile::append(responses_path, RESPONSES_CSV_HEADER)?,
            context: PostTradeCsvContext::default(),
            flush_on_write: true,
        })
    }

    pub fn create_buffered(actions_path: &Path, responses_path: &Path) -> io::Result<Self> {
        Ok(Self {
            actions_csv: CsvFile::create(actions_path, ACTIONS_CSV_HEADER)?,
            responses_csv: CsvFile::create(responses_path, RESPONSES_CSV_HEADER)?,
            context: PostTradeCsvContext::default(),
            flush_on_write: false,
        })
    }
}

impl<A: Write, R: Write> CsvPostTradeWriter<A, R> {
    pub fn write_action(&mut self, record: &ActionRecord) -> io::Result<()> {
        self.context.record_action(record);
        self.actions_csv
            .write_row(|row| write_action_csv_row(row, record, &self.context))?;
        if self.flush_on_write {
            self.actions_csv.flush()?;
        }
        Ok(())
    }

    pub fn write_response(&mut self, record: &PostTradeResponseRecord) -> io::Result<()> {
        self.responses_csv
            .write_row(|row| write_response_csv_row(row, record, &self.context))?;
        self.context.finish_response(record);
        if self.flush_on_write {
            self.responses_csv.flush()?;
        }
        Ok(())
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.actions_csv.flush()?;
        self.responses_csv.flush()
    }
}

impl<A: Write, R: Write> PostTradeSink for CsvPostTradeWriter<A, R> {
    type Error = io::Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        match record {
            PostTradeRecord::Action(record) => {
                self.write_action(&record)?;
            }
            PostTradeRecord::Fill(_) => {
                self.context.fills += 1;
            }
        }
        Ok(())
    }

    fn write_order_response(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        if let Some(record) =
            PostTradeResponseRecord::from_order_event(event, fill_record, prod_strategy_id)
        {
            self.write_response(&record)?;
        }
        Ok(())
    }

    fn write_order_response_with_bbo(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Result<(), Self::Error> {
        self.write_order_response_with_timing(
            event,
            fill_record,
            prod_strategy_id,
            bbo,
            ResponseLifecycleTimestamps::default(),
        )
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        if let Some(record) = PostTradeResponseRecord::from_order_event_with_bbo_and_timing(
            event,
            fill_record,
            prod_strategy_id,
            bbo,
            timing,
        ) {
            self.write_response(&record)?;
        }
        Ok(())
    }
}

pub struct PostTradeLogWriter<J, A, R> {
    jsonl: crate::JsonlPostTradeWriter<J>,
    csv: CsvPostTradeWriter<A, R>,
}

impl PostTradeLogWriter<BufWriter<File>, BufWriter<File>, BufWriter<File>> {
    pub fn open(jsonl_path: &Path, actions_path: &Path, responses_path: &Path) -> io::Result<Self> {
        Ok(Self {
            jsonl: crate::JsonlPostTradeWriter::new(open_append_file(jsonl_path)?),
            csv: CsvPostTradeWriter::append(actions_path, responses_path)?,
        })
    }
}

impl<J: Write, A: Write, R: Write> PostTradeSink for PostTradeLogWriter<J, A, R> {
    type Error = io::Error;

    fn write_record(&mut self, record: PostTradeRecord) -> Result<(), Self::Error> {
        self.csv.write_record(record.clone())?;
        self.jsonl.write_record(record)
    }

    fn write_order_response(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
    ) -> Result<(), Self::Error> {
        self.csv
            .write_order_response(event, fill_record, prod_strategy_id)
    }

    fn write_order_response_with_bbo(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
    ) -> Result<(), Self::Error> {
        self.csv
            .write_order_response_with_bbo(event, fill_record, prod_strategy_id, bbo)
    }

    fn write_order_response_with_timing(
        &mut self,
        event: &OrderEvent,
        fill_record: Option<&FillRecord>,
        prod_strategy_id: u64,
        bbo: Option<BboRecord>,
        timing: ResponseLifecycleTimestamps,
    ) -> Result<(), Self::Error> {
        self.csv
            .write_order_response_with_timing(event, fill_record, prod_strategy_id, bbo, timing)
    }
}

pub fn write_post_trade_csv_logs(
    records: &[PostTradeRecord],
    responses: &[PostTradeResponseRecord],
    action_log_path: &Path,
    response_log_path: &Path,
) -> io::Result<(usize, usize, usize, usize)> {
    let response_fills = responses
        .iter()
        .filter(|record| matches!(record, PostTradeResponseRecord::Fill(_)))
        .count();
    let mut csv_context = PostTradeCsvContext::from_records(records);

    let mut actions_csv = CsvFile::create(action_log_path, ACTIONS_CSV_HEADER)?;
    for record in records {
        if let PostTradeRecord::Action(record) = record {
            actions_csv.write_row(|row| write_action_csv_row(row, record, &csv_context))?;
        }
    }
    actions_csv.flush()?;

    let mut responses_csv = CsvFile::create(response_log_path, RESPONSES_CSV_HEADER)?;
    for record in responses {
        responses_csv.write_row(|row| write_response_csv_row(row, record, &csv_context))?;
    }
    responses_csv.flush()?;
    csv_context.flush_counts(response_fills)
}

pub fn derived_csv_paths_from_jsonl(jsonl_path: &Path) -> (PathBuf, PathBuf) {
    let directory = jsonl_path.with_extension("");
    (
        directory.join("actions.csv"),
        directory.join("responses.csv"),
    )
}

#[derive(Default)]
struct PostTradeCsvContext {
    display_client_order_ids: BTreeMap<String, usize>,
    next_display_client_order_id: usize,
    submit_actions: BTreeMap<String, ActionRecord>,
    cancel_actions: BTreeMap<String, ActionRecord>,
    modify_actions: BTreeMap<String, ActionRecord>,
    submits: usize,
    cancels: usize,
    fills: usize,
}

impl PostTradeCsvContext {
    fn from_records(records: &[PostTradeRecord]) -> Self {
        let mut context = Self::default();
        for record in records {
            match record {
                PostTradeRecord::Action(action) => context.record_action(action),
                PostTradeRecord::Fill(_) => context.fills += 1,
            }
        }
        context
    }

    fn record_action(&mut self, action: &ActionRecord) {
        match action.action_type {
            ActionType::Submit | ActionType::IocSubmit => self.submits += 1,
            ActionType::Cancel => self.cancels += 1,
            ActionType::Modify => {}
        }
        let Some(client_order_id) = action.client_order_id.as_ref() else {
            return;
        };
        let raw_id = client_order_id.to_string();
        match action.action_type {
            ActionType::Submit | ActionType::IocSubmit => {
                if !self.display_client_order_ids.contains_key(&raw_id) {
                    self.next_display_client_order_id += 1;
                    self.display_client_order_ids
                        .insert(raw_id.clone(), self.next_display_client_order_id);
                }
                self.submit_actions.entry(raw_id).or_insert(action.clone());
            }
            ActionType::Cancel => {
                self.cancel_actions.insert(raw_id, action.clone());
            }
            ActionType::Modify => {
                self.modify_actions.insert(raw_id, action.clone());
            }
        }
    }

    fn write_display_client_order_id<W: Write>(
        &self,
        row: &mut CsvRow<'_, W>,
        client_order_id: &str,
    ) -> io::Result<()> {
        if let Some(display_id) = self.display_client_order_ids.get(client_order_id) {
            row.field_display(*display_id)
        } else {
            row.field_str(client_order_id)
        }
    }

    fn submit_action(&self, client_order_id: &str) -> Option<&ActionRecord> {
        self.submit_actions.get(client_order_id)
    }

    fn cancel_action(&self, client_order_id: &str) -> Option<&ActionRecord> {
        self.cancel_actions.get(client_order_id)
    }

    fn modify_action(&self, client_order_id: &str) -> Option<&ActionRecord> {
        self.modify_actions.get(client_order_id)
    }

    fn finish_response(&mut self, record: &PostTradeResponseRecord) {
        match record {
            PostTradeResponseRecord::Accepted {
                client_order_id: _, ..
            } => {}
            PostTradeResponseRecord::Rejected {
                client_order_id, ..
            }
            | PostTradeResponseRecord::Expired {
                client_order_id, ..
            } => {
                self.submit_actions.remove(client_order_id);
            }
            PostTradeResponseRecord::CancelAccepted {
                client_order_id, ..
            } => {
                self.cancel_actions.remove(client_order_id);
                self.submit_actions.remove(client_order_id);
            }
            PostTradeResponseRecord::CancelRejected {
                client_order_id, ..
            } => {
                self.cancel_actions.remove(client_order_id);
            }
            PostTradeResponseRecord::ModifyAccepted {
                client_order_id, ..
            }
            | PostTradeResponseRecord::ModifyRejected {
                client_order_id, ..
            } => {
                self.modify_actions.remove(client_order_id);
            }
            PostTradeResponseRecord::Fill(record) => {
                if record.remaining_quantity <= 0.0 {
                    self.submit_actions.remove(record.client_order_id.as_str());
                }
            }
        }
    }

    fn flush_counts(&mut self, response_fills: usize) -> io::Result<(usize, usize, usize, usize)> {
        Ok((self.submits, self.cancels, self.fills, response_fills))
    }
}

fn write_action_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    record: &ActionRecord,
    context: &PostTradeCsvContext,
) -> io::Result<()> {
    row.field_display(record.timestamp)?;
    write_action_lifecycle_timestamps(row, record)?;
    row.field_display_escaped(&record.strategy_id)?;
    row.field_display(record.prod_strategy_id)?;
    row.field_display_escaped(&record.actor_id)?;
    row.field_str(&record.actor_type)?;
    row.field_str(strategy_mode_text(record.strategy_mode))?;
    row.field_str(action_type_text(record.action_type))?;
    row.field_str(trigger_type_text(record.trigger_type))?;
    if let Some(client_order_id) = record.client_order_id.as_ref() {
        context.write_display_client_order_id(row, client_order_id.as_str())?;
    } else {
        row.empty_field()?;
    }
    row.field_display_escaped(&record.instrument)?;
    row.field_str(side_text(record.side))?;
    row.field_option_display(record.price)?;
    row.field_option_display(record.quantity)?;
    row.field_option_str(record.order_type.map(order_type_text))?;
    row.field_option_str(record.time_in_force.map(time_in_force_text))?;
    row.field_display(record.position_instr)?;
    row.field_display_escaped(&record.fair_value_signal_id)?;
    row.field_display(record.fair_value)?;
    row.field_display(record.fair_value_is_valid)?;
    row.field_option_display(record.bbo.best_bid_price)?;
    row.field_option_display(record.bbo.best_bid_quantity)?;
    row.field_option_display(record.bbo.best_ask_price)?;
    row.field_option_display(record.bbo.best_ask_quantity)
}

fn write_action_lifecycle_timestamps(
    row: &mut CsvRow<'_, impl Write>,
    record: &ActionRecord,
) -> io::Result<()> {
    let timestamps = record.lifecycle_timestamps;
    row.field_option_display(timestamps.source_event_ts)?;
    row.field_option_display(timestamps.feed_receive_ts)?;
    row.field_option_display(timestamps.packet_publish_ts)?;
    row.field_option_display(timestamps.packet_receive_ts)?;
    row.field_option_display(timestamps.decision_ts)?;
    row.field_option_display(timestamps.action_enqueue_ts)?;
    row.field_option_display(timestamps.rpc_submit_start_ts)?;
    row.field_option_display(timestamps.rpc_submit_done_ts)?;
    row.field_option_display(timestamps.receipt_poll_start_ts)
}

fn write_response_lifecycle_timestamps(
    row: &mut CsvRow<'_, impl Write>,
    timestamps: ResponseLifecycleTimestamps,
) -> io::Result<()> {
    row.field_option_display(timestamps.receipt_observed_ts)?;
    row.field_option_display(timestamps.chain_block_ts)?;
    row.field_option_display(timestamps.response_apply_ts)?;
    row.field_option_display(timestamps.latest_market_data_source_ts_seen)?;
    row.field_option_display(timestamps.latest_market_data_receive_ts_seen)
}

fn write_response_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    record: &PostTradeResponseRecord,
    context: &PostTradeCsvContext,
) -> io::Result<()> {
    match record {
        PostTradeResponseRecord::Accepted {
            timestamp,
            prod_strategy_id,
            client_order_id,
            venue_order_id,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "accepted",
            *prod_strategy_id,
            client_order_id,
            Some(venue_order_id.as_str()),
            None,
            transaction_hash.as_deref(),
            context.submit_action(client_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::Rejected {
            timestamp,
            prod_strategy_id,
            client_order_id,
            reject_reason,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "rejected",
            *prod_strategy_id,
            client_order_id,
            None,
            Some(reject_reason.as_str()),
            transaction_hash.as_deref(),
            context.submit_action(client_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::CancelAccepted {
            timestamp,
            prod_strategy_id,
            client_order_id,
            transaction_hash,
            bbo,
            timing,
        } => {
            let action = context.cancel_action(client_order_id);
            let venue_order_id = action.and_then(|action| action.venue_order_id.as_ref());
            write_response_event_csv_row(
                row,
                *timestamp,
                *timing,
                "cancel_accepted",
                *prod_strategy_id,
                client_order_id,
                venue_order_id.map(|venue_order_id| venue_order_id.as_str()),
                None,
                transaction_hash.as_deref(),
                action,
                bbo.as_ref(),
                context,
            )
        }
        PostTradeResponseRecord::CancelRejected {
            timestamp,
            prod_strategy_id,
            client_order_id,
            reject_reason,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "cancel_rejected",
            *prod_strategy_id,
            client_order_id,
            None,
            Some(reject_reason.as_str()),
            transaction_hash.as_deref(),
            context.cancel_action(client_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::ModifyAccepted {
            timestamp,
            prod_strategy_id,
            client_order_id,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "modify_accepted",
            *prod_strategy_id,
            client_order_id,
            None,
            None,
            transaction_hash.as_deref(),
            context.modify_action(client_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::ModifyRejected {
            timestamp,
            prod_strategy_id,
            client_order_id,
            reject_reason,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "modify_rejected",
            *prod_strategy_id,
            client_order_id,
            None,
            Some(reject_reason.as_str()),
            transaction_hash.as_deref(),
            context.modify_action(client_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::Expired {
            timestamp,
            prod_strategy_id,
            client_order_id,
            transaction_hash,
            bbo,
            timing,
        } => write_response_event_csv_row(
            row,
            *timestamp,
            *timing,
            "expired",
            *prod_strategy_id,
            client_order_id,
            None,
            None,
            transaction_hash.as_deref(),
            context.submit_action(client_order_id),
            bbo.as_ref(),
            context,
        ),
        PostTradeResponseRecord::Fill(record) => {
            row.field_display(record.timestamp)?;
            write_response_lifecycle_timestamps(row, record.response_lifecycle_timestamps)?;
            row.field_str("fill")?;
            row.empty_field()?;
            row.field_display_escaped(&record.strategy_id)?;
            row.field_display(record.prod_strategy_id)?;
            row.field_display_escaped(&record.actor_id)?;
            row.field_str(&record.actor_type)?;
            context.write_display_client_order_id(row, record.client_order_id.as_str())?;
            row.empty_field()?;
            row.field_str(&record.transaction_hash)?;
            row.field_display_escaped(&record.instrument)?;
            row.field_str(side_text(record.side))?;
            row.field_display(record.price)?;
            row.field_display(record.quantity)?;
            row.field_display(record.remaining_quantity)?;
            row.field_display(record.fee_quote)?;
            row.field_display(record.position_instr_after_fill)?;
            row.field_display_escaped(&record.fair_value_signal_id)?;
            row.field_display(record.fair_value)?;
            row.field_display(record.fair_value_is_valid)?;
            row.field_option_display(record.fill_edge_bps)?;
            row.field_option_display(record.bbo.best_bid_price)?;
            row.field_option_display(record.bbo.best_bid_quantity)?;
            row.field_option_display(record.bbo.best_ask_price)?;
            row.field_option_display(record.bbo.best_ask_quantity)
        }
    }
}

fn write_response_event_csv_row(
    row: &mut CsvRow<'_, impl Write>,
    timestamp: Timestamp,
    timing: ResponseLifecycleTimestamps,
    response_type: &str,
    prod_strategy_id: u64,
    client_order_id: &str,
    venue_order_id: Option<&str>,
    reject_reason: Option<&str>,
    transaction_hash: Option<&str>,
    action: Option<&ActionRecord>,
    response_bbo: Option<&BboRecord>,
    context: &PostTradeCsvContext,
) -> io::Result<()> {
    if let Some(action) = action {
        row.field_display(timestamp)?;
        write_response_lifecycle_timestamps(row, timing)?;
        row.field_str(response_type)?;
        row.field_option_str(reject_reason)?;
        row.field_display_escaped(&action.strategy_id)?;
        row.field_display(action.prod_strategy_id)?;
        row.field_display_escaped(&action.actor_id)?;
        row.field_str(&action.actor_type)?;
        context.write_display_client_order_id(row, client_order_id)?;
        row.field_option_str(venue_order_id)?;
        row.field_option_str(transaction_hash)?;
        row.field_display_escaped(&action.instrument)?;
        row.field_str(side_text(action.side))?;
        row.field_option_display(action.price)?;
        row.field_option_display(action.quantity)?;
        write_response_event_remaining_quantity(row, response_type, action)?;
        row.field_str("0")?;
        row.field_display(action.position_instr)?;
        row.field_display_escaped(&action.fair_value_signal_id)?;
        row.field_display(action.fair_value)?;
        row.field_display(action.fair_value_is_valid)?;
        row.empty_field()?;
        row.field_option_display(response_bbo.and_then(|bbo| bbo.best_bid_price))?;
        row.field_option_display(response_bbo.and_then(|bbo| bbo.best_bid_quantity))?;
        row.field_option_display(response_bbo.and_then(|bbo| bbo.best_ask_price))?;
        return row.field_option_display(response_bbo.and_then(|bbo| bbo.best_ask_quantity));
    }

    row.field_display(timestamp)?;
    write_response_lifecycle_timestamps(row, timing)?;
    row.field_str(response_type)?;
    row.field_option_str(reject_reason)?;
    row.empty_field()?;
    row.field_display(prod_strategy_id)?;
    row.empty_field()?;
    row.empty_field()?;
    context.write_display_client_order_id(row, client_order_id)?;
    row.field_option_str(venue_order_id)?;
    row.field_option_str(transaction_hash)?;
    for _ in 0..12 {
        row.empty_field()?;
    }
    row.field_option_display(response_bbo.and_then(|bbo| bbo.best_bid_price))?;
    row.field_option_display(response_bbo.and_then(|bbo| bbo.best_bid_quantity))?;
    row.field_option_display(response_bbo.and_then(|bbo| bbo.best_ask_price))?;
    row.field_option_display(response_bbo.and_then(|bbo| bbo.best_ask_quantity))
}

fn write_response_event_remaining_quantity(
    row: &mut CsvRow<'_, impl Write>,
    response_type: &str,
    action: &ActionRecord,
) -> io::Result<()> {
    match response_type {
        "accepted" | "modify_accepted" => row.field_option_display(action.quantity),
        "cancel_accepted" => row.field_str("0"),
        _ => row.empty_field(),
    }
}

struct CsvFile<W> {
    file: W,
    scratch: String,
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
        Ok(Self {
            file,
            scratch: String::with_capacity(64),
        })
    }

    fn append(path: &Path, header: &[&str]) -> io::Result<Self> {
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
    fn write_row(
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

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

struct CsvRow<'a, W> {
    file: &'a mut W,
    first: bool,
    scratch: &'a mut String,
}

impl<W: Write> CsvRow<'_, W> {
    fn empty_field(&mut self) -> io::Result<()> {
        self.field_str("")
    }

    fn field_str(&mut self, field: &str) -> io::Result<()> {
        self.write_separator()?;
        write_csv_field(self.file, field)
    }

    fn field_option_str(&mut self, field: Option<&str>) -> io::Result<()> {
        self.field_str(field.unwrap_or_default())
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

    fn field_display_escaped(&mut self, value: impl Display) -> io::Result<()> {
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

fn open_append_file(path: &Path) -> io::Result<BufWriter<File>> {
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

fn strategy_mode_text(mode: RecordStrategyMode) -> &'static str {
    match mode {
        RecordStrategyMode::Normal => "normal",
        RecordStrategyMode::ReducePosition => "reduce_position",
        RecordStrategyMode::NormalPaused => "normal_paused",
        RecordStrategyMode::ReducePositionPaused => "reduce_position_paused",
        RecordStrategyMode::Stopped => "stopped",
    }
}

fn action_type_text(action_type: ActionType) -> &'static str {
    match action_type {
        ActionType::Submit => "submit",
        ActionType::Cancel => "cancel",
        ActionType::IocSubmit => "ioc_submit",
        ActionType::Modify => "modify",
    }
}

fn trigger_type_text(trigger_type: ActionTriggerType) -> &'static str {
    match trigger_type {
        ActionTriggerType::MarketData => "market_data",
        ActionTriggerType::EndOfPacket => "end_of_packet",
        ActionTriggerType::TimeClock => "time_clock",
        ActionTriggerType::ManualControl => "manual_control",
        ActionTriggerType::Shutdown => "shutdown",
        ActionTriggerType::StaleFeed => "stale_feed",
        ActionTriggerType::CrossedBook => "crossed_book",
        ActionTriggerType::Accepted => "accepted",
        ActionTriggerType::Rejected => "rejected",
        ActionTriggerType::CancelAccepted => "cancel_accepted",
        ActionTriggerType::CancelRejected => "cancel_rejected",
        ActionTriggerType::ModifyAccepted => "modify_accepted",
        ActionTriggerType::ModifyRejected => "modify_rejected",
        ActionTriggerType::Fill => "fill",
        ActionTriggerType::Expired => "expired",
    }
}

fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

fn order_type_text(order_type: OrderType) -> &'static str {
    match order_type {
        OrderType::Limit => "limit",
        OrderType::Ioc => "ioc",
    }
}

fn time_in_force_text(time_in_force: TimeInForce) -> &'static str {
    match time_in_force {
        TimeInForce::Gtc => "gtc",
        TimeInForce::Ioc => "ioc",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BboRecord, PostTradeRecord};
    use algo_mm_core::{
        ActionLifecycleTimestamps, ActorId, ClientOrderId, InstrumentId,
        ResponseLifecycleTimestamps, SignalId, StrategyId, VenueOrderId,
    };
    use algo_mm_execution::SubmitOrderRequest;

    #[test]
    fn streaming_csv_writer_writes_actions_and_order_responses() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = ActionRecord {
            timestamp: 100,
            lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            strategy_mode: RecordStrategyMode::Normal,
            action_type: ActionType::Submit,
            trigger_type: ActionTriggerType::MarketData,
            client_order_id: Some(ClientOrderId::from("Strategy:s|Quoter:q|buy|1")),
            venue_order_id: None,
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
            price: Some(99.98),
            quantity: Some(1000.0),
            order_type: Some(OrderType::Limit),
            time_in_force: Some(TimeInForce::Gtc),
            position_instr: 0.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: Some(99.0),
                best_bid_quantity: Some(10.0),
                best_ask_price: Some(101.0),
                best_ask_quantity: Some(20.0),
            },
            top_level_signals: Vec::new(),
        };

        writer
            .write_record(PostTradeRecord::Action(action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::Accepted {
                    timestamp: 101,
                    client_order_id: action.client_order_id.clone().unwrap(),
                    venue_order_id: VenueOrderId::from("venue-1"),
                    transaction_hash: Some("0xsubmit".to_owned()),
                },
                None,
                42,
            )
            .unwrap();
        let mut rejected_action = action.clone();
        rejected_action.timestamp = 102;
        rejected_action.client_order_id = Some(ClientOrderId::from("Strategy:s|Quoter:q|sell|2"));
        rejected_action.side = Side::Sell;
        writer
            .write_record(PostTradeRecord::Action(rejected_action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::Rejected {
                    timestamp: 103,
                    client_order_id: rejected_action.client_order_id.clone().unwrap(),
                    reason: "post_only_would_cross_resting_liquidity".to_owned(),
                    transaction_hash: Some("0xrejected".to_owned()),
                },
                None,
                42,
            )
            .unwrap();
        let mut cancel_action = action.clone();
        cancel_action.timestamp = 104;
        cancel_action.action_type = ActionType::Cancel;
        cancel_action.trigger_type = ActionTriggerType::MarketData;
        cancel_action.venue_order_id = Some(VenueOrderId::from("venue-1"));
        writer
            .write_record(PostTradeRecord::Action(cancel_action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::CancelRejected {
                    timestamp: 105,
                    client_order_id: cancel_action.client_order_id.clone().unwrap(),
                    reason: "unknown_simulated_order".to_owned(),
                    transaction_hash: Some("0xcancel-rejected".to_owned()),
                },
                None,
                42,
            )
            .unwrap();

        writer
            .write_record(PostTradeRecord::Action(cancel_action.clone()))
            .unwrap();
        writer
            .write_order_response(
                &OrderEvent::CancelAccepted {
                    timestamp: 106,
                    client_order_id: cancel_action.client_order_id.clone().unwrap(),
                    transaction_hash: Some("0xcancel".to_owned()),
                },
                None,
                42,
            )
            .unwrap();

        let (actions, responses) = writer.into_strings();
        assert!(actions.contains("timestamp,source_event_ts,feed_receive_ts,packet_publish_ts"));
        assert!(actions.contains("100,,,,,,,,,,Strategy:s,42,Quoter:q,Quoter,normal,submit"));
        assert!(
            responses.contains("timestamp,receipt_observed_ts,chain_block_ts,response_apply_ts")
        );
        assert!(
            responses
                .contains("101,,,,,,accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,0xsubmit")
        );
        assert!(responses.contains(
            "101,,,,,,accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,0xsubmit,KURU.MONUSDC,buy,99.98,1000,1000,0,0,Midpoint:fair,100,true,,,,"
        ));
        assert!(responses.contains(
            "103,,,,,,rejected,post_only_would_cross_resting_liquidity,Strategy:s,42,Quoter:q,Quoter,2,,0xrejected"
        ));
        assert!(responses.contains(
            "105,,,,,,cancel_rejected,unknown_simulated_order,Strategy:s,42,Quoter:q,Quoter,1,,0xcancel-rejected"
        ));
        assert!(responses.contains(
            "106,,,,,,cancel_accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,0xcancel"
        ));
    }

    #[test]
    fn response_csv_uses_explicit_response_bbo() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = ActionRecord {
            timestamp: 100,
            lifecycle_timestamps: ActionLifecycleTimestamps::default(),
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            strategy_mode: RecordStrategyMode::Normal,
            action_type: ActionType::Submit,
            trigger_type: ActionTriggerType::MarketData,
            client_order_id: Some(ClientOrderId::from("Strategy:s|Quoter:q|buy|1")),
            venue_order_id: None,
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
            price: Some(99.98),
            quantity: Some(1000.0),
            order_type: Some(OrderType::Limit),
            time_in_force: Some(TimeInForce::Gtc),
            position_instr: 0.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: Some(99.0),
                best_bid_quantity: Some(10.0),
                best_ask_price: Some(101.0),
                best_ask_quantity: Some(20.0),
            },
            top_level_signals: Vec::new(),
        };

        writer
            .write_record(PostTradeRecord::Action(action.clone()))
            .unwrap();
        writer
            .write_response(&PostTradeResponseRecord::Accepted {
                timestamp: 101,
                prod_strategy_id: 42,
                client_order_id: action.client_order_id.unwrap().to_string(),
                venue_order_id: "venue-1".to_owned(),
                transaction_hash: Some("0xsubmit".to_owned()),
                bbo: Some(BboRecord {
                    best_bid_price: Some(98.5),
                    best_bid_quantity: Some(9.0),
                    best_ask_price: Some(100.5),
                    best_ask_quantity: Some(19.0),
                }),
                timing: ResponseLifecycleTimestamps::default(),
            })
            .unwrap();

        let (_actions, responses) = writer.into_strings();
        assert!(responses.contains(
            "101,,,,,,accepted,,Strategy:s,42,Quoter:q,Quoter,1,venue-1,0xsubmit,KURU.MONUSDC,buy,99.98,1000,1000,0,0,Midpoint:fair,100,true,,98.5,9,100.5,19"
        ));
        assert!(!responses.contains("99,10,101,20"));
    }

    #[test]
    fn csv_writes_lifecycle_timestamps() {
        let mut writer = CsvPostTradeWriter::create_in_memory().unwrap();
        let action = ActionRecord {
            timestamp: 100,
            lifecycle_timestamps: ActionLifecycleTimestamps {
                source_event_ts: Some(1),
                feed_receive_ts: Some(2),
                packet_publish_ts: Some(3),
                packet_receive_ts: Some(4),
                decision_ts: Some(5),
                action_enqueue_ts: Some(6),
                rpc_submit_start_ts: Some(7),
                rpc_submit_done_ts: Some(8),
                receipt_poll_start_ts: Some(9),
            },
            strategy_id: StrategyId::from("Strategy:s"),
            prod_strategy_id: 42,
            actor_id: ActorId::from("Quoter:q"),
            actor_type: "Quoter".to_owned(),
            strategy_mode: RecordStrategyMode::Normal,
            action_type: ActionType::Submit,
            trigger_type: ActionTriggerType::MarketData,
            client_order_id: Some(ClientOrderId::from("Strategy:s|Quoter:q|buy|1")),
            venue_order_id: None,
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
            price: Some(99.98),
            quantity: Some(1000.0),
            order_type: Some(OrderType::Limit),
            time_in_force: Some(TimeInForce::Gtc),
            position_instr: 0.0,
            fair_value_signal_id: SignalId::from("Midpoint:fair"),
            fair_value: 100.0,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: Some(99.0),
                best_bid_quantity: Some(10.0),
                best_ask_price: Some(101.0),
                best_ask_quantity: Some(20.0),
            },
            top_level_signals: Vec::new(),
        };
        let client_order_id = action.client_order_id.clone().unwrap().to_string();
        writer
            .write_record(PostTradeRecord::Action(action.clone()))
            .unwrap();
        writer
            .write_response(&PostTradeResponseRecord::Accepted {
                timestamp: 101,
                prod_strategy_id: 42,
                client_order_id,
                venue_order_id: "venue-1".to_owned(),
                transaction_hash: Some("0xsubmit".to_owned()),
                bbo: None,
                timing: ResponseLifecycleTimestamps {
                    receipt_observed_ts: Some(10),
                    chain_block_ts: Some(11),
                    response_apply_ts: Some(12),
                    latest_market_data_source_ts_seen: Some(13),
                    latest_market_data_receive_ts_seen: Some(14),
                },
            })
            .unwrap();

        let (actions, responses) = writer.into_strings();
        assert!(actions.contains("100,1,2,3,4,5,6,7,8,9,Strategy:s"));
        assert!(responses.contains("101,10,11,12,13,14,accepted"));
    }

    impl CsvPostTradeWriter<Vec<u8>, Vec<u8>> {
        fn create_in_memory() -> io::Result<Self> {
            let mut actions_csv = CsvFile {
                file: Vec::new(),
                scratch: String::with_capacity(64),
            };
            let mut responses_csv = CsvFile {
                file: Vec::new(),
                scratch: String::with_capacity(64),
            };
            write_csv_line(&mut actions_csv.file, ACTIONS_CSV_HEADER.iter().copied())?;
            write_csv_line(
                &mut responses_csv.file,
                RESPONSES_CSV_HEADER.iter().copied(),
            )?;
            Ok(Self {
                actions_csv,
                responses_csv,
                context: PostTradeCsvContext::default(),
                flush_on_write: true,
            })
        }

        fn into_strings(self) -> (String, String) {
            (
                String::from_utf8(self.actions_csv.file).unwrap(),
                String::from_utf8(self.responses_csv.file).unwrap(),
            )
        }
    }

    #[allow(dead_code)]
    fn submit_request() -> SubmitOrderRequest {
        SubmitOrderRequest {
            timestamp: 100,
            client_order_id: ClientOrderId::from("Strategy:s|Quoter:q|buy|1"),
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            price: 99.98,
            quantity: 1000.0,
            post_only: false,
        }
    }
}
