use super::event::{Event, Payload};
use crate::avro_files::{finalize_avro_file_at, live_segment_end_for, live_segment_start_for};
use anyhow::{Context, Result, ensure};
use apache_avro::{Codec, Schema, Writer};
use chrono::{DateTime, Utc};
use std::{
    fs::{self, File, OpenOptions},
    io::BufWriter,
    path::PathBuf,
};

pub(crate) struct Archive {
    root: PathBuf,
    /// The market's definition, written into every segment's header.
    definition_json: String,
    schema: &'static Schema,
    codec: Codec,
    duration_ns: i64,
    first_ns: Option<i64>,
    current: Option<OpenFile>,
    last_book: Option<Event>,
}
struct OpenFile {
    start: i64,
    end: i64,
    path: PathBuf,
    writer: Writer<'static, BufWriter<File>>,
}
impl Archive {
    pub fn new(
        root: PathBuf,
        definition_json: String,
        schema: &'static Schema,
        codec: Codec,
        duration_ns: i64,
    ) -> Result<Self> {
        ensure!(duration_ns > 0, "invalid segment duration");
        Ok(Self {
            root,
            definition_json,
            schema,
            codec,
            duration_ns,
            first_ns: None,
            current: None,
            last_book: None,
        })
    }
    pub fn append(&mut self, event: &Event) -> Result<()> {
        let first = *self.first_ns.get_or_insert(event.timestamp_ns);
        let start = live_segment_start_for(event.timestamp_ns, first, Some(self.duration_ns));
        if self.current.as_ref().is_none_or(|f| f.start != start) {
            self.close()?;
            let date = DateTime::<Utc>::from_timestamp_nanos(start)
                .format("%Y/%m/%d")
                .to_string();
            let dir = self.root.join(&event.raw_symbol).join(date);
            fs::create_dir_all(&dir)?;
            let path = dir.join(format!("{start}.avro"));
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&path)
                .with_context(|| format!("create {}", path.display()))?;
            let mut writer = Writer::builder()
                .schema(self.schema)
                .writer(BufWriter::new(file))
                .codec(self.codec)
                .block_size(crate::avro_files::AVRO_BLOCK_SIZE)
                .build();
            for (key, value) in [
                ("exchange", "hellotrade"),
                ("dataset_kind", "events"),
                ("raw_symbol", event.raw_symbol.as_str()),
                ("market_definition", self.definition_json.as_str()),
                ("timestamp_basis", "receive"),
                ("schema_version", "1"),
            ] {
                writer.add_user_metadata(key.into(), value)?;
            }
            self.current = Some(OpenFile {
                start,
                end: live_segment_end_for(start, Some(self.duration_ns)),
                path,
                writer,
            });
            if let Some(mut seed) = self.last_book.clone() {
                seed.timestamp_ns = start;
                seed.checkpoint = true;
                self.write(&seed)?;
            }
        }
        self.write(event)?;
        if matches!(event.payload, Payload::Book { .. }) {
            self.last_book = Some(event.clone());
        }
        Ok(())
    }
    fn write(&mut self, event: &Event) -> Result<()> {
        self.current
            .as_mut()
            .context("archive not open")?
            .writer
            .append(event.to_avro())?;
        Ok(())
    }
    pub fn flush(&mut self) -> Result<()> {
        if let Some(file) = self.current.as_mut() {
            file.writer.flush()?;
        }
        Ok(())
    }
    pub fn close_expired(&mut self, now: i64) -> Result<()> {
        if self.current.as_ref().is_some_and(|f| now >= f.end) {
            self.close_at(now)?;
        }
        Ok(())
    }
    pub fn close(&mut self) -> Result<()> {
        let now = Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX);
        self.close_at(now)
    }
    /// Name the file for its window's cutoff, except the last file of a run,
    /// which stops where the writer did.
    fn close_at(&mut self, now: i64) -> Result<()> {
        if let Some(mut file) = self.current.take() {
            file.writer.flush()?;
            drop(file.writer);
            finalize_avro_file_at(&file.path, file.start, file.end.min(now))?;
        }
        Ok(())
    }
}
