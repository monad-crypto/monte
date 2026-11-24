//! Writing closed windows off the recording task.
//!
//! A window holds 15 minutes of a venue's rows, and compressing them at the
//! production zstd level takes long enough that doing it on the recording
//! task holds up the venue's live stream at every segment boundary. Follow
//! mode hands each closed window here instead: one thread per recorder, at
//! background priority, writes windows in the order they closed, then runs
//! what the venue persists for that window, so a persisted file never claims
//! more than the archive holds.
//!
//! A write that fails stops the recorder at its next block, as it would have
//! when writing inline. A window still queued when the process is killed is
//! simply missing, and the next run re-records it from the snapshot before it,
//! as it does a window the kill interrupted mid-write.
use super::files::{WindowFile, publish};
use anyhow::{Context, Result, anyhow};
use apache_avro::{Codec, Schema, types::Value as AvroValue};
use std::path::PathBuf;
use std::sync::mpsc;
use std::thread;

/// One file of a closed window, owning its rows.
pub(crate) struct ClosedWindowFile {
    pub market_dir: PathBuf,
    pub start_ns: i64,
    pub end_ns: i64,
    pub schema: &'static Schema,
    pub rows: Vec<AvroValue>,
    pub metadata: Vec<(&'static str, String)>,
}

impl ClosedWindowFile {
    fn as_file(&self) -> WindowFile<'_> {
        WindowFile {
            market_dir: self.market_dir.clone(),
            start_ns: self.start_ns,
            end_ns: self.end_ns,
            schema: self.schema,
            rows: &self.rows,
            metadata: &self.metadata,
        }
    }
}

/// What a venue persists for a window, run after the window's files are
/// written. See `OnchainVenue::persisted`.
pub(crate) type Persisted = Box<dyn FnOnce() -> Result<()> + Send>;

struct Job {
    files: Vec<ClosedWindowFile>,
    persisted: Option<Persisted>,
}

pub(crate) struct WindowWriter {
    label: &'static str,
    jobs: Option<mpsc::Sender<Job>>,
    results: mpsc::Receiver<Result<()>>,
    pending: usize,
    /// Set once a write has failed. The thread stops after reporting it, but
    /// closes its queue only when it exits, so until then a send would still
    /// succeed and queue a window nothing will write.
    failed: bool,
    thread: Option<thread::JoinHandle<()>>,
}

impl WindowWriter {
    pub(crate) fn spawn(label: &'static str, codec: Codec, spool: Option<PathBuf>) -> Result<Self> {
        let (jobs, job_receiver) = mpsc::channel::<Job>();
        let (result_sender, results) = mpsc::channel();
        let thread = thread::Builder::new()
            .name(format!("{}-window-writer", label.to_ascii_lowercase()))
            .spawn(move || {
                crate::thread_priority::lower_current_thread_priority(label);
                for job in job_receiver {
                    let result = write(job, codec, spool.as_deref());
                    let failed = result.is_err();
                    if result_sender.send(result).is_err() || failed {
                        // Later windows wait for the recorder to stop: the
                        // persisted state must never get ahead of a window
                        // that is not on disk.
                        break;
                    }
                }
            })
            .with_context(|| format!("failed to spawn the {label} window writer"))?;
        Ok(Self {
            label,
            jobs: Some(jobs),
            results,
            pending: 0,
            failed: false,
            thread: Some(thread),
        })
    }

    /// Queue a closed window, then whatever the venue persists for it.
    pub(crate) fn submit(
        &mut self,
        files: Vec<ClosedWindowFile>,
        persisted: Option<Persisted>,
    ) -> Result<()> {
        self.check()?;
        if self.failed {
            return Err(self.stopped());
        }
        self.jobs
            .as_ref()
            .expect("jobs are open until drop")
            .send(Job { files, persisted })
            .map_err(|_| self.stopped())?;
        self.pending += 1;
        Ok(())
    }

    /// The error of any window written since the last check.
    pub(crate) fn check(&mut self) -> Result<()> {
        loop {
            match self.results.try_recv() {
                Ok(result) => self.take(result)?,
                Err(mpsc::TryRecvError::Empty) => return Ok(()),
                Err(mpsc::TryRecvError::Disconnected) if self.pending == 0 => return Ok(()),
                Err(mpsc::TryRecvError::Disconnected) => return Err(self.stopped()),
            }
        }
    }

    /// Wait until every queued window is written.
    pub(crate) fn wait(&mut self) -> Result<()> {
        while self.pending > 0 {
            let result = self.results.recv().map_err(|_| self.stopped())?;
            self.take(result)?;
        }
        Ok(())
    }

    /// Account for one written window's result.
    fn take(&mut self, result: Result<()>) -> Result<()> {
        self.pending -= 1;
        self.failed |= result.is_err();
        result
    }

    fn stopped(&self) -> anyhow::Error {
        anyhow!("the {} window writer stopped", self.label)
    }
}

impl Drop for WindowWriter {
    /// Finish the queued windows before the recorder goes, so a recorder that
    /// stops for any other reason still leaves every closed window on disk.
    fn drop(&mut self) {
        drop(self.jobs.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn write(job: Job, codec: Codec, spool: Option<&std::path::Path>) -> Result<()> {
    write_window(&job.files, job.persisted, codec, spool)
}

/// Publish a closed window's files, then what the venue persists for it.
pub(crate) fn write_window(
    files: &[ClosedWindowFile],
    persisted: Option<Persisted>,
    codec: Codec,
    spool: Option<&std::path::Path>,
) -> Result<()> {
    for file in files {
        publish(&file.as_file(), codec, spool)?;
    }
    match persisted {
        Some(persisted) => persisted(),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::Path;
    use std::sync::{Arc, Mutex, OnceLock};

    fn schema() -> &'static Schema {
        static SCHEMA: OnceLock<Schema> = OnceLock::new();
        SCHEMA.get_or_init(|| {
            Schema::parse_str(
                r#"{"type":"record","name":"Row","fields":[{"name":"n","type":"long"}]}"#,
            )
            .unwrap()
        })
    }

    fn file(market_dir: PathBuf, start_ns: i64) -> ClosedWindowFile {
        ClosedWindowFile {
            market_dir,
            start_ns,
            end_ns: start_ns + 1,
            schema: schema(),
            rows: vec![AvroValue::Record(vec![(
                "n".into(),
                AvroValue::Long(start_ns),
            )])],
            metadata: vec![("exchange", "FAKE".to_string())],
        }
    }

    fn temp_root(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!(
            "onchain_window_writer_{name}_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&root);
        root
    }

    fn written(dir: &Path) -> bool {
        fs::read_dir(dir).is_ok()
    }

    /// Windows are written in the order they closed, and each window's
    /// persisted state only once its files are on disk.
    #[test]
    fn persists_each_window_after_its_files_in_order() {
        let root = temp_root("order");
        let mut writer = WindowWriter::spawn("FAKE", Codec::Null, None).unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        for window in 0..3 {
            let dir = root.join(format!("market{window}"));
            let check = dir.clone();
            let seen = Arc::clone(&seen);
            writer
                .submit(
                    vec![file(dir, window)],
                    Some(Box::new(move || {
                        assert!(written(&check), "persisted before its window's files");
                        seen.lock().unwrap().push(window);
                        Ok(())
                    })),
                )
                .unwrap();
        }
        writer.wait().unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![0, 1, 2]);
        let _ = fs::remove_dir_all(&root);
    }

    /// A failed write is reported, its window's persisted state is never
    /// written, and no later window is written ahead of it.
    #[test]
    fn a_failed_write_stops_the_writer() {
        let root = temp_root("failure");
        fs::create_dir_all(&root).unwrap();
        // A file where a directory has to go makes the write fail.
        let blocked = root.join("blocked");
        fs::write(&blocked, b"").unwrap();
        let persisted = Arc::new(Mutex::new(false));
        let mut writer = WindowWriter::spawn("FAKE", Codec::Null, None).unwrap();
        let flag = Arc::clone(&persisted);
        writer
            .submit(
                vec![file(blocked.join("market"), 0)],
                Some(Box::new(move || {
                    *flag.lock().unwrap() = true;
                    Ok(())
                })),
            )
            .unwrap();
        assert!(writer.wait().is_err());
        assert!(!*persisted.lock().unwrap());
        assert!(
            writer
                .submit(vec![file(root.join("later"), 1)], None)
                .is_err()
        );
        assert!(!written(&root.join("later")));
        let _ = fs::remove_dir_all(&root);
    }

    /// Dropping the writer, as a recorder that stops does, finishes what it
    /// queued.
    #[test]
    fn drop_finishes_the_queued_windows() {
        let root = temp_root("drop");
        let mut writer = WindowWriter::spawn("FAKE", Codec::Null, None).unwrap();
        for window in 0..3 {
            writer
                .submit(
                    vec![file(root.join(format!("market{window}")), window)],
                    None,
                )
                .unwrap();
        }
        drop(writer);
        for window in 0..3 {
            assert!(written(&root.join(format!("market{window}"))));
        }
        let _ = fs::remove_dir_all(&root);
    }
}
