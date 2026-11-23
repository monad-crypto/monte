use anyhow::{Context, Result, anyhow};
use apache_avro::types::Value;
use std::{sync::mpsc, thread};

const BACKGROUND_WRITER_QUEUE_CAPACITY: usize = 65_536;

type WriterReply<T> = std::result::Result<T, String>;

pub(crate) trait BackgroundAvroWriterBackend: Send + 'static {
    fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()>;
    fn close(&mut self) -> Result<()>;
    fn close_expired(&mut self, now_ns: i64) -> Result<()>;
}

/// A handle to a writer thread. The backend type only matters at spawn, so
/// the handle itself is not generic over it.
pub(crate) struct BackgroundAvroWriter {
    sender: mpsc::SyncSender<WriterCommand>,
    handle: Option<thread::JoinHandle<()>>,
    label: &'static str,
}

enum WriterCommand {
    Append {
        timestamp_ns: i64,
        value: Value,
    },
    Close {
        reply: mpsc::Sender<WriterReply<()>>,
    },
    CloseExpired {
        now_ns: i64,
        reply: mpsc::Sender<WriterReply<()>>,
    },
    Shutdown {
        reply: mpsc::Sender<WriterReply<()>>,
    },
}

impl BackgroundAvroWriter {
    pub(crate) fn spawn<W: BackgroundAvroWriterBackend>(
        label: &'static str,
        thread_name: impl Into<String>,
        writer: W,
    ) -> Result<Self> {
        let (sender, receiver) = mpsc::sync_channel(BACKGROUND_WRITER_QUEUE_CAPACITY);
        let handle = thread::Builder::new()
            .name(thread_name.into())
            .spawn(move || {
                // Compression waits; the thread feeding it publishes.
                crate::thread_priority::lower_current_thread_priority(label);
                background_writer_loop(writer, receiver)
            })
            .with_context(|| format!("failed to spawn {label}"))?;
        Ok(Self {
            sender,
            handle: Some(handle),
            label,
        })
    }

    pub(crate) fn append(&mut self, timestamp_ns: i64, value: Value) -> Result<()> {
        self.sender
            .send(WriterCommand::Append {
                timestamp_ns,
                value,
            })
            .with_context(|| format!("failed to queue append for {}", self.label))
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        self.request(|reply| WriterCommand::Close { reply })
    }

    pub(crate) fn close_expired(&mut self, now_ns: i64) -> Result<()> {
        self.request(|reply| WriterCommand::CloseExpired { now_ns, reply })
    }

    fn request<T>(
        &self,
        build_command: impl FnOnce(mpsc::Sender<WriterReply<T>>) -> WriterCommand,
    ) -> Result<T> {
        let (reply, response) = mpsc::channel();
        self.sender
            .send(build_command(reply))
            .with_context(|| format!("failed to send command to {}", self.label))?;
        response
            .recv()
            .with_context(|| format!("{} dropped command response", self.label))?
            .map_err(|error| anyhow!(error))
    }
}

impl Drop for BackgroundAvroWriter {
    fn drop(&mut self) {
        let (reply, response) = mpsc::channel();
        if self.sender.send(WriterCommand::Shutdown { reply }).is_ok() {
            let _ = response.recv();
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn background_writer_loop<W: BackgroundAvroWriterBackend>(
    mut writer: W,
    receiver: mpsc::Receiver<WriterCommand>,
) {
    let mut error: Option<String> = None;
    for command in receiver {
        match command {
            WriterCommand::Append {
                timestamp_ns,
                value,
            } => {
                if error.is_none()
                    && let Err(err) = writer.append(timestamp_ns, value)
                {
                    error = Some(format!("{err:#}"));
                }
            }
            WriterCommand::Close { reply } => {
                let _ = reply.send(run_writer_command(&mut writer, &mut error, |writer| {
                    writer.close()
                }));
            }
            WriterCommand::CloseExpired { now_ns, reply } => {
                let _ = reply.send(run_writer_command(&mut writer, &mut error, |writer| {
                    writer.close_expired(now_ns)
                }));
            }
            WriterCommand::Shutdown { reply } => {
                let result = run_writer_command(&mut writer, &mut error, |writer| writer.close());
                let _ = reply.send(result);
                break;
            }
        }
    }
    if error.is_none() {
        let _ = writer.close();
    }
}

fn run_writer_command<W: BackgroundAvroWriterBackend, T>(
    writer: &mut W,
    error: &mut Option<String>,
    command: impl FnOnce(&mut W) -> Result<T>,
) -> WriterReply<T> {
    if let Some(error) = error.clone() {
        return Err(error);
    }
    match command(writer) {
        Ok(value) => Ok(value),
        Err(err) => {
            let message = format!("{err:#}");
            *error = Some(message.clone());
            Err(message)
        }
    }
}
