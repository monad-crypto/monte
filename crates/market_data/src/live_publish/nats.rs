//! The NATS transport behind [`BestEffortNatsPublisher`]: each envelope is
//! written to the socket from the publishing thread, without blocking.
use super::{EnvelopeBody, now_unix_nanos};
use std::{
    io::{BufRead, BufReader, ErrorKind, Write},
    net::{TcpStream, ToSocketAddrs},
    os::fd::AsRawFd,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

/// How often the publisher answers the server's pings, busy or idle. The
/// server pings at most every two minutes and gives up after two unanswered.
const ANSWER_SERVER_INTERVAL: Duration = Duration::from_secs(1);
/// How often the connection thread retries a backlog the socket would not
/// take.
const BACKLOG_RETRY_INTERVAL: Duration = Duration::from_millis(1);
/// How long connecting, and the server's first line, may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a dropped publisher spends sending what is left of its backlog.
const DROP_FLUSH_TIMEOUT: Duration = Duration::from_millis(100);

/// A NATS connection that publishers write to from their own threads.
///
/// What the socket will not take at once waits in a backlog bounded in
/// bytes; an envelope that would overflow it, or that comes while NATS is
/// disconnected, is dropped. A connection thread connects and reconnects,
/// answers the server's pings, and retries the backlog while nothing is
/// being published.
pub(super) struct NatsPublisher {
    connection: Mutex<Connection>,
    /// Whether `connection` holds a backlog, readable without the lock so
    /// the connection thread checks it cheaply. Changed only under the lock.
    backlogged: AtomicBool,
    pub(super) dropped_messages: AtomicU64,
    connection_thread: OnceLock<thread::Thread>,
}

impl NatsPublisher {
    /// Connect to the NATS server at `addr` before returning, so nothing
    /// published at startup is lost to the connect; if that fails, keep
    /// retrying in the background. None if the thread cannot start.
    pub(super) fn connect(addr: String, name: &str, backlog_limit: usize) -> Option<Arc<Self>> {
        let client_name = format!("algo-mm-{name}");
        let mut connection = Connection::new(backlog_limit);
        let reader = match connect_nats(&addr, &client_name) {
            Ok((reader, socket)) => {
                connection.socket = Some(socket);
                Some(reader)
            }
            Err(error) => {
                eprintln!("live market-data NATS connect failed: {error}");
                None
            }
        };
        let publisher = Arc::new(Self {
            connection: Mutex::new(connection),
            backlogged: AtomicBool::new(false),
            dropped_messages: AtomicU64::new(0),
            connection_thread: OnceLock::new(),
        });
        let weak = Arc::downgrade(&publisher);
        match thread::Builder::new()
            .name(format!("live-nats-{name}"))
            .spawn(move || connection_loop(weak, addr, client_name, reader))
        {
            Ok(handle) => {
                let _ = publisher.connection_thread.set(handle.thread().clone());
                Some(publisher)
            }
            Err(error) => {
                eprintln!("live market-data NATS disabled: failed to spawn its thread: {error}");
                None
            }
        }
    }

    /// Write the envelope's frame, stamped now, or count it dropped.
    pub(super) fn publish(&self, subject: &str, body: &EnvelopeBody) {
        let mut connection = self.lock();
        let sent = match connection.publish(subject, body) {
            Ok(sent) => sent,
            Err(error) => {
                eprintln!("live market-data NATS publish failed: {error}");
                connection.disconnect();
                self.wake_connection_thread();
                false
            }
        };
        let backlogged = !connection.backlog.is_empty();
        if backlogged != self.backlogged.load(Ordering::Relaxed) {
            self.backlogged.store(backlogged, Ordering::Relaxed);
            if backlogged {
                self.wake_connection_thread();
            }
        }
        drop(connection);
        if !sent {
            let dropped = self.dropped_messages.fetch_add(1, Ordering::Relaxed) + 1;
            if dropped == 1 || dropped.is_power_of_two() {
                eprintln!("dropped {dropped} live market-data NATS messages");
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn wake_connection_thread(&self) {
        if let Some(thread) = self.connection_thread.get() {
            thread.unpark();
        }
    }
}

impl Drop for NatsPublisher {
    /// Give a backlog a moment to go out, as a recorder shuts down.
    fn drop(&mut self) {
        let connection = self
            .connection
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let deadline = Instant::now() + DROP_FLUSH_TIMEOUT;
        while !connection.backlog.is_empty()
            && connection.socket.is_some()
            && Instant::now() < deadline
        {
            if connection.flush().is_err() {
                break;
            }
            thread::sleep(BACKLOG_RETRY_INTERVAL);
        }
    }
}

/// The NATS connection as publishers see it: the socket, written without
/// blocking, and whatever it has not taken yet.
struct Connection {
    socket: Option<TcpStream>,
    /// Bytes the socket has not taken, oldest first. Only its first frame
    /// can be partly written, so dropping a later envelope never splits one.
    backlog: Vec<u8>,
    backlog_limit: usize,
    /// Scratch for building a frame, kept to reuse its allocation.
    frame: Vec<u8>,
}

impl Connection {
    fn new(backlog_limit: usize) -> Self {
        Self {
            socket: None,
            backlog: Vec::new(),
            backlog_limit,
            frame: Vec::new(),
        }
    }

    /// Write the envelope's frame, stamped now. False if it was dropped:
    /// there is no connection, or it would overflow the backlog.
    fn publish(&mut self, subject: &str, body: &EnvelopeBody) -> std::io::Result<bool> {
        if self.socket.is_none() {
            return Ok(false);
        }
        let mut frame = std::mem::take(&mut self.frame);
        frame.clear();
        body.write_frame(subject, now_unix_nanos(), &mut frame);
        let sent = self.write(&frame, self.backlog_limit);
        self.frame = frame;
        sent
    }

    /// Send `bytes` after the backlog, keeping what the socket does not take.
    /// Bytes that would grow the backlog past `limit` are dropped whole,
    /// unless the socket took part of them.
    fn write(&mut self, bytes: &[u8], limit: usize) -> std::io::Result<bool> {
        self.flush()?;
        let Some(socket) = &self.socket else {
            return Ok(false);
        };
        if self.backlog.is_empty() {
            let sent = send_nonblocking(socket, bytes)?;
            self.backlog.extend_from_slice(&bytes[sent..]);
        } else if self.backlog.len() + bytes.len() <= limit {
            self.backlog.extend_from_slice(bytes);
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    /// Send as much of the backlog as the socket takes without blocking.
    fn flush(&mut self) -> std::io::Result<()> {
        if let Some(socket) = &self.socket
            && !self.backlog.is_empty()
        {
            let sent = send_nonblocking(socket, &self.backlog)?;
            self.backlog.drain(..sent);
        }
        Ok(())
    }

    fn disconnect(&mut self) {
        self.socket = None;
        self.backlog.clear();
    }
}

/// Report a closed connection as an error rather than a `SIGPIPE`.
#[cfg(target_os = "linux")]
const SEND_NO_SIGNAL: libc::c_int = libc::MSG_NOSIGNAL;
#[cfg(not(target_os = "linux"))]
const SEND_NO_SIGNAL: libc::c_int = 0;

/// Send what the socket takes of `bytes` without blocking, leaving the
/// socket itself blocking for the connection thread's reads.
fn send_nonblocking(socket: &TcpStream, bytes: &[u8]) -> std::io::Result<usize> {
    let mut sent = 0;
    while sent < bytes.len() {
        let rest = &bytes[sent..];
        // SAFETY: the fd is the open socket `socket` owns, and the buffer is
        // `rest.len()` readable bytes that outlive the call.
        let written = unsafe {
            libc::send(
                socket.as_raw_fd(),
                rest.as_ptr().cast(),
                rest.len(),
                libc::MSG_DONTWAIT | SEND_NO_SIGNAL,
            )
        };
        if written >= 0 {
            sent += written as usize;
            continue;
        }
        let error = std::io::Error::last_os_error();
        match error.kind() {
            ErrorKind::WouldBlock => break,
            ErrorKind::Interrupted => {}
            _ => return Err(error),
        }
    }
    Ok(sent)
}

/// Keep the publisher connected: reconnect after a failure, answer the
/// server's pings, and retry a backlog while nothing is being published.
/// Ends once every publisher handle is gone.
fn connection_loop(
    publisher: Weak<NatsPublisher>,
    addr: String,
    client_name: String,
    mut reader: Option<BufReader<TcpStream>>,
) {
    let mut reconnect_delay = Duration::from_millis(250);
    loop {
        let Some(mut connected) = reader.take() else {
            match connect_nats(&addr, &client_name) {
                Ok((connected, socket)) => {
                    let Some(inner) = publisher.upgrade() else {
                        return;
                    };
                    let mut connection = inner.lock();
                    connection.backlog.clear();
                    connection.socket = Some(socket);
                    reconnect_delay = Duration::from_millis(250);
                    reader = Some(connected);
                }
                Err(error) => {
                    eprintln!("live market-data NATS connect failed: {error}");
                    thread::sleep(reconnect_delay);
                    reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(10));
                    if publisher.strong_count() == 0 {
                        return;
                    }
                }
            }
            continue;
        };
        let mut answered_at = Instant::now();
        loop {
            let backlogged = match publisher.upgrade() {
                Some(inner) => inner.backlogged.load(Ordering::Relaxed),
                None => return,
            };
            // A publisher that leaves a backlog wakes this thread early.
            thread::park_timeout(if backlogged {
                BACKLOG_RETRY_INTERVAL
            } else {
                ANSWER_SERVER_INTERVAL
            });
            let Some(inner) = publisher.upgrade() else {
                return;
            };
            // Read the server's lines without the lock: a publisher must
            // never wait on this thread's reads.
            let mut replies = Vec::new();
            let mut result = Ok(());
            if answered_at.elapsed() >= ANSWER_SERVER_INTERVAL {
                answered_at = Instant::now();
                result = crate::live_consume::answer_server(&mut connected, &mut replies);
            }
            let mut connection = inner.lock();
            if connection.socket.is_none() {
                // A publisher's write failed.
                break;
            }
            if result.is_ok() && inner.backlogged.load(Ordering::Relaxed) {
                result = connection.flush();
            }
            if result.is_ok() && !replies.is_empty() {
                result = connection.write(&replies, usize::MAX).map(|_| ());
            }
            match result {
                Ok(()) => inner
                    .backlogged
                    .store(!connection.backlog.is_empty(), Ordering::Relaxed),
                Err(error) => {
                    eprintln!("live market-data NATS connection failed: {error}");
                    connection.disconnect();
                    inner.backlogged.store(false, Ordering::Relaxed);
                    break;
                }
            }
        }
    }
}

/// Connect and introduce ourselves: the reader for the server's lines, and
/// the socket publishers write to.
fn connect_nats(
    addr: &str,
    client_name: &str,
) -> std::io::Result<(BufReader<TcpStream>, TcpStream)> {
    let mut last_error = None;
    let mut stream = None;
    for candidate in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&candidate, CONNECT_TIMEOUT) {
            Ok(connected) => {
                stream = Some(connected);
                break;
            }
            Err(error) => last_error = Some(error),
        }
    }
    let stream = stream.ok_or_else(|| {
        last_error.unwrap_or_else(|| std::io::Error::other(format!("{addr} resolves to nothing")))
    })?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(CONNECT_TIMEOUT))?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::new(stream);
    let mut info = String::new();
    reader.read_line(&mut info)?;
    reader.get_ref().set_read_timeout(None)?;
    write!(
        writer,
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"name\":\"{client_name}\"}}\r\nPING\r\n"
    )?;
    writer.flush()?;
    Ok((reader, writer))
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    /// Read lines from the publisher until one satisfies `done`, failing the
    /// test if none does within a few seconds.
    fn read_until(reader: &mut BufReader<TcpStream>, done: impl Fn(&str) -> bool) -> String {
        let mut line = String::new();
        loop {
            line.clear();
            let read = reader
                .read_line(&mut line)
                .expect("publisher answers in time");
            assert!(read > 0, "publisher closed the connection");
            if done(line.trim_end()) {
                return line.trim_end().to_string();
            }
        }
    }

    /// Accept the publisher's connection and complete its handshake.
    fn accept(listener: &TcpListener) -> (BufReader<TcpStream>, TcpStream) {
        let (stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut writer = stream.try_clone().unwrap();
        let mut reader = BufReader::new(stream);
        writer.write_all(b"INFO {}\r\n").unwrap();
        read_until(&mut reader, |line| line.starts_with("CONNECT "));
        read_until(&mut reader, |line| line == "PING");
        writer.write_all(b"PONG\r\n").unwrap();
        (reader, writer)
    }

    /// A publisher connected to a fake server, with the server's ends.
    fn connected(
        backlog_limit: usize,
    ) -> (
        BestEffortNatsPublisher,
        TcpListener,
        BufReader<TcpStream>,
        TcpStream,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // Connecting waits for the server's INFO, so it runs alongside.
        let publisher =
            thread::spawn(move || BestEffortNatsPublisher::connect(addr, "test", backlog_limit));
        let (reader, writer) = accept(&listener);
        (publisher.join().unwrap(), listener, reader, writer)
    }

    fn publish(publisher: &BestEffortNatsPublisher, sequence: i64, padding: usize) {
        publisher.publish_envelope(
            LiveEnvelopeMeta::new("okx", "BTCUSDT", sequence, "session-1", 1, 2),
            vec![LiveMarketDataUpdate::Status {
                message: "x".repeat(padding),
            }],
        );
    }

    /// Read one `PUB` frame's envelope, skipping the server's other lines.
    fn read_envelope(reader: &mut BufReader<TcpStream>) -> JsonValue {
        let header = read_until(reader, |line| line.starts_with("PUB "));
        let length: usize = header.rsplit(' ').next().unwrap().parse().unwrap();
        let mut payload = vec![0; length + 2];
        reader.read_exact(&mut payload).unwrap();
        assert_eq!(&payload[length..], b"\r\n");
        serde_json::from_slice(&payload[..length]).unwrap()
    }

    /// Envelopes go out from the publishing thread, stamped as they are
    /// written, so `published_ts_ns` follows `received_ts_ns`.
    #[test]
    fn envelopes_reach_the_server_stamped() {
        let (publisher, _listener, mut reader, _writer) = connected(1 << 20);
        let before = now_unix_nanos();
        publish(&publisher, 5, 0);
        let envelope = read_envelope(&mut reader);
        assert_eq!(envelope["publisher_sequence"], json!(5));
        let stamp = envelope["published_ts_ns"].as_u64().unwrap();
        assert!(stamp >= before && stamp <= now_unix_nanos());
    }

    /// The NATS server pings every client and closes one that leaves two
    /// pings unanswered. The publisher only ever writes, so it must answer
    /// them itself, idle or busy: one that did not was closed about every two
    /// hours in production, losing the envelopes written as it closed.
    #[test]
    fn the_publisher_answers_server_pings_idle_and_busy() {
        let (publisher, _listener, mut reader, mut writer) = connected(1 << 20);

        // Idle: nothing to publish.
        writer.write_all(b"PING\r\n").unwrap();
        read_until(&mut reader, |line| line == "PONG");

        // Busy: a ping arriving while envelopes stream out is answered too.
        publish(&publisher, 0, 0);
        writer.write_all(b"PING\r\n").unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut n = 1;
        let mut answered = false;
        while !answered && Instant::now() < deadline {
            publish(&publisher, n, 0);
            n += 1;
            thread::sleep(Duration::from_millis(20));
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            if line.trim_end() == "PONG" {
                answered = true;
            } else if line.starts_with("PUB ") {
                let length: usize = line.trim_end().rsplit(' ').next().unwrap().parse().unwrap();
                let mut payload = vec![0; length + 2];
                reader.read_exact(&mut payload).unwrap();
            }
        }
        assert!(answered, "a ping while publishing went unanswered");
    }

    /// A server that stops reading never blocks the publisher: what the
    /// socket will not take waits in the backlog, envelopes past its limit
    /// are dropped whole, and every frame that does arrive is intact, in
    /// order, and the backlog drains once the server reads again.
    #[test]
    fn a_stalled_server_costs_dropped_envelopes_not_a_blocked_publisher() {
        let (publisher, _listener, mut reader, _writer) = connected(256 << 10);
        let started = Instant::now();
        let mut slowest = Duration::ZERO;
        let count = 1_000;
        for sequence in 0..count {
            let at = Instant::now();
            publish(&publisher, sequence, 32 << 10);
            slowest = slowest.max(at.elapsed());
        }
        assert!(
            slowest < Duration::from_millis(50),
            "a publish blocked for {slowest:?}"
        );
        let inner = publisher.inner.as_ref().unwrap();
        let dropped = inner.dropped_messages.load(Ordering::Relaxed);
        assert!(dropped > 0, "32 MB went out without a backlog");
        eprintln!(
            "published {count} in {:?}, dropped {dropped}",
            started.elapsed()
        );

        // The server reads again: the connection thread sends the backlog.
        let mut sequences = Vec::new();
        while sequences.len() < (count as u64 - dropped) as usize {
            let envelope = read_envelope(&mut reader);
            sequences.push(envelope["publisher_sequence"].as_i64().unwrap());
        }
        assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]));
        // With the backlog drained, the next envelope goes straight out.
        publish(&publisher, count, 0);
        assert_eq!(
            read_envelope(&mut reader)["publisher_sequence"],
            json!(count)
        );
    }

    /// When the server goes away the publisher drops envelopes rather than
    /// queueing them, reconnects, and publishes again.
    #[test]
    fn the_publisher_reconnects_after_the_server_closes() {
        let (publisher, listener, reader, writer) = connected(1 << 20);
        drop((reader, writer));
        let accepted = thread::spawn(move || accept(&listener));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut sequence = 0;
        while !accepted.is_finished() {
            assert!(Instant::now() < deadline, "the publisher never reconnected");
            publish(&publisher, sequence, 0);
            sequence += 1;
            thread::sleep(Duration::from_millis(10));
        }
        let (mut reader, _writer) = accepted.join().unwrap();
        // Envelopes published from here reach the new connection.
        let deadline = Instant::now() + Duration::from_secs(5);
        let next = sequence;
        loop {
            assert!(
                Instant::now() < deadline,
                "nothing reached the new connection"
            );
            publish(&publisher, sequence, 0);
            sequence += 1;
            thread::sleep(Duration::from_millis(10));
            reader
                .get_ref()
                .set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut line = String::new();
            if reader.read_line(&mut line).is_ok() && line.starts_with("PUB ") {
                let length: usize = line.trim_end().rsplit(' ').next().unwrap().parse().unwrap();
                let mut payload = vec![0; length + 2];
                reader.read_exact(&mut payload).unwrap();
                let envelope: JsonValue = serde_json::from_slice(&payload[..length]).unwrap();
                assert!(envelope["publisher_sequence"].as_i64().unwrap() >= next);
                break;
            }
        }
    }
}
