//! Threads for blocking sends, kept for reuse so a send starts on a thread that
//! is already running rather than one spawned for it.
//!
//! Each send still gets a thread to itself, so sends never queue behind each
//! other: a send goes to an idle thread if there is one and otherwise to a new
//! one. Spawning costs far more than waking a waiting thread, and the cost
//! lands between the strategy enqueueing an order and its send starting. A
//! thread idle for `idle_timeout` exits, so the count follows recent
//! concurrency; dropping the pool ends its idle threads.

use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::thread;
use std::time::Duration;

type Job = Box<dyn FnOnce() + Send>;
type IdleThreads = Mutex<Vec<IdleThread>>;

/// A thread waiting for work, listed in the pool.
struct IdleThread {
    id: u64,
    work: Sender<Work>,
}

/// A job, with the thread's own listing to return once it is done.
struct Work {
    job: Job,
    listing: IdleThread,
}

pub(crate) struct SendThreads {
    name: String,
    stack_size: usize,
    idle_timeout: Duration,
    /// Most recently idle last, so the warmest thread is reused first.
    idle: Arc<IdleThreads>,
    next_id: AtomicU64,
}

impl SendThreads {
    pub(crate) fn new(name: String, stack_size: usize, idle_timeout: Duration) -> Self {
        Self {
            name,
            stack_size,
            idle_timeout,
            idle: Arc::default(),
            next_id: AtomicU64::new(0),
        }
    }

    /// Run `job` on an idle thread, or on a new one if none is idle. Never
    /// waits for a running job. An error means `job` was dropped unrun.
    pub(crate) fn run(&self, job: impl FnOnce() + Send + 'static) -> io::Result<()> {
        let mut job: Job = Box::new(job);
        loop {
            let Some(listing) = lock(&self.idle).pop() else {
                return self.spawn(job);
            };
            let work = listing.work.clone();
            match work.send(Work { job, listing }) {
                Ok(()) => return Ok(()),
                // Only a thread that left the list can be gone; defensive.
                Err(mpsc::SendError(returned)) => job = returned.job,
            }
        }
    }

    /// How many threads are waiting for work.
    #[cfg(test)]
    pub(crate) fn idle_count(&self) -> usize {
        lock(&self.idle).len()
    }

    fn spawn(&self, job: Job) -> io::Result<()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (work, inbox) = mpsc::channel();
        let listing = IdleThread { id, work };
        let idle = Arc::downgrade(&self.idle);
        let idle_timeout = self.idle_timeout;
        thread::Builder::new()
            .name(self.name.clone())
            .stack_size(self.stack_size)
            .spawn(move || serve(job, listing, &inbox, &idle, idle_timeout))
            .map(|_| ())
    }
}

/// Run `job`, then wait listed as idle for the next, until idle too long or
/// the pool is gone. Holds only a weak handle on the list, and its own listing
/// only while working, so dropping the pool disconnects every idle thread.
fn serve(
    mut job: Job,
    mut listing: IdleThread,
    inbox: &Receiver<Work>,
    idle: &Weak<IdleThreads>,
    idle_timeout: Duration,
) {
    loop {
        job();
        let Some(pool) = idle.upgrade() else {
            return;
        };
        let id = listing.id;
        lock(&pool).push(listing);
        drop(pool);
        let work = loop {
            match inbox.recv_timeout(idle_timeout) {
                Ok(work) => break work,
                Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {
                    let Some(pool) = idle.upgrade() else {
                        return;
                    };
                    let mut threads = lock(&pool);
                    if let Some(index) = threads.iter().position(|thread| thread.id == id) {
                        threads.remove(index);
                        return;
                    }
                    // A sender took this thread off the list; its work is
                    // already on the way.
                }
            }
        };
        job = work.job;
        listing = work.listing;
    }
}

fn lock(idle: &IdleThreads) -> MutexGuard<'_, Vec<IdleThread>> {
    idle.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::time::Instant;

    fn pool(idle_timeout: Duration) -> SendThreads {
        SendThreads::new("test-send".to_owned(), 256 * 1024, idle_timeout)
    }

    fn thread_id_of(pool: &SendThreads) -> thread::ThreadId {
        let (tx, rx) = mpsc::channel();
        pool.run(move || tx.send(thread::current().id()).unwrap())
            .unwrap();
        rx.recv_timeout(Duration::from_secs(5)).unwrap()
    }

    fn await_idle(pool: &SendThreads, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while pool.idle_count() != count {
            assert!(Instant::now() < deadline, "never {count} idle threads");
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_finished_thread_runs_the_next_job() {
        let pool = pool(Duration::from_secs(60));
        let first = thread_id_of(&pool);
        await_idle(&pool, 1);

        assert_eq!(thread_id_of(&pool), first);
    }

    /// The point of a thread per send: a send that blocks must not hold up the
    /// next one.
    #[test]
    fn a_job_never_waits_for_a_running_one() {
        let pool = pool(Duration::from_secs(60));
        let started = Arc::new(Barrier::new(3));
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Arc::new(Mutex::new(release_rx));
        for _ in 0..2 {
            let (started, release_rx) = (started.clone(), release_rx.clone());
            pool.run(move || {
                started.wait();
                let _ = release_rx.lock().unwrap().recv();
            })
            .unwrap();
        }
        // Both are running at once, or this would never return.
        started.wait();
        drop(release_tx);
        await_idle(&pool, 2);
    }

    #[test]
    fn an_idle_thread_exits_after_the_timeout() {
        let pool = pool(Duration::from_millis(300));
        let first = thread_id_of(&pool);
        await_idle(&pool, 1);

        await_idle(&pool, 0);
        assert_ne!(thread_id_of(&pool), first, "a new job gets a new thread");
    }

    #[test]
    fn dropping_the_pool_ends_its_idle_threads() {
        let pool = pool(Duration::from_secs(60));
        let (tx, rx) = mpsc::channel();
        pool.run(move || {
            // Dropped when the thread exits.
            thread_local! { static GUARD: std::cell::RefCell<Option<mpsc::Sender<()>>> = const { std::cell::RefCell::new(None) }; }
            GUARD.with(|guard| *guard.borrow_mut() = Some(tx));
        })
        .unwrap();
        await_idle(&pool, 1);

        drop(pool);
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(5)),
            Err(RecvTimeoutError::Disconnected)
        );
    }
}
