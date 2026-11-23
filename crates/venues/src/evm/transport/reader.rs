//! Polling's reads on a thread of their own, so a live venue's worker never
//! waits on the node while a request is queued behind it.
//!
//! A poll makes several reads in a row (the head, block headers, logs,
//! receipts), and each is a round trip to the node. Made on the worker, they
//! hold every order request that arrives meanwhile. With a reader, a poll runs
//! until its first read whose answer has not arrived, asks the reader for it,
//! and returns having changed nothing the next run would not. The reader wakes
//! the owner with each answer, and the poll runs again from the top with every
//! answer it has so far, until it gets through. Requests are handled between
//! runs.
//!
//! A request handled between runs is the same as one handled just before the
//! poll began, with the poll's answers coming from a node a little behind:
//! a send records the newest head it has seen, and every run stops loading
//! blocks before one a send still in flight could land in.

use super::Result;
use crate::evm::rpc::JsonRpc;
use crate::evm::transport::SendWaker;
use algo_mm_execution::ExecutionError;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::mpsc;
use std::thread;

struct Request {
    generation: u64,
    key: String,
    method: String,
    params: Value,
}

struct Answer {
    generation: u64,
    key: String,
    result: Result<Value>,
}

/// The worker's end of the reader thread, and the answers one poll has so far.
pub(super) struct Reader {
    requests: mpsc::Sender<Request>,
    answers: mpsc::Receiver<Answer>,
    /// Counts finished polls, so an answer a poll asked for but finished
    /// without is never taken for the next poll's.
    generation: u64,
    received: HashMap<String, Result<Value>>,
    asked: HashSet<String>,
    /// A read this run asked for has not been answered.
    waiting: bool,
}

impl Reader {
    /// Start the reader thread; it calls `waker` after each answer.
    pub(super) fn spawn(
        venue: &'static str,
        rpc: JsonRpc,
        waker: Option<SendWaker>,
    ) -> Result<Self> {
        let (requests, request_rx) = mpsc::channel::<Request>();
        let (answer_tx, answers) = mpsc::channel();
        thread::Builder::new()
            .name(format!("{}-reads", venue.to_ascii_lowercase()))
            .spawn(move || {
                // Ends when the transport, and with it the request sender, is
                // dropped.
                while let Ok(request) = request_rx.recv() {
                    let result = rpc
                        .nullable::<Value>(&request.method, request.params)
                        .map(|value| value.unwrap_or(Value::Null))
                        .map_err(ExecutionError::from);
                    let answer = Answer {
                        generation: request.generation,
                        key: request.key,
                        result,
                    };
                    if answer_tx.send(answer).is_err() {
                        return;
                    }
                    if let Some(waker) = &waker {
                        waker();
                    }
                }
            })
            .map_err(|e| ExecutionError::new(format!("failed to spawn {venue} reader: {e}")))?;
        Ok(Self {
            requests,
            answers,
            generation: 0,
            received: HashMap::new(),
            asked: HashSet::new(),
            waiting: false,
        })
    }

    /// The answer to `method` with `params`, if it has arrived. Otherwise ask
    /// for it, once per poll, and note that this run is waiting.
    pub(super) fn read(&mut self, method: &str, params: Value) -> Option<Result<Value>> {
        while let Ok(answer) = self.answers.try_recv() {
            if answer.generation == self.generation {
                self.received.insert(answer.key, answer.result);
            }
        }
        let key = format!("{method} {params}");
        if let Some(result) = self.received.get(&key) {
            return Some(result.clone());
        }
        self.waiting = true;
        if self.asked.insert(key.clone()) {
            let request = Request {
                generation: self.generation,
                key,
                method: method.to_owned(),
                params,
            };
            if self.requests.send(request).is_err() {
                // The thread is gone; answer so the poll fails rather than
                // waits forever.
                self.waiting = false;
                return Some(Err(ExecutionError::new("RPC reader thread stopped")));
            }
        }
        None
    }

    /// Whether this run stopped to wait for an answer; clears the flag.
    pub(super) fn take_waiting(&mut self) -> bool {
        std::mem::take(&mut self.waiting)
    }

    /// Polls that got through or failed so far.
    #[cfg(test)]
    pub(super) fn polls_finished(&self) -> u64 {
        self.generation
    }

    /// The poll got through, or failed: the next one reads afresh.
    pub(super) fn finish(&mut self) {
        self.generation += 1;
        self.received.clear();
        self.asked.clear();
        self.waiting = false;
    }
}
