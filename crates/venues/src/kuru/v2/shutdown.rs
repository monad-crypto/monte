//! The KURU2 Relay shutdown sweep: after the strategy's shutdown cancels,
//! cancel whatever the account still rests in the market.
//!
//! The strategy's cancels name only the orders it knows of. One whose Relay
//! reply was lost (a timeout or a dropped connection after the request went
//! out) can rest on the book with nothing tracking it: the send is fatal, but
//! Relay may already have broadcast it. Resending is no fix, since Relay does
//! not deduplicate intents and a second copy could land first and make ours
//! read as failed. So instead the sweep reads the chain:
//!
//! 1. Close the [`SigningGate`] the send workers sign through. No intent of
//!    this run is signed after that, and the latest deadline signed is known.
//! 2. Wait out that deadline. Past it, no intent of this run can still land.
//! 3. Cancel every occupied slot and read the slots again, as startup does.

use super::relay_send::Kuru2Relay;
use super::startup::cancel_kuru2_resting_slots;
use super::*;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// The [`RelayError`](super::relay::RelayError) code of an intent the gate
/// refused to sign.
pub(super) const SIGNING_CLOSED: &str = "SIGNING_CLOSED";

/// Waited past the latest deadline: the wallet checks it against the block's
/// timestamp, in whole seconds, which can trail this host's clock.
pub(super) const BLOCK_TIME_MARGIN: Duration = Duration::from_secs(2);

#[derive(Debug, Default)]
struct GateState {
    closed: bool,
    latest_nonce: u64,
    latest_deadline: u64,
}

/// Shared by every send worker of a run. Each intent is admitted before it is
/// signed, so once the gate closes, the nonce and deadline it recorded bound
/// every intent the run signed.
#[derive(Clone, Debug, Default)]
pub(crate) struct SigningGate(Arc<Mutex<GateState>>);

impl SigningGate {
    /// Whether an intent with `nonce` and `deadline` (unix seconds) may be
    /// signed, recording both if so.
    pub(super) fn admit(&self, nonce: u64, deadline: u64) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if state.closed {
            return false;
        }
        state.latest_nonce = state.latest_nonce.max(nonce);
        state.latest_deadline = state.latest_deadline.max(deadline);
        true
    }

    /// Refuse every later intent. Returns the latest nonce and deadline signed.
    fn close(&self) -> (u64, u64) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        state.closed = true;
        (state.latest_nonce, state.latest_deadline)
    }
}

/// What the sweep needs once the send workers hold the trading keys: the
/// startup client for reads and receipts, and a copy of the first key's
/// Relay session.
pub(in crate::kuru) struct Kuru2Sweep {
    client: KuruRpcTransactionClient,
    relay: Kuru2Relay,
    gate: SigningGate,
}

impl Kuru2Sweep {
    /// Put every key in `relays` behind one gate, and keep what the sweep
    /// needs. `client` is the startup client whose relays these were.
    pub(in crate::kuru) fn new(
        client: KuruRpcTransactionClient,
        relays: &mut [Kuru2Relay],
    ) -> Option<Self> {
        let gate = SigningGate::default();
        for relay in relays.iter_mut() {
            relay.use_gate(gate.clone());
        }
        Some(Self {
            client,
            relay: relays.first()?.clone(),
            gate,
        })
    }

    /// Stop signing, wait until nothing this run signed can land, then cancel
    /// every order the account rests in the market. Returns how many cancels
    /// were sent.
    pub(in crate::kuru) fn run(
        mut self,
        params: &KuruOrderBookParams,
    ) -> Result<usize, KuruClientError> {
        let KuruProtocol::V2(context) = &params.protocol else {
            return Err(KuruClientError::new("not a KURU2 market"));
        };
        let (latest_nonce, latest_deadline) = self.gate.close();
        let quiet_at = UNIX_EPOCH + Duration::from_secs(latest_deadline) + BLOCK_TIME_MARGIN;
        if let Ok(wait) = quiet_at.duration_since(SystemTime::now()) {
            eprintln!(
                "KURU2: waiting {:.1}s for this run's last intent to expire before the \
                 shutdown sweep",
                wait.as_secs_f64()
            );
            thread::sleep(wait);
        }
        self.client.kuru2_relays = vec![self.relay.for_sweep(latest_nonce)];
        cancel_kuru2_resting_slots(&mut self.client, context, "shutdown")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_closed_gate_admits_nothing_and_reports_what_it_admitted() {
        let gate = SigningGate::default();
        assert!(gate.admit(5, 100));
        assert!(gate.clone().admit(9, 90));
        assert_eq!(gate.close(), (9, 100));
        assert!(!gate.admit(10, 110));
        assert_eq!(gate.close(), (9, 100));
    }
}
