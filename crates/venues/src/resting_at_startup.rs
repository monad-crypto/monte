//! Orders an account already rests when a strategy starts: the one policy
//! every live venue applies before it trades.
//!
//! A run that ends without its cancels landing (a fatal venue error while the
//! RPC is down, a killed process) leaves its orders on the book. The next run
//! must not trade around them: nothing manages them, so they fill at prices
//! the strategy has long moved away from. Each venue therefore cancels every
//! order its account rests in the strategy's market, reads the account again,
//! and refuses to start unless it is empty.
//!
//! A venue supplies only how to read its resting orders and how to cancel
//! them; [`cancel_resting_at_startup`] decides everything else, so the venues
//! cannot drift apart. An order the account rests in another market is an
//! error from [`RestingAtStartup::resting_orders`]: one wallet trades one
//! strategy, so such an order means the wallet is shared or misconfigured,
//! which is for an operator to look at rather than for this to cancel.

use algo_mm_execution::ExecutionError;
use std::fmt::Debug;
use std::time::Duration;

/// Rounds of cancels before startup gives up. A cancel can miss an order that
/// a fill or another cancel changed in the meantime; reading the account again
/// and cancelling what is left settles that, and orders that keep coming back
/// mean something else is placing them.
const CANCEL_ROUNDS: usize = 3;
/// Pause after a round of cancels before reading the account again. A cancel
/// has its receipt or acknowledgment by then, but a read can reach a node or
/// cache that has not caught up, which would show cancelled orders still
/// resting and spend a round on them.
const SETTLE_AFTER_CANCEL: Duration = Duration::from_secs(1);

/// A venue's view of the orders its account rests at startup.
pub(crate) trait RestingAtStartup {
    /// What the venue needs to cancel one order, printed in the startup log.
    type Order: Debug;

    /// The account's resting orders in the strategy's market. Errors on an
    /// order in any other market.
    fn resting_orders(&mut self) -> Result<Vec<Self::Order>, ExecutionError>;

    /// Cancel `orders`, returning once the venue has answered every cancel.
    /// A cancel the venue refuses because the order is already gone is not an
    /// error: the next [`Self::resting_orders`] shows what is left.
    fn cancel(&mut self, orders: &[Self::Order]) -> Result<(), ExecutionError>;
}

/// Cancel everything the account rests in the strategy's market and confirm
/// none is left, or refuse to start. Returns how many cancels were sent.
pub(crate) fn cancel_resting_at_startup<V: RestingAtStartup>(
    venue: &mut V,
    venue_name: &str,
) -> Result<usize, ExecutionError> {
    cancel_resting(venue, venue_name, "startup")
}

/// [`cancel_resting_at_startup`] at another `moment` a venue sweeps its
/// account, such as KURU2's shutdown sweep. `moment` names it in logs.
pub(crate) fn cancel_resting<V: RestingAtStartup>(
    venue: &mut V,
    venue_name: &str,
    moment: &str,
) -> Result<usize, ExecutionError> {
    cancel_and_confirm(venue, venue_name, moment, SETTLE_AFTER_CANCEL)
}

fn cancel_and_confirm<V: RestingAtStartup>(
    venue: &mut V,
    venue_name: &str,
    moment: &str,
    settle: Duration,
) -> Result<usize, ExecutionError> {
    let mut cancelled = 0;
    for _ in 0..CANCEL_ROUNDS {
        let orders = venue.resting_orders()?;
        if orders.is_empty() {
            if cancelled > 0 {
                eprintln!("{venue_name}: no orders rest after {cancelled} {moment} cancels");
            }
            return Ok(cancelled);
        }
        eprintln!(
            "{venue_name}: cancelling {} orders resting at {moment}: {orders:?}",
            orders.len()
        );
        venue.cancel(&orders)?;
        cancelled += orders.len();
        std::thread::sleep(settle);
    }
    let left = venue.resting_orders()?;
    if left.is_empty() {
        eprintln!("{venue_name}: no orders rest after {cancelled} {moment} cancels");
        return Ok(cancelled);
    }
    Err(ExecutionError::new(format!(
        "{venue_name}: {} orders still rest after {CANCEL_ROUNDS} rounds of {moment} cancels: \
         {left:?}",
        left.len()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A book the test scripts: what each read returns, and what each cancel
    /// does to it.
    struct FakeVenue {
        resting: Vec<u64>,
        /// Orders a cancel leaves resting, once each, as if a fill raced it.
        survive_once: Vec<u64>,
        /// Orders that appear after each cancel, as if something kept placing.
        reappear: Vec<u64>,
        cancel_error: Option<&'static str>,
        cancels: Vec<Vec<u64>>,
    }

    impl FakeVenue {
        fn resting(orders: &[u64]) -> Self {
            Self {
                resting: orders.to_vec(),
                survive_once: Vec::new(),
                reappear: Vec::new(),
                cancel_error: None,
                cancels: Vec::new(),
            }
        }
    }

    impl RestingAtStartup for FakeVenue {
        type Order = u64;

        fn resting_orders(&mut self) -> Result<Vec<u64>, ExecutionError> {
            Ok(self.resting.clone())
        }

        fn cancel(&mut self, orders: &[u64]) -> Result<(), ExecutionError> {
            if let Some(message) = self.cancel_error {
                return Err(ExecutionError::new(message));
            }
            self.cancels.push(orders.to_vec());
            let survivors = std::mem::take(&mut self.survive_once);
            self.resting = orders
                .iter()
                .copied()
                .filter(|order| survivors.contains(order))
                .chain(self.reappear.iter().copied())
                .collect();
            Ok(())
        }
    }

    #[test]
    fn an_empty_account_sends_no_cancels() {
        let mut venue = FakeVenue::resting(&[]);
        assert_eq!(
            cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap(),
            0
        );
        assert!(venue.cancels.is_empty());
    }

    #[test]
    fn cancels_what_rests_and_confirms_the_account_is_empty() {
        let mut venue = FakeVenue::resting(&[3, 10]);
        assert_eq!(
            cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap(),
            2
        );
        assert_eq!(venue.cancels, [vec![3, 10]]);
    }

    #[test]
    fn cancels_again_what_a_round_missed() {
        let mut venue = FakeVenue::resting(&[3, 10]);
        venue.survive_once = vec![10];
        assert_eq!(
            cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap(),
            3
        );
        assert_eq!(venue.cancels, [vec![3, 10], vec![10]]);
    }

    #[test]
    fn refuses_to_start_when_orders_keep_resting() {
        let mut venue = FakeVenue::resting(&[3]);
        venue.reappear = vec![7];
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert!(
            error
                .message()
                .contains("1 orders still rest after 3 rounds"),
            "{error:?}"
        );
        assert_eq!(venue.cancels.len(), CANCEL_ROUNDS);
    }

    #[test]
    fn a_cancel_error_stops_startup() {
        let mut venue = FakeVenue::resting(&[3]);
        venue.cancel_error = Some("send refused");
        let error = cancel_and_confirm(&mut venue, "Test", "startup", Duration::ZERO).unwrap_err();
        assert_eq!(error.message(), "send refused");
    }
}
