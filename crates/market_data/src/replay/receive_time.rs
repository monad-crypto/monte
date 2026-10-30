//! Replay on-chain packets on receive time, the clock live trading runs on.
//!
//! An on-chain recorder that is following the chain notes, on every row of a
//! block, when it received that block. Live consumers stamp the block's
//! packets with that time, so replay does too: each reader marks its updates
//! with the row's receive time (`source_received_timestamp_ns`), and
//! [`restamp`] moves them onto it.
//!
//! Rows recorded while backfilling or catching up have no receive time and
//! stay on block time. Once a feed has seen a receive time, a row without one
//! is held at or after it, so the feed never steps back in time. An archive
//! with no receive times at all replays exactly as it always has.
//!
//! Segments are windowed by block time, so a block near the end of a replay
//! window can be received after the window ends. A continuous replay defers
//! such a packet to the window its receive time falls in, rather than
//! dropping it as past the end.
use algo_mm_core::Timestamp;
use algo_mm_engine::{MarketDataPacket, MarketDataUpdate};

/// One on-chain feed's receive clock, carried across a continuous replay's
/// windows.
#[derive(Default)]
pub(crate) struct ReceiveClock {
    /// The newest time stamped since the feed first carried a receive time.
    /// `None` until then, which leaves an archive without one untouched.
    floor_ns: Option<Timestamp>,
    /// Packets read in an earlier window whose receive time is past its end.
    deferred: Vec<MarketDataPacket>,
}

/// Restamp `packets` from block time to receive time, in order.
///
/// A packet whose updates came from blocks received at different times, as
/// several blocks sharing a whole-second block time do, splits into one
/// packet per block, as live consumers see them. With `defer`, a packet read
/// for this window (block time before `end_ns`) but received at or after it is
/// held in `clock` and returned by the call for the window it falls in.
pub(crate) fn restamp(
    packets: Vec<MarketDataPacket>,
    clock: &mut ReceiveClock,
    end_ns: Timestamp,
    defer: bool,
) -> Vec<MarketDataPacket> {
    let mut restamped = Vec::with_capacity(packets.len());
    for packet in std::mem::take(&mut clock.deferred) {
        match defer && packet.timestamp() >= end_ns {
            true => clock.deferred.push(packet),
            false => restamped.push(packet),
        }
    }
    for packet in packets {
        let block_ns = packet.timestamp();
        for mut updates in split_by_receipt(packet.into_updates()) {
            let timestamp_ns =
                clock.stamp(block_ns, updates[0].header.source_received_timestamp_ns);
            if timestamp_ns != block_ns {
                for update in &mut updates {
                    update.set_timestamp(timestamp_ns);
                }
            }
            let packet = MarketDataPacket::new(updates);
            match defer && block_ns < end_ns && timestamp_ns >= end_ns {
                true => clock.deferred.push(packet),
                false => restamped.push(packet),
            }
        }
    }
    restamped
}

impl ReceiveClock {
    /// The time to replay a block stamped `block_ns` at.
    fn stamp(&mut self, block_ns: Timestamp, received_ns: Option<Timestamp>) -> Timestamp {
        let timestamp_ns = match (received_ns, self.floor_ns) {
            (Some(received), floor) => received.max(floor.unwrap_or(0)),
            (None, Some(floor)) => block_ns.max(floor),
            (None, None) => return block_ns,
        };
        self.floor_ns = Some(timestamp_ns);
        timestamp_ns
    }
}

/// Consecutive runs of `updates` that share a receive time.
fn split_by_receipt(updates: Vec<MarketDataUpdate>) -> Vec<Vec<MarketDataUpdate>> {
    let mut runs: Vec<Vec<MarketDataUpdate>> = Vec::new();
    for update in updates {
        match runs.last_mut() {
            Some(run)
                if run[0].header.source_received_timestamp_ns
                    == update.header.source_received_timestamp_ns =>
            {
                run.push(update)
            }
            _ => runs.push(vec![update]),
        }
    }
    runs
}

#[cfg(test)]
#[path = "receive_time_tests.rs"]
mod tests;
