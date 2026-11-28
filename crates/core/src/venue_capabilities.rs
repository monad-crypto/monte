//! What each venue's order entry supports, in one table.
//!
//! Live config validation, the order manager, the strategy runtime, and the
//! strategy simulation's exchange simulator all read these rules from here,
//! so a strategy that simulates also passes live validation and behaves in
//! simulation as its venue lets it behave live.

use crate::InstrumentId;

/// Whether a Quoter can reprice with a modify (`price_change_mode: modify`):
/// one request that cancels the resting order and rests a new one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModifySupport {
    /// No native modify. Sent as a cancel and a separate submit, a modify of
    /// an order that has just filled would still rest the new order.
    Unsupported,
    /// Only for a post-only order (KURU2: one in-place `replaceBySlotPacked`).
    PostOnlyOnly,
    Supported,
}

/// Whether a modify can be sent while an earlier modify of the same order is
/// still unanswered, naming the order the earlier one creates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModifyPipelining {
    /// The order manager waits for each modify's answer before sending another.
    None,
    /// The venue applies a modify to whichever order holds the named client
    /// order ID when it arrives, but may apply modifies sent together out of
    /// order (Hyperliquid, measured on testnet). With a new client order ID per
    /// order, a modify that overtakes the one it names finds no order and is
    /// refused, rather than leaving an older price resting. The simulator
    /// applies them in the order sent.
    Unordered,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VenueCapabilities {
    /// Whether the adapter names each order by an ID it assigns before
    /// sending it (a client order ID: Crystal's cloid, HelloTrade's trader
    /// order ID, Hyperliquid's cloid), and the venue takes cancels and modifies
    /// by that ID. Elsewhere orders are named by an ID only the venue's ack
    /// provides. An adapter on a venue marked `true` must set the ID on every
    /// order, since the strategy relies on it:
    ///
    /// - an order can be cancelled before its ack ([`Self::cancels_before_ack`]);
    /// - with [`ModifyPipelining`], a modify can name the new order of an
    ///   unanswered modify, which keeps the same ID
    ///   ([`Self::pipelines_modifies`]).
    ///
    /// KURU2's `bytes32 clientOrderId` does not count: it is one value per
    /// call, for log correlation, and cancels name the book's order ID.
    pub client_order_ids: bool,
    pub modify: ModifySupport,
    /// When a modify's new order is refused (a post-only order that would
    /// cross), whether the old order stays resting. `false` means the venue
    /// cancels the old order anyway.
    pub rejected_modify_keeps_parent: bool,
    pub modify_pipelining: ModifyPipelining,
    /// Whether the venue refuses resting orders that could take liquidity, so
    /// a Quoter must be post-only.
    pub requires_post_only: bool,
    /// Whether each fill reports the fee it paid. Where it does not
    /// (HelloTrade), the adapter charges each fill configured fees, and only
    /// there may a live config set them.
    pub fills_report_fees: bool,
}

impl VenueCapabilities {
    /// Whether a Quoter with this `post_only` may use `price_change_mode: modify`.
    pub fn allows_modify(&self, post_only: bool) -> bool {
        match self.modify {
            ModifySupport::Unsupported => false,
            ModifySupport::PostOnlyOnly => post_only,
            ModifySupport::Supported => true,
        }
    }

    /// Whether an order the venue has not acknowledged can be cancelled.
    pub fn cancels_before_ack(&self) -> bool {
        self.client_order_ids
    }

    /// Whether an order whose own modify is unanswered can be modified again:
    /// the venue takes modifies, names orders by client order ID, and applies
    /// a modify to whichever order holds that ID.
    pub fn pipelines_modifies(&self) -> bool {
        self.client_order_ids
            && self.modify != ModifySupport::Unsupported
            && self.modify_pipelining != ModifyPipelining::None
    }
}

/// Venues without an order adapter: no live rule to follow, so the simulator
/// keeps its general behavior.
const NO_ADAPTER: VenueCapabilities = VenueCapabilities {
    client_order_ids: true,
    modify: ModifySupport::Supported,
    rejected_modify_keeps_parent: true,
    modify_pipelining: ModifyPipelining::None,
    requires_post_only: false,
    fills_report_fees: true,
};

/// The rules of `venue`, a venue ID as instrument IDs spell it (`KURU2`,
/// `HYPERLIQUID`). A renamed venue's old name reads as its new one.
pub fn venue_capabilities(venue: &str) -> VenueCapabilities {
    let venue = crate::RENAMED_VENUES
        .iter()
        .find(|(old, _)| *old == venue)
        .map_or(venue, |(_, new)| new);
    match venue {
        // Kuru's first protocol (retired) cancelled by the book's order ID,
        // and its adapter had no modify.
        "KURU1" => VenueCapabilities {
            client_order_ids: false,
            modify: ModifySupport::Unsupported,
            ..NO_ADAPTER
        },
        // KURU2 cancels by the book's order ID, which only the ack provides. A
        // post-only reprice is one in-place `replaceBySlotPacked` op; when its
        // new order would cross, the op still deletes the old order and rests
        // nothing (pinned by the adapter's
        // `an_in_place_post_only_that_would_cross_still_cancels_the_old_order`).
        "KURU2" => VenueCapabilities {
            client_order_ids: false,
            modify: ModifySupport::PostOnlyOnly,
            rejected_modify_keeps_parent: false,
            ..NO_ADAPTER
        },
        // `replaceOrder` keeps the parent's cloid, assigned before sending.
        "CRYSTAL" => VenueCapabilities {
            requires_post_only: true,
            ..NO_ADAPTER
        },
        // `Change` names the exchange's order ID, which only the ack provides.
        "PERPL" => VenueCapabilities {
            client_order_ids: false,
            requires_post_only: true,
            ..NO_ADAPTER
        },
        // The trader order ID is assigned before sending; no modify.
        // Execution reports carry no fee.
        "HELLOTRADE" => VenueCapabilities {
            modify: ModifySupport::Unsupported,
            fills_report_fees: false,
            ..NO_ADAPTER
        },
        // Orders are named by client order ID (cloid), assigned before
        // sending, and cancelled by it. A modify names the old order by cloid
        // and gives the new one its own, so it finds the order an earlier
        // unanswered modify created; one that overtakes the modify it names is
        // refused rather than misapplied. A post-only replacement that would
        // cross cancels the old order and rests nothing (measured on testnet).
        "HYPERLIQUID" => VenueCapabilities {
            rejected_modify_keeps_parent: false,
            modify_pipelining: ModifyPipelining::Unordered,
            ..NO_ADAPTER
        },
        _ => NO_ADAPTER,
    }
}

/// [`venue_capabilities`] for the venue of `instrument`.
pub fn venue_capabilities_for_instrument(instrument: &InstrumentId) -> VenueCapabilities {
    let venue = instrument
        .as_str()
        .split_once('.')
        .map_or(instrument.as_str(), |(venue, _)| venue);
    venue_capabilities(venue)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins every venue with an order adapter, plus Hyperliquid.
    #[test]
    fn each_venue_has_its_rules() {
        let table = [
            (
                "KURU1",
                false,
                ModifySupport::Unsupported,
                true,
                ModifyPipelining::None,
                false,
                true,
            ),
            (
                "KURU2",
                false,
                ModifySupport::PostOnlyOnly,
                false,
                ModifyPipelining::None,
                false,
                true,
            ),
            (
                "CRYSTAL",
                true,
                ModifySupport::Supported,
                true,
                ModifyPipelining::None,
                true,
                true,
            ),
            (
                "PERPL",
                false,
                ModifySupport::Supported,
                true,
                ModifyPipelining::None,
                true,
                true,
            ),
            (
                "HELLOTRADE",
                true,
                ModifySupport::Unsupported,
                true,
                ModifyPipelining::None,
                false,
                false,
            ),
            (
                "HYPERLIQUID",
                true,
                ModifySupport::Supported,
                false,
                ModifyPipelining::Unordered,
                false,
                true,
            ),
            (
                "BINANCE",
                true,
                ModifySupport::Supported,
                true,
                ModifyPipelining::None,
                false,
                true,
            ),
        ];
        for (venue, client_order_ids, modify, keeps_parent, pipelining, post_only, reports_fees) in
            table
        {
            assert_eq!(
                venue_capabilities(venue),
                VenueCapabilities {
                    client_order_ids,
                    modify,
                    rejected_modify_keeps_parent: keeps_parent,
                    modify_pipelining: pipelining,
                    requires_post_only: post_only,
                    fills_report_fees: reports_fees,
                },
                "{venue}"
            );
        }
    }

    #[test]
    fn reads_an_instrument_and_a_renamed_venue() {
        assert_eq!(
            venue_capabilities_for_instrument(&InstrumentId::from("KURU.MONUSDC")),
            venue_capabilities("KURU1")
        );
        assert_eq!(
            venue_capabilities_for_instrument(&InstrumentId::from("HYPERLIQUID.XYZ.TSLAUSDCP")),
            venue_capabilities("HYPERLIQUID")
        );
    }

    #[test]
    fn modify_and_pipelining_follow_the_venue() {
        assert!(!venue_capabilities("KURU2").allows_modify(false));
        assert!(venue_capabilities("KURU2").allows_modify(true));
        assert!(!venue_capabilities("HELLOTRADE").allows_modify(true));
        assert!(venue_capabilities("HYPERLIQUID").allows_modify(true));
        assert!(venue_capabilities("HYPERLIQUID").pipelines_modifies());
        // Pipelining needs modifies.
        assert!(
            !VenueCapabilities {
                modify: ModifySupport::Unsupported,
                ..venue_capabilities("HYPERLIQUID")
            }
            .pipelines_modifies()
        );
        assert!(!venue_capabilities("CRYSTAL").pipelines_modifies());
    }
}
