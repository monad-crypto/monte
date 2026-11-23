use algo_mm_core::InstrumentId;
use algo_mm_engine::SourceExchange;
use algo_mm_execution::CancelOrderIdentifier;

/// How a venue's orders are cancelled. The live runtime and strategy
/// simulation both read this one table, so a simulated order waits for its
/// ack exactly when a live order on its venue does.
pub fn cancel_identifier_for_exchange(exchange: &SourceExchange) -> CancelOrderIdentifier {
    match exchange {
        // Kuru and KURU2 cancel by the book's order ID and Perpl by the
        // exchange's, which only an accepted order has.
        SourceExchange::Kuru | SourceExchange::Kuru2 | SourceExchange::Perpl => {
            CancelOrderIdentifier::VenueOrderId
        }
        // Their adapters give each order its venue ID before sending it: the
        // Crystal cloid, the HelloTrade trader order ID, the Hyperliquid
        // cloid. So even an unacknowledged order can be cancelled.
        SourceExchange::Crystal | SourceExchange::HelloTrade | SourceExchange::Hyperliquid => {
            CancelOrderIdentifier::InternalOrderId
        }
        // No order adapter trades on these venues.
        SourceExchange::Binance
        | SourceExchange::Bybit
        | SourceExchange::Coinbase
        | SourceExchange::Kraken
        | SourceExchange::Lighter
        | SourceExchange::Okx
        | SourceExchange::Drake
        | SourceExchange::Other(_) => CancelOrderIdentifier::InternalOrderId,
    }
}

/// [`cancel_identifier_for_exchange`] for the venue of an instrument.
pub fn cancel_identifier_for_instrument(instrument: &InstrumentId) -> CancelOrderIdentifier {
    cancel_identifier_for_exchange(&SourceExchange::from_instrument(instrument))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instruments_cancel_as_their_live_venue_does() {
        for instrument in ["KURU1.MONUSDC", "KURU2.MONUSDC", "PERPL.MONAUSDP"] {
            assert_eq!(
                cancel_identifier_for_instrument(&InstrumentId::from(instrument)),
                CancelOrderIdentifier::VenueOrderId,
                "{instrument}"
            );
        }
        for instrument in [
            "CRYSTAL.MONUSDC",
            "HELLOTRADE.BTCUSD",
            "BINANCE.MONUSDTP",
            "MONUSDC",
        ] {
            assert_eq!(
                cancel_identifier_for_instrument(&InstrumentId::from(instrument)),
                CancelOrderIdentifier::InternalOrderId,
                "{instrument}"
            );
        }
    }
}
