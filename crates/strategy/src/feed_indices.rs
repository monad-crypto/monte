//! A strategy's feeds as `FeedIndex`es into the engine a cycle runs against.

use crate::MarketDataEngine;
use algo_mm_engine::FeedIndex;

/// This strategy's feeds, in its own engine's index order, as indices into
/// its own engine and into the shared engine of a batch run. A feed the
/// shared engine lacks is `None`. An engine only ever adds feeds after its
/// existing ones, so a mapping stays good for as long as its engine lives.
pub(crate) struct FeedIndices {
    own_engine: u64,
    own: Box<[Option<FeedIndex>]>,
    shared: Option<(u64, Box<[Option<FeedIndex>]>)>,
}

impl FeedIndices {
    pub(crate) fn new(own: &MarketDataEngine) -> Self {
        Self {
            own_engine: own.id(),
            own: own.feeds.indices().map(Some).collect(),
            shared: None,
        }
    }

    /// Map this strategy's feeds into `shared`, unless they already are.
    pub(crate) fn index_in(&mut self, own: &MarketDataEngine, shared: &MarketDataEngine) {
        if shared.id() == self.own_engine
            || self
                .shared
                .as_ref()
                .is_some_and(|(id, _)| *id == shared.id())
        {
            return;
        }
        let indices = own
            .feeds
            .indices()
            .map(|index| shared.feeds.index_of(own.feeds.at(index).instrument()))
            .collect();
        self.shared = Some((shared.id(), indices));
    }

    /// The indices into `market_data`: the strategy's own engine, or the
    /// shared engine `index_in` last mapped.
    pub(crate) fn in_engine(&self, market_data: &MarketDataEngine) -> &[Option<FeedIndex>] {
        if market_data.id() == self.own_engine {
            return &self.own;
        }
        match &self.shared {
            Some((id, indices)) if *id == market_data.id() => indices,
            _ => panic!("a strategy's feeds are indexed in a shared engine before a cycle uses it"),
        }
    }
}
