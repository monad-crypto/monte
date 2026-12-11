# MarketDataTimestamp

`MarketDataTimestamp(instrument)` returns the native graph's last source book or trade callback time, in integer nanoseconds. It starts valid at zero until that feed is observed. Synthetic book refreshes, unrelated feeds, clock ticks and packet cleanup do not advance it. Multiple updates at the same time keep the same timestamp.

In replay this uses replay market time. Live paper uses the local receive clock; it is not an exchange timestamp or proof of network delivery freshness. Check publisher-to-consumer delivery age separately. A value of zero means unobserved, and must not qualify a feed as fresh.

This avoids synthesizing freshness timestamps using packet counters and globally subscribed packet-cleanup callbacks. It has no signal dependencies or packet-cleanup subscription.
