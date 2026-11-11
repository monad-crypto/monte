# Kraken public spot websocket recording

`messages.jsonl` records about 30 seconds of Kraken's public spot websocket v2
(`wss://ws.kraken.com/v2`) on 2026-11-11 from 05:23:37 UTC: the USDC/USD
`book` channel at depth 1000 (its snapshot, then 79 updates) and the `trade`
channel without its snapshot. Each line is one server message as sent;
subscription acknowledgements, status and heartbeats are left out.

Every book message carries Kraken's CRC32 checksum of the top ten levels a
side. The recorder's checksum matches all of them
(`kraken::book::tests::the_checksum_matches_kraken_over_a_recorded_session`),
and the recorder's archive of the session replays to the book it verified
(`kraken::tests::the_archive_replays_to_the_book_the_recorder_verified`).

Prices are sent at four decimals and quantities at eight, trailing zeros kept,
matching the pair's `pair_decimals` and `lot_decimals`.

The archived segments under `market_data/kraken/` are a separate recording,
from 05:29 to 06:00 UTC the same day by `kraken_recorder`, restarted from
05:53:56 to 05:54:02; `test_level_book_signal_sampling` samples them.
