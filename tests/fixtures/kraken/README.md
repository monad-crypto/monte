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

`messages_btc_eth.jsonl` records about 10 seconds of the BTC/USD and ETH/USD
`book` channel at depth 1000 on 2026-11-11 from 13:10 UTC, their snapshots
then 300 updates each, plus the `trade` messages in that window. The two pairs
differ from USDC/USD in both ways the checksum cares about: prices are sent at
one and two decimals, so they carry no leading zero to strip, and each side
rests at the full 1000 levels, so a level falls out of the subscription on
about a third of the messages and the recorder, not Kraken, removes it
(`kraken::book::tests::the_checksum_matches_kraken_on_books_at_the_subscribed_depth`).
Kraken's websocket v2 spells Bitcoin `BTC`; its REST `AssetPairs` still
reports `XBT/USD` for the same pair.

The archived segments under `market_data/kraken/events/USDC-USD/` are a
separate recording, from 05:29 to 06:00 UTC the same day by `kraken_recorder`,
restarted from 05:53:56 to 05:54:02. Those under `events/BTC-USD/` are one
more, 13:06:13 to 13:09:33 UTC, a single partial segment inside the 13:00
window. `test_level_book_signal_sampling` samples both: USDC/USD for a book
far shallower than the subscription, BTC/USD for one resting at it, at about
200 times the message rate.
