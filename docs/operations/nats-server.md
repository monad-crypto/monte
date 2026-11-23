# NATS Server

- **One NATS server carries the live stream** on `127.0.0.1:4222`:
  recorders publish to it, and strategy processes and LiveViewer subscribe.
  Its config is `/etc/nats-server.conf`.
- **Two settings beyond the package's defaults:** a monitoring endpoint on
  `127.0.0.1:8222`, and `GOMAXPROCS=2` in a systemd drop-in. The deployment
  helper writes both on a new host. On a host whose config was edited, add
  the endpoint by hand.
- **`GOMAXPROCS=2` cuts delivery tails when recorders publish bursts.** The
  server holds a subscriber's outbound data while any publisher is still
  parsing what it read. With a thread per core, it can hold a burst for
  milliseconds. Two threads cut p90 delivery about 3x and p99 2-5x in tests
  on production's hardware.
- **It runs at `CPUWeight=1000`**, with the recorders and strategies, so a
  busy host serves the live stream before background jobs or a build; see
  [CPU weights](deployment.md#cpu-weights). Unlike `GOMAXPROCS`, a weight
  applies on reload.
- **The monitoring endpoint is read-only and local.** It names every
  connection and shows its pending bytes and subscriptions, so a slow
  consumer can be found without root.
- **A restart drops every connection.** Recorders reconnect on their own.
  Live strategy processes stop and do not come back (`Restart=no`), so stop
  them first and start them after.
- **Neither setting can change on reload.** `GOMAXPROCS` is read at process
  start, and nats-server refuses to add a monitoring port on reload. Both take
  a restart.

The host setup is in [Deployment](deployment.md); what the live stream
carries is in
[Live Deployment Design](../architecture/live-deployment-design.md).

## Contents

- [Configuration](#configuration)
  - [Monitoring endpoint](#monitoring-endpoint)
  - [GOMAXPROCS](#gomaxprocs)
- [Restarting](#restarting)
- [Finding Slow Consumers](#finding-slow-consumers)
- [Delivery Latency](#delivery-latency)
  - [Why bursts are held](#why-bursts-are-held)
  - [Measurements](#measurements)
  - [Measuring on a host](#measuring-on-a-host)

## Configuration

`/etc/nats-server.conf` on a production host:

```
host: 127.0.0.1
port: 4222
max_payload: 8MB
http: 127.0.0.1:8222
```

- The [deployment helper](deployment.md#minimal-deployment) writes this
  file only while it is still the package's stock config. On a host whose
  config was edited, add the `http` line by hand and restart.
- Keep `host` and the monitoring address on `127.0.0.1`. Nothing off the host
  needs either.

### Monitoring endpoint

`http: 127.0.0.1:8222` serves nats-server's monitoring API. It is read-only:
it shows client names, subjects, and counters, never message payloads.
Anyone with a shell on the host can read it.

| Endpoint | Shows |
| --- | --- |
| `/varz` | Server totals: messages and bytes in and out, CPU, memory, `slow_consumers` |
| `/connz?subs=1&sort=pending_bytes` | Every connection: client name, pending bytes, message counts, and subscribed subjects |

### GOMAXPROCS

A systemd drop-in sets it. The deployment helper writes it where there is
none, then reloads systemd without restarting a running server, so a server
already running picks it up at its next restart. By hand:

```sh
sudo mkdir -p /etc/systemd/system/nats-server.service.d
printf '[Service]\nEnvironment=GOMAXPROCS=2\n' \
  | sudo tee /etc/systemd/system/nats-server.service.d/gomaxprocs.conf
sudo systemctl daemon-reload
```

- It caps the Go code nats-server runs at two threads at a time. Production's
  server uses 10-17% of one core, so two leave ample headroom.
- Check it with `systemctl show nats-server -p Environment`.
- To undo it, delete `gomaxprocs.conf`, run `daemon-reload`, and restart.

Why it helps: [Delivery Latency](#delivery-latency).

## Restarting

Changing either setting takes a restart. `systemctl reload` does not apply
them: Go reads `GOMAXPROCS` only at process start, and nats-server logs
`config reload not supported for HTTPPort` and keeps its old settings.

A restart closes every connection:

- **Recorders** reconnect on their own within seconds. Envelopes published
  while the server is down are dropped, so a strategy still running would
  see each feed's publisher sequence skip: the feed is
  [gapped](../architecture/feed-validity.md#gapped), which cancels open
  orders and holds the feed invalid for 10 s.
- **Live strategy processes** stop: losing NATS ends the run through the
  graceful shutdown, which cancels open orders and sweeps the venue. Their
  units run with `Restart=no`, so they stay down. Builds older than that
  shutdown path exit without canceling, which leaves orders resting.
- **LiveViewer** reconnects every 2 s and seeds its books again.

So restart in this order:

1. Set each live strategy to `Stopped` and confirm its status shows no
   active orders.
2. Stop the strategy units: `sudo systemctl stop algo-mm-strategy-<id>`.
3. Restart the server: `sudo systemctl restart nats-server`.
4. Confirm the recorders are back: `curl -s 127.0.0.1:8222/connz | grep -c
   market-data-writer` should count one connection per recorder unit.
5. Start the strategy units again.

## Finding Slow Consumers

Every client in this repo names itself when it connects, so `/connz` says
who owns each connection:

| Client name | Process |
| --- | --- |
| `algo-mm-<venue>-market-data-writer` | A recorder; Binance, Bybit, and OKX run one per category |
| `algo-mm-live-bot` | A live strategy process; its subscriptions tell them apart |
| `algo-mm-shadow-bot` | A shadow-live strategy process |
| `algo-mm-live-viewer`, `algo-mm-live-viewer-strategy` | LiveViewer |
| `algo-mm-strategy-status-publisher` | A strategy's status publisher |

A subscriber whose `pending_bytes` stays above zero is not keeping up, and
`/varz` counts the times the server gave up on one in `slow_consumers`.

## Delivery Latency

Delivery is publish to read: from `published_ts_ns` (#3), stamped as the
recorder writes the envelope to its socket, to `packet_receive_ts` (#4) in
the strategy
([Latency Timestamps](../core-workflow/post-trade-analysis.md#latency-timestamps)).
The live status line reports it as `delivery_*`
([Envelope Timing](../architecture/prod-strategy-architecture.md#envelope-timing)).

### Why bursts are held

nats-server queues each subscriber's outbound data and flushes it from that
subscriber's write loop. The loop waits instead of writing while any
publisher with data for it is still parsing what it read, until 64 KB has
built up (`server/client.go`, `writeLoop`). Both thresholds are compiled in
and unchanged through v2.15.

- A recorder working through a burst, such as a run of trades that each
  arrive as their own message, writes one envelope every 5-20 µs. It is
  nearly always mid-parse when the write loop wakes, so the loop keeps
  waiting. The burst goes out when it ends or reaches 64 KB.
- Several recorders bursting at once, as when one move hits a venue's spot
  and perpetual markets together, keep the loop waiting longer.
- With a thread per core, the write loop wakes on one core while a publisher
  parses on another. With fewer threads they seldom overlap, so the loop
  usually finds nothing mid-parse and writes.
- Writing a whole burst in one send does not help: each envelope then waits
  for the rest of the burst on the recorder instead.

### Measurements

Two Binance recorders publishing 200-trade bursts at once, through
nats-server v2.10.27 on a host with production's hardware (8-core AMD EPYC):

| Server | p50 | p90 | p99 |
| --- | --- | --- | --- |
| Default (one thread per core) | 162-169 µs | 578-581 µs | 1.65-2.3 ms |
| `GOMAXPROCS=2` | 118-123 µs | 181-203 µs | 0.32-0.99 ms |
| `GOMAXPROCS=1` | 130-141 µs | 228-249 µs | 0.50-0.67 ms |

- One recorder bursting alone shows no tail at the default (p99 about
  250 µs), and neither does steady traffic.
- Production showed more than these tests reproduce: Binance delivery p90
  3 ms and p99 24 ms, measured by a subscriber that only timestamps socket
  reads. Delivery there grew with burst size: p50 124 µs after quiet spells,
  1.4 ms within bursts of more than 50 envelopes in 5 ms.

### Measuring on a host

- **A strategy's own view:** the `delivery_*` fields on its status line.
- **Per subject, from outside:** subscribe on a raw socket, timestamp each
  read, and parse the envelopes after the capture, so parsing does not
  delay the reads. Delivery is the read time minus `published_ts_ns`.
- **The server alone:** publish timestamped messages on a subject nothing
  else uses, from a separate process, and read them back. On production's
  server this measured p50 52 µs and p99 100 µs. Run the publisher and the
  reader in separate processes: in one Python process, the interpreter's
  thread switching adds milliseconds.
