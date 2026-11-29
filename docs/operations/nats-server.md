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
- [Authentication](#authentication)
  - [Server config](#server-config)
  - [Client credentials](#client-credentials)
  - [Failures](#failures)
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

## Authentication

Without it, any process on the host can publish on the live stream as a
recorder, or send a strategy a control request. With it, each process
connects as its own user, and the server lets that user publish and
subscribe only on its own subjects.

- **Every client in this repo can authenticate:** recorders, strategy
  processes (live and shadow-live, with their status publishers),
  LiveViewer. Each reads its credentials from its NATS URL.
- **Credentials cost nothing per message.** A client sends them once, in
  `CONNECT`; the server checks permissions on its own side.
- **Loopback stays plaintext, by decision.** Recorders, strategies, and the
  server share a host, so TLS on `127.0.0.1` would protect nothing an
  attacker with the host does not already have, and would cost every
  envelope. TLS is only for NATS traffic that leaves the host; the built-in
  client does not speak it (`tls://` URLs are refused), so reach a remote
  server through an SSH tunnel.
- **Production does not require it yet.** Turning it on needs every unit's
  credentials in place first: a server that requires authentication refuses
  every client without them.

### Server config

Add an `authorization` block to `/etc/nats-server.conf`, one user per
identity. A user with a `publish` or `subscribe` allow list may use only
those subjects; `deny: ">"` takes away a direction entirely.

```
authorization {
  users = [
    # A recorder publishes its venue's market data and reads nothing.
    # A renamed venue's recorder publishes under its old name.
    {
      user: recorder-binance
      password: "$2a$11$..."
      permissions: {
        publish: ["md.binance.>"]
        subscribe: { deny: ">" }
      }
    }
    # A strategy reads market data and its own control subject, and
    # publishes its status and log. allow_responses lets it answer a control
    # request on the requester's reply subject.
    {
      user: strategy-example
      password: "$2a$11$..."
      permissions: {
        publish: ["strategy.example.status", "strategy.example.log"]
        subscribe: ["md.>", "strategy.example.control"]
        allow_responses: true
      }
    }
    # LiveViewer reads market data and every strategy's status and log,
    # and sends control requests, whose replies come to its own inbox.
    # A read-only viewer leaves out the control subjects; add any custom
    # --strategy-control-subject a strategy runs with.
    {
      user: live-viewer
      password: "$2a$11$..."
      permissions: {
        publish: ["strategy.*.control"]
        subscribe: ["md.>", "strategy.*.status", "strategy.*.log",
                    "_INBOX.live_viewer.>"]
      }
    }
  ]
}
```

- `strategy.example` stands for the strategy's subject token: its strategy
  ID lowercased, with each run of other characters made one `_`, as
  `crates/core/src/strategy_subjects.rs` builds it. A strategy run with
  `--strategy-status-subject` or `--strategy-control-subject` needs those
  subjects instead, and the viewer user needs publish on that custom control
  subject too, since `strategy.*.control` does not match it.
- Hash each password with `nats-server passwd` and keep only the hash in
  the config.
- **Roll it out credentials first, server last.** A reload applies
  authorization at once and drops every connection the new config does not
  allow, so every client must already be connecting with credentials it
  accepts:
  1. Add the `authorization` block with a `no_auth_user` (an identity with
     the old, open permissions) and reload, so clients without credentials
     keep working.
  2. Give each unit its credentials. Set each live strategy to `Stopped`
     and confirm it shows no active orders, then restart the strategy
     units, as in [Restarting](#restarting); restart recorders and
     LiveViewer.
  3. Confirm every connection is authenticated: `curl -s
     '127.0.0.1:8222/connz?auth=1'` shows each one's `authorized_user`, and
     none should be the `no_auth_user`.
  4. Remove the `no_auth_user` and `sudo systemctl reload nats-server`.

### Client credentials

The NATS URL carries them in the standard forms:

| URL | Sends in `CONNECT` |
| --- | --- |
| `nats://user:pass@127.0.0.1:4222` | `user` and `pass` |
| `nats://token@127.0.0.1:4222` | `auth_token` |

- Percent-encode every reserved character in a user, password, or token,
  as for any URL: space `%20`, `/` `%2F`, `?` `%3F`, `#` `%23`, `@` `%40`,
  `:` `%3A`, `%` `%25`. A URL with any of them unencoded is refused, and its
  error names no part of the credentials.
- Only `nats://` and `tcp://` (any case), or no scheme, are accepted.
  `tls://`, `ws://`, `wss://`, and anything else are refused. So is a query
  (`?`), a fragment (`#`), or an `@` after the host: a NATS URL takes none,
  and each is what an unencoded character in a password leaves behind.
- Connecting and printing read a URL with the same parser
  (`algo_mm_market_data::nats_auth::parse_nats_url`), so a log can never
  disagree with the connection about where the credentials end. A URL that
  does not parse prints as its scheme, `***`, and its host at most.
- Recorders read `MARKET_DATA_NATS_URL`; strategy processes and LiveViewer
  read `NATS_URL`. Put the URL in an `EnvironmentFile` rather than on a
  command line: `--nats-url` shows in `ps` to every user on the host.
- **Per-process identities need a deployment change.** The services
  generator gives every unit one shared `EnvironmentFile`, and systemd lets
  an `EnvironmentFile=` value override `Environment=`, so a NATS URL put
  there is the same for every unit. Until the generator writes a
  per-unit `EnvironmentFile` (a follow-up), give a unit its own identity
  with a drop-in that adds a second `EnvironmentFile=` after the shared one
  (a later file wins), for example
  `/etc/systemd/system/<unit>.service.d/nats.conf` with
  `[Service]` and `EnvironmentFile=/etc/algo-mm/nats-<unit>.env`. Every
  unit also runs as the same OS user, which can read every other unit's
  file: per-identity permissions then limit what a misbehaving or forged
  process can do on NATS, but not which credentials a compromise of that
  user can read.
- Every client prints its NATS URL with the password or token replaced by
  `***`, and so does LiveViewer's status, which the browser sees.
- NKeys, JWTs, and `.creds` files are not supported.

### Failures

- **The URL has no credentials:** the client sends `CONNECT` without any,
  and the server decides. A server with a `no_auth_user` (useful while
  rolling auth out) accepts it as that user, although its `INFO` says
  `auth_required`; any other server that requires auth answers
  `-ERR 'Authorization Violation'`, below.
- **The server rejects the client** (`-ERR 'Authorization Violation'`):
  every client waits for the server to accept `CONNECT` when it sends
  credentials or the server says auth is required, so it fails at connect
  with `NATS server rejected this client's authentication ...: the server
  requires credentials, so set or check ...`. A strategy process exits, as
  on any loss of NATS. A recorder logs it and keeps recording to disk,
  retrying the connection with a growing backoff (up to 10 s); its live
  stream is down until the credentials are fixed.
- **The server requires TLS** (`tls_required` in its `INFO`): the client
  sends no `CONNECT`, so no credentials cross the wire in cleartext, and
  fails with `NATS server requires TLS ...`. By decision TLS is only for
  NATS traffic leaving the host: connect to a server on the same host, or
  through an SSH tunnel to one.
- **A subject outside the user's permissions** (`-ERR 'Permissions
  Violation for ...'`, naming the subject): NATS keeps the connection, and
  so does the client, which returns the denial to its caller. A recorder or
  other long-lived publisher skips the denied subject and logs it (once per
  subject, then on every power of two); a request reports the reason to
  whoever asked; a strategy denied its market-data subscription exits, so
  its service manager restarts or alerts.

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
