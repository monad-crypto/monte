# Users And Permissions

- **One service user runs everything.** `algo` (`user` and `group` in the
  services config) owns the checkout, the data, and every unit's process. It
  is a system account with no login shell; nobody logs in as it.
- **Operators read through the service group.** An operator's account is a
  member of the `algo` group: it can read records, configs, logs, and market
  data, and can write none of them.
- **Root changes the host.** Installing units, editing a strategy's files, and
  anything touching secrets go through root (the deploy helper's `ssh_user`,
  or `sudo`). Operator accounts need no sudo to analyze.
- **Secrets are the one thing the group never reads:** `secrets.env` is
  `0600`.
- **Strategy units run with `UMask=0077`,** so anything the strategy process creates is
  private unless the strategy process opens it up. It grants group read on its own
  [output files](live-strategies.md#output-files) and nothing else.

Related: [Deployment](deployment.md) (what the helper creates),
[Running Live Strategies](live-strategies.md) (the strategy directory and its
files).

## Contents

- [Accounts](#accounts)
- [Ownership And Modes](#ownership-and-modes)
- [Strategy Units](#strategy-units)
- [Editing A Strategy's Files](#editing-a-strategys-files)
- [Checking A Host](#checking-a-host)

## Accounts

| Account | What it is | How it gets there |
| --- | --- | --- |
| `algo` (service user and group) | System user, `/usr/sbin/nologin`, home `0750`. Owns `/srv/algo-mm`, its `target/`, the Rust toolchain, and the deploy key. Runs every recorder, job, and strategy unit. | The deploy helper (`groupadd --system`, `useradd --system`). |
| Operator (personal account, or a shared `ops`) | SSH login with a member of the `algo` group, for reading records and debugging. No sudo. | `usermod -aG algo <operator>`, as root. Takes effect at the next login. |
| `root` | Installs units and the services bundle, edits strategy directories, holds secrets. | The deploy helper's `ssh_user`, or `sudo` from an admin account. |

- Run commands as the service user with `sudo -u algo -H`, as the deploy
  helper does, never by giving it a shell. A build or pull as anyone else
  leaves files the service user cannot replace.
- Keep operator accounts out of `sudo`. Reading what a strategy did never
  needs it; if it does, a mode below is wrong, so fix the mode.
- `systemd-journal` membership lets an operator read the units' logs with
  `journalctl -u <unit>`.

## Ownership And Modes

| Path | Owner | Mode | Why |
| --- | --- | --- | --- |
| `/srv/algo-mm` (checkout) | `algo:algo` | helper default | The service user pulls and builds. Root never runs code from it. |
| `/data/runtime` | `root:root` | `0755` | Holds one directory per strategy. |
| `/data/runtime/<strategy>/`, and each run directory under it | `algo:algo` | `0750` | Group can list and read the configs. |
| `strategy.json`, `runtime.json`, and their dated backups | `algo:algo` | `0640` | Operators diff and review configs. They hold no secrets. |
| `secrets.env` | `algo:algo` | `0600` | Private key and RPC URL. Never group-readable. |
| `/data/post_trade/<strategy name>/` | `algo:algo` | `0750` | The strategy process adds group read and traverse when it opens a run. |
| Post-trade and strategy log files in it | `algo:algo` | `0640` | The strategy process adds group read when it creates each file. |
| `/etc/systemd/system/algo-mm-*.service` | `root:root` | `0644` | Units hold no secrets; operators read them to see how a strategy runs. |

- A `runtime.json` must not hold secrets, which is what lets it be `0640`.
  Keys and RPC credentials go in `secrets.env` only; see
  [Secrets](live-strategies.md#secrets).
- Files a strategy process built before group read was added left at `0600` stay that way.
  Fix them once, as root or `algo`:
  `chmod g+r /data/post_trade/<strategy name>/*`.

## Strategy Units

Strategy units are written by hand, one per strategy, named
`algo-mm-strategy-<name>-<id>.service`. The generated bundle does not write
them. Start from this:

```ini
[Unit]
Description=Strategy <id>: <what it quotes>
Wants=network-online.target nats-server.service
After=network-online.target nats-server.service

[Service]
Type=simple
User=algo
Group=algo
UMask=0077
WorkingDirectory=/srv/algo-mm
ExecStart=/srv/algo-mm/target/release/algo_mm_bot \
  --config /data/runtime/<strategy>/<id>/runtime.json \
  --strategy /data/runtime/<strategy>/<id>/strategy.json \
  --secrets-env /data/runtime/<strategy>/<id>/secrets.env \
  --prod-strategy-id <id> --live --nats-url nats://127.0.0.1:4222
Restart=no
KillSignal=SIGINT
TimeoutStopSec=60

[Install]
WantedBy=multi-user.target
```

- `User` and `Group` are the service user, so the strategy reads its
  `0600` secrets and writes its records as `algo`.
- `UMask=0077` keeps anything else the process creates private. Do not loosen
  it to make records readable; the strategy process already grants group read on its
  output files, and a looser umask would apply to everything it creates.
- `systemctl stop` starts the strategy process's
  [graceful shutdown](../architecture/prod-strategy-architecture.md#graceful-shutdown),
  which cancels open orders. SIGTERM would too; `KillSignal=SIGINT` just
  matches a Ctrl-C by hand.
- Keep `TimeoutStopSec` well above the venue's shutdown grace, or systemd
  kills the strategy process mid-cancel and leaves orders on the book. Grace is 5s on
  KURU2 and `shutdown_grace_secs` elsewhere (default 30s on Crystal and Perpl,
  10s on HelloTrade and Hyperliquid; see [Live Venues](live-venues/README.md)).
  `60` covers every default; raise it with `shutdown_grace_secs`.
- `Restart=no`: a strategy that exits stays down until an operator looks at
  why, rather than restarting into the same failure with orders at stake.
- Install it `0644 root:root`:
  `install -m 0644 -o root -g root <unit> /etc/systemd/system/`, then
  `systemctl daemon-reload`. The CPU-weight drop-in applies to it by name; see
  [CPU weights](deployment.md#cpu-weights).

## Editing A Strategy's Files

Edit as root, and write each file with the owner and mode in the table, so an
edit never leaves a file the strategy process cannot read or the group cannot review:

```sh
dir=/data/runtime/<strategy>/<id>
cp -p "$dir/strategy.json" "$dir/strategy.json.bak-$(date -u +%Y%m%dT%H%M%SZ)"
install -o algo -g algo -m 0640 strategy.json "$dir/strategy.json"
install -o algo -g algo -m 0600 secrets.env "$dir/secrets.env"   # secrets only
```

- `cp -p` keeps the backup's owner and mode. An editor that writes a new file,
  or a plain `cp` as root, leaves it `root`-owned or with root's umask.
- Version the configs in the team repo; see
  [Tracking Production Strategies](strategy-repo.md).

## Checking A Host

```sh
id <operator>                                  # lists the algo group
stat -c '%A %U:%G %n' /data/runtime/*/ /data/runtime/*/*/* /data/post_trade/*/*
grep -L '^UMask=0077' /etc/systemd/system/algo-mm-strategy-*.service
```

Anything owned by `root` under a strategy directory, a `secrets.env` that is
not `-rw-------`, a config or record the group cannot read, or a strategy unit
the last command lists, is a deviation from the tables above.
