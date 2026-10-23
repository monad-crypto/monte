# Position Model And Objective

The Strategy tracks a position in base units for each traded instrument.
These positions are independent of account token balances.
Use `starting_positions` for instrument-specific initial positions.
The legacy scalar `starting_position` is accepted only when every Actor trades
one instrument.

By default, the Strategy starts flat in every instrument:

```text
Position = 0
```

If the Strategy should consider itself launched with an existing position, the
Strategy JSON can specify:

```text
starting_positions
```

Examples:

- If `starting_positions` is omitted, the Strategy starts flat.
- If `starting_positions = {"KURU.MONUSDC": -50,000}`, the Strategy starts
  short 50,000 MON on `KURU.MONUSDC`.
- If `starting_positions = {"KURU.MONUSDC": 50,000}`, the Strategy starts
  long 50,000 MON on `KURU.MONUSDC`.

The account's actual base inventory is an implementation detail. In practice,
the process must still ensure that the account has enough base tokens to support
spot DEX selling. The Strategy-level risk control is `max_short_position`: the
maximum number of base units the Strategy may be short in any one instrument
after accounting for that instrument position and its working sell orders.

Short exposure is measured per instrument as:

```text
ShortExposure = max(0, WorkingSellQuantity - Position)
```

where `WorkingSellQuantity` is the total base quantity across working sell
orders in that instrument. New sell orders must not cause:

```text
ShortExposure > max_short_position
```

The Strategy's objective is to grow quote asset over time while controlling base
inventory risk. It tries to do this by making positive expected value trades:

- It sells base above fair value.
- It buys base below fair value.
- It skews future orders based on inventory so it is biased toward returning to
  flat.

If the Strategy is long base, it prefers trades that sell base. If the Strategy
is short base, it prefers trades that buy base. The Strategy should not try to
maximize base exposure; base is the risk being managed, and quote is the asset
the Strategy is trying to accumulate.
