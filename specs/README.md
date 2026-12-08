# Formal Specifications (`specs/`)

This directory contains TLA+ models for Monte's highest-risk stateful protocols,
checked exhaustively by the TLC model checker in
[`.github/workflows/formal-verification.yml`](../.github/workflows/formal-verification.yml).

## Models

| Spec | Config | Safety & Liveness Properties |
|---|---|---|
| [`strategy_modes.tla`](strategy_modes.tla) | [`strategy_modes.cfg`](strategy_modes.cfg) | `StoppedIsAbsorbing`, `NoRiskIncreasingInRestrictedModes`, `SweepOnlyAfterZeroResting`, `CancelOnlyDrainsOrders`, `StoppedCompletesSweep` |
| [`evm_nonce_sweep.tla`](evm_nonce_sweep.tla) | [`evm_nonce_sweep.cfg`](evm_nonce_sweep.cfg) | `NoUnconfirmedOrLivePlaceAfterSweep`, `UnusedAboveNextNonce`, `SweepAlwaysTerminates` |

## Running TLC Locally

Requires Java 17+ and `tla2tools.jar`:

```bash
curl -fsSL -o /tmp/tla2tools.jar \
  https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar

java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC \
  -deadlock -metadir /tmp/tlc-strategy \
  -config specs/strategy_modes.cfg specs/strategy_modes.tla

java -XX:+UseParallelGC -cp /tmp/tla2tools.jar tlc2.TLC \
  -deadlock -metadir /tmp/tlc-evm \
  -config specs/evm_nonce_sweep.cfg specs/evm_nonce_sweep.tla
```

Note: `-deadlock` is passed because both models have intentional terminal states
(`sweep_done = TRUE` / `phase = "Done"`).
