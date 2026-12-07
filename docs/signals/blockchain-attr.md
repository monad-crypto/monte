# BlockchainAttr

Exposes blockchain metadata carried by an on-chain instrument's feed.

- **Feed subscription:** book updates for `instrument`
- **Impulse:** no

## Parameters

| Parameter | Type | Default | Constraints |
| --- | --- | --- | --- |
| `instrument` | `str` | required | Canonical instrument ID |
| `attr` | `str` | required | `"BlockNumber"`, `"TransactionIndex"`, `"LogIndex"`, or `"TransactionHash"` |

## Behavior And Validity

- Subscribes to book updates for `instrument` and emits the selected blockchain
  attribute carried by the feed:
  - `BlockNumber`: block number (integer).
  - `TransactionIndex`: transaction index within the block (integer).
  - `LogIndex`: log index within the block (integer).
  - `TransactionHash`: transaction hash (text).
- Starts invalid until a book update carrying the requested attribute arrives.
- **Invalid when:** the feed does not currently have that attribute (for
  example, on off-chain venues or before on-chain metadata is present).

## Python Usage

```python
from algo_trading.signals import BlockchainAttr

block_num = BlockchainAttr("KURU2.MONUSDC", attr="BlockNumber")
tx_hash = BlockchainAttr("KURU2.MONUSDC", attr="TransactionHash")
```

## Related Signals

- [`MarketDataCounter`](market-data-counter.md): counts packets or updates for
  an instrument.
- [`Now`](now.md): timestamp of the packet or clock event being applied.
