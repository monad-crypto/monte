//! Resolving an on-chain recorder's markets from contract views.
//!
//! Each on-chain venue lists its markets in the recorded instruments file by
//! native ID (a market address or market ID) and resolves each one with its
//! resolver in `algo_mm_venues`, which reads contract views through
//! [`RpcViews`]. See `docs/architecture/market-definitions.md`.
//!
//! Following the chain, the views are read at the latest block. A bounded
//! backfill reads them as of the block its range starts at, so a definition
//! describes the state it records from; a market that did not exist yet there
//! (a backfill started before its deployment, as a fresh KURU2 archive must
//! be) is read as of the range's end instead, and one that does not exist by
//! then either is refused.

use crate::evm_rpc::EvmRpcClient;
use algo_mm_venues::evm::hex::hex_data;
use algo_mm_venues::evm::market_definition::ViewCall;
use anyhow::{Context, Result, anyhow, ensure};
use serde_json::{Value as JsonValue, json};
use std::future::Future;

/// Contract views read through the recorder's RPC client at one block.
pub(crate) struct RpcViews {
    rpc: EvmRpcClient,
    block: JsonValue,
}

impl ViewCall for RpcViews {
    async fn call(&self, to: String, data: Vec<u8>) -> Result<Vec<u8>, String> {
        self.rpc
            .eth_call(&to, &hex_data(&data), self.block.clone())
            .await
            .map_err(|error| format!("{error:#}"))
    }
}

/// The block a recorder reads its markets' definitions at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResolveAt {
    /// Following the chain: the latest block.
    Latest,
    /// A bounded backfill of `start..=end`.
    Range { start: u64, end: u64 },
}

impl ResolveAt {
    /// From `START_BLOCK` and `END_BLOCK`, as the on-chain `RunConfig` reads
    /// them: `END_BLOCK` makes the run a bounded backfill.
    pub(crate) fn from_env() -> Result<Self> {
        let block = |name: &str| -> Result<Option<u64>> {
            std::env::var(name)
                .ok()
                .map(|value| {
                    value
                        .trim()
                        .parse()
                        .with_context(|| format!("invalid {name}"))
                })
                .transpose()
        };
        Ok(match (block("START_BLOCK")?, block("END_BLOCK")?) {
            (Some(start), Some(end)) => Self::Range { start, end },
            (None, Some(_)) => anyhow::bail!("START_BLOCK is required with END_BLOCK"),
            _ => Self::Latest,
        })
    }

    fn views(rpc: &EvmRpcClient, block: JsonValue) -> RpcViews {
        RpcViews {
            rpc: rpc.clone(),
            block,
        }
    }

    /// Resolve one market with `resolve`, reading views at this block. `what`
    /// names the market in an error.
    pub(crate) async fn resolve<T, F, Fut>(
        &self,
        rpc: &EvmRpcClient,
        what: &str,
        resolve: F,
    ) -> Result<T>
    where
        F: Fn(RpcViews) -> Fut,
        Fut: Future<Output = Result<T, String>>,
    {
        match *self {
            Self::Latest => resolve(Self::views(rpc, json!("latest")))
                .await
                .map_err(|error| anyhow!(error))
                .with_context(|| format!("failed to resolve {what}")),
            Self::Range { start, end } => {
                let at = |block: u64| Self::views(rpc, json!(format!("0x{block:x}")));
                match resolve(at(start)).await {
                    Ok(resolved) => Ok(resolved),
                    Err(at_start) => resolve(at(end)).await.map_err(|at_end| {
                        anyhow!(
                            "failed to resolve {what} at START_BLOCK {start} ({at_start}) or at \
                             END_BLOCK {end} ({at_end})"
                        )
                    }),
                }
            }
        }
    }
}

/// Each native ID in `entries` once, refusing a repeat. `label` names the
/// venue's identifier in an error, such as `KURU2 market address`.
pub(crate) fn listed_once<T: PartialEq + std::fmt::Debug>(
    label: &str,
    entries: Vec<T>,
) -> Result<Vec<T>> {
    let mut seen: Vec<T> = Vec::with_capacity(entries.len());
    for entry in entries {
        ensure!(!seen.contains(&entry), "{label} {entry:?} is listed twice");
        seen.push(entry);
    }
    Ok(seen)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_env::with_env;

    #[test]
    fn a_bounded_backfill_resolves_at_its_range() {
        for (start, end, expected) in [
            (None, None, Some(ResolveAt::Latest)),
            (Some("10"), None, Some(ResolveAt::Latest)),
            (
                Some("10"),
                Some("20"),
                Some(ResolveAt::Range { start: 10, end: 20 }),
            ),
            (None, Some("20"), None),
        ] {
            with_env(&[("START_BLOCK", start), ("END_BLOCK", end)], || {
                assert_eq!(ResolveAt::from_env().ok(), expected, "{start:?} {end:?}");
            });
        }
    }

    #[test]
    fn a_native_id_is_listed_once() {
        assert_eq!(listed_once("ID", vec![1, 2]).unwrap(), vec![1, 2]);
        let error = listed_once("ID", vec![1, 1]).unwrap_err();
        assert!(error.to_string().contains("listed twice"), "{error}");
    }

    /// A market missing at the range's start is read at its end.
    #[test]
    fn a_market_deployed_inside_the_range_resolves_at_its_end() {
        let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let at = ResolveAt::Range { start: 10, end: 20 };
        let resolved = runtime.block_on(at.resolve(&rpc, "market", |views| async move {
            match views.block.as_str() {
                Some("0xa") => Err("no market".to_owned()),
                Some(block) => Ok(block.to_owned()),
                None => unreachable!(),
            }
        }));
        assert_eq!(resolved.unwrap(), "0x14");
        let error = runtime
            .block_on(at.resolve(&rpc, "market", |_| async {
                Err::<(), _>("no market".to_owned())
            }))
            .unwrap_err();
        assert!(error.to_string().contains("END_BLOCK 20"), "{error}");
    }
}
