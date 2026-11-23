//! The one piece of writer state the archive cannot rebuild.
//!
//! A change request names an order that may have expired long ago and carries
//! neither a side nor an order type of its own, so recording has to remember
//! both to interpret it. Nothing downstream needs them: by the time a row is
//! written the side and type are recorded in it, so the archive and its
//! snapshots are complete without this file.
//!
//! The book itself is not kept here; that is rebuilt from the newest snapshot.
//! Entries are only dropped when the order is placed or cancelled again, so
//! this is a long-lived record rather than a recent-history cache.
use super::*;
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::{Path, PathBuf};

pub(super) fn path(root: &Path) -> PathBuf {
    root.join(PERPL_DATA_DIR_NAME)
        .join("checkpoint")
        .join("expired_orders.json")
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Stored {
    markets: Vec<Market>,
}

#[derive(Serialize, Deserialize)]
struct Market {
    market_id: u64,
    orders: Vec<Entry>,
}

/// Flat and string-keyed, so the book's own types need no serde.
#[derive(Serialize, Deserialize)]
struct Entry {
    account_id: u64,
    order_id: u64,
    order_type: String,
    side: String,
}

fn order_type_label(order_type: OrderType) -> &'static str {
    match order_type {
        OrderType::OpenLong => "OpenLong",
        OrderType::OpenShort => "OpenShort",
        OrderType::CloseLong => "CloseLong",
        OrderType::CloseShort => "CloseShort",
        OrderType::Cancel => "Cancel",
        OrderType::IncreasePositionCollateral => "IncreasePositionCollateral",
        OrderType::Change => "Change",
        OrderType::Unknown(_) => "Unknown",
    }
}

fn parse_order_type(label: &str) -> Result<OrderType> {
    Ok(match label {
        "OpenLong" => OrderType::OpenLong,
        "OpenShort" => OrderType::OpenShort,
        "CloseLong" => OrderType::CloseLong,
        "CloseShort" => OrderType::CloseShort,
        "Cancel" => OrderType::Cancel,
        "IncreasePositionCollateral" => OrderType::IncreasePositionCollateral,
        "Change" => OrderType::Change,
        other => bail!("unknown persisted order type {other}"),
    })
}

fn parse_side(label: &str) -> Result<BookSide> {
    Ok(match label {
        "Buy" => BookSide::Buy,
        "Sell" => BookSide::Sell,
        other => bail!("unknown persisted side {other}"),
    })
}

/// Fold the remembered attributes into `state`, which otherwise holds only the
/// book recovered from the archive. Missing file means nothing to remember.
pub(super) fn load_into(root: &Path, state: &mut PerplState) -> Result<()> {
    let path = path(root);
    if !path.exists() {
        return Ok(());
    }
    let raw = fs::read(&path).with_context(|| format!("failed to read {}", path.display()))?;
    let file: Stored = serde_json::from_slice(&raw)
        .with_context(|| format!("failed to decode {}", path.display()))?;
    for market in file.markets {
        let Some(book) = state
            .markets
            .iter_mut()
            .find(|book| book.market_id == market.market_id)
        else {
            continue;
        };
        for entry in market.orders {
            book.expired_orders.insert(
                OrderKey::new(entry.account_id, entry.order_id),
                ExpiredOrderAttrs {
                    order_type: parse_order_type(&entry.order_type)?,
                    side: parse_side(&entry.side)?,
                },
            );
        }
    }
    Ok(())
}

/// Replace the file with what `state` remembers now.
#[cfg(test)]
pub(super) fn save(root: &Path, state: &PerplState) -> Result<()> {
    write(&path(root), &stored(state))
}

/// What [`save`] writes for `state`, to write later with [`write`].
pub(super) fn stored(state: &PerplState) -> Stored {
    Stored {
        markets: state
            .markets
            .iter()
            .map(|book| {
                let mut orders: Vec<Entry> = book
                    .expired_orders
                    .iter()
                    .map(|(key, attrs)| Entry {
                        account_id: key.account_id,
                        order_id: key.order_id,
                        order_type: order_type_label(attrs.order_type).to_string(),
                        side: match attrs.side {
                            BookSide::Buy => "Buy",
                            BookSide::Sell => "Sell",
                        }
                        .to_string(),
                    })
                    .collect();
                orders.sort_by_key(|entry| (entry.account_id, entry.order_id));
                Market {
                    market_id: book.market_id,
                    orders,
                }
            })
            .collect(),
    }
}

/// Replace the file at `path` with `file`.
pub(super) fn write(path: &Path, file: &Stored) -> Result<()> {
    let dir = path
        .parent()
        .context("expired orders path has no directory")?;
    fs::create_dir_all(dir)?;
    let tmp = path.with_extension("json.tmp");
    let mut handle = fs::File::create(&tmp)?;
    handle.write_all(&serde_json::to_vec(file)?)?;
    handle.sync_all()?;
    fs::rename(&tmp, path).with_context(|| format!("failed to replace {}", path.display()))
}
