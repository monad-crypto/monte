use super::*;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct CheckpointFile {
    pub(super) next_block: Option<u64>,
    pub(super) markets: Vec<PersistedMarketState>,
}

impl CheckpointFile {
    pub(super) fn load(path: &Path) -> Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        serde_json::from_str(&raw).with_context(|| format!("failed to decode {}", path.display()))
    }

    pub(super) fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("failed to create {}", parent.display()))?;
        }
        let tmp = path.with_extension("json.tmp");
        let payload = serde_json::to_vec_pretty(self).context("failed to encode checkpoint")?;
        fs::write(&tmp, payload).with_context(|| format!("failed to write {}", tmp.display()))?;
        fs::rename(&tmp, path)
            .with_context(|| format!("failed to rename {} -> {}", tmp.display(), path.display()))
    }

    pub(super) fn market(&self, market_id: u64) -> Option<&PersistedMarketState> {
        self.markets
            .iter()
            .find(|market| market.market_id == market_id)
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct PersistedMarketState {
    pub(super) market_id: u64,
    pub(super) symbol: String,
    pub(super) last_snapshot_minute_ns: Option<i64>,
    pub(super) next_queue_sequence: Option<u64>,
    pub(super) last_position: Option<PersistedPosition>,
    pub(super) orders: Vec<PersistedOrder>,
    #[serde(default)]
    pub(super) expired_orders: Vec<PersistedExpiredOrder>,
    pub(super) event_file: Option<PersistedOpenFile>,
    pub(super) snapshot_file: Option<PersistedOpenFile>,
}

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct PersistedOpenFile {
    pub(super) window_start_ns: i64,
    pub(super) marker_hex: String,
}

#[derive(Serialize, Deserialize, Clone)]
pub(super) struct PersistedPosition {
    pub(super) block_number: u64,
    pub(super) transaction_index: u64,
    pub(super) log_index: u64,
    pub(super) transaction_hash_hex: String,
    pub(super) block_hash_hex: Option<String>,
}

impl PersistedPosition {
    pub(super) fn from_event(event: &DecodedEvent) -> Self {
        Self {
            block_number: event.block_number,
            transaction_index: event.transaction_index,
            log_index: event.log_index,
            transaction_hash_hex: hash_hex(&event.transaction_hash),
            block_hash_hex: event.block_hash.map(|hash| hash_hex(&hash)),
        }
    }

    pub(super) fn to_position(&self) -> Result<Self> {
        parse_hash32(&self.transaction_hash_hex)?;
        if let Some(hash) = &self.block_hash_hex {
            parse_hash32(hash)?;
        }
        Ok(self.clone())
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct PersistedOrder {
    order_id: u64,
    account_id: u64,
    order_type: String,
    side: String,
    price_raw_decimal: String,
    lot_raw_decimal: String,
    expiry_block: Option<u64>,
    queue_sequence: u64,
    last_block_number: u64,
    last_transaction_hash_hex: String,
    last_log_index: u64,
    last_timestamp_ns: i64,
}

impl PersistedOrder {
    pub(super) fn from_active_order(order: ActiveOrder) -> Self {
        Self {
            order_id: order.order_id,
            account_id: order.account_id,
            order_type: order.order_type.label().to_string(),
            side: side_label(order.side).to_string(),
            price_raw_decimal: order.price_raw.to_str_radix(10),
            lot_raw_decimal: order.lot_raw.to_str_radix(10),
            expiry_block: order.expiry_block,
            queue_sequence: order.queue_sequence,
            last_block_number: order.last_block_number,
            last_transaction_hash_hex: hash_hex(&order.last_transaction_hash),
            last_log_index: order.last_log_index,
            last_timestamp_ns: order.last_timestamp_ns,
        }
    }

    pub(super) fn to_active_order(&self) -> Result<ActiveOrder> {
        Ok(ActiveOrder {
            order_id: self.order_id,
            account_id: self.account_id,
            order_type: parse_order_type(&self.order_type)?,
            side: parse_side(&self.side)?,
            price_raw: parse_decimal_biguint(&self.price_raw_decimal)?,
            lot_raw: parse_decimal_biguint(&self.lot_raw_decimal)?,
            expiry_block: self.expiry_block,
            queue_sequence: self.queue_sequence,
            last_block_number: self.last_block_number,
            last_transaction_hash: parse_hash32(&self.last_transaction_hash_hex)?,
            last_log_index: self.last_log_index,
            last_timestamp_ns: self.last_timestamp_ns,
        })
    }
}

/// A renewal of an expired order arrives as an `OrderChanged` log, which states
/// neither a side nor an order type, and the change request that precedes it has
/// no side of its own. These two attributes are all that must outlive the order
/// so the renewal can be normalized; nothing reads its former price or size.
#[derive(Clone, Copy)]
pub(super) struct ExpiredOrderAttrs {
    pub(super) order_type: OrderType,
    pub(super) side: BookSide,
}

#[derive(Serialize, Deserialize)]
pub(super) struct PersistedExpiredOrder {
    order_id: u64,
    account_id: u64,
    order_type: String,
    side: String,
}

impl PersistedExpiredOrder {
    pub(super) fn new(key: OrderKey, attrs: ExpiredOrderAttrs) -> Self {
        Self {
            order_id: key.order_id,
            account_id: key.account_id,
            order_type: attrs.order_type.label().to_string(),
            side: side_label(attrs.side).to_string(),
        }
    }

    pub(super) fn key(&self) -> (u64, u64) {
        (self.account_id, self.order_id)
    }

    fn to_entry(&self) -> Result<(OrderKey, ExpiredOrderAttrs)> {
        Ok((
            OrderKey::new(self.account_id, self.order_id),
            ExpiredOrderAttrs {
                order_type: parse_order_type(&self.order_type)?,
                side: parse_side(&self.side)?,
            },
        ))
    }
}

fn side_label(side: BookSide) -> &'static str {
    match side {
        BookSide::Buy => "Buy",
        BookSide::Sell => "Sell",
    }
}

fn parse_order_type(label: &str) -> Result<OrderType> {
    Ok(match label {
        "OpenLong" => OrderType::OpenLong,
        "OpenShort" => OrderType::OpenShort,
        "CloseLong" => OrderType::CloseLong,
        "CloseShort" => OrderType::CloseShort,
        "Cancel" => OrderType::Cancel,
        "Unknown" => OrderType::Unknown(u64::MAX),
        other => bail!("invalid persisted Perpl order type {other}"),
    })
}

fn parse_side(label: &str) -> Result<BookSide> {
    Ok(match label {
        "Buy" => BookSide::Buy,
        "Sell" => BookSide::Sell,
        other => bail!("invalid persisted Perpl side {other}"),
    })
}

pub(super) fn restore_expired_orders(
    market: Option<&PersistedMarketState>,
) -> Result<HashMap<OrderKey, ExpiredOrderAttrs>> {
    market
        .into_iter()
        .flat_map(|m| &m.expired_orders)
        .map(PersistedExpiredOrder::to_entry)
        .collect()
}
