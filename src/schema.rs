//! Arrow schema definitions for market data storage.
//!
//! Defines schemas for LOB snapshots, trades, and OFI metrics.

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use std::sync::Arc;

/// Create Arrow schema for LOB snapshots.
/// 
/// Schema includes:
/// - timestamp_us: Microsecond timestamp
/// - symbol: Token ID (up_token or down_token)
/// - bid_prices/bid_quantities: Lists of price levels
/// - ask_prices/ask_quantities: Lists of price levels
/// - bid_count/ask_count: Number of levels
pub fn lob_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp_us",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("symbol", DataType::Utf8, false),
        Field::new(
            "bid_prices",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            false,
        ),
        Field::new(
            "bid_quantities",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            false,
        ),
        Field::new(
            "ask_prices",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            false,
        ),
        Field::new(
            "ask_quantities",
            DataType::List(Arc::new(Field::new("item", DataType::Float64, true))),
            false,
        ),
        Field::new("bid_count", DataType::UInt32, false),
        Field::new("ask_count", DataType::UInt32, false),
    ]))
}

/// Create Arrow schema for trades.
///
/// Schema includes:
/// - timestamp_us: Microsecond timestamp when trade was received
/// - symbol: Token ID
/// - price: Trade price
/// - quantity: Trade quantity (if available, else 0)
/// - side: BUY or SELL
/// - trade_id: Unique trade identifier
/// - hash: Optional transaction hash
pub fn trade_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "timestamp_us",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("price", DataType::Float64, false),
        Field::new("quantity", DataType::Float64, false),
        Field::new("side", DataType::Utf8, false),
        Field::new("trade_id", DataType::UInt64, false),
        Field::new("hash", DataType::Utf8, true),
    ]))
}

/// Create Arrow schema for OFI (Order Flow Imbalance) metrics.
///
/// Schema includes:
/// - window_start_us/window_end_us: Time window boundaries
/// - symbol: Token ID
/// - buy_count/sell_count: Number of trades
/// - buy_volume/sell_volume: Volume traded
/// - ofi: Order flow imbalance metric
pub fn ofi_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "window_start_us",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new(
            "window_end_us",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("buy_count", DataType::UInt32, false),
        Field::new("sell_count", DataType::UInt32, false),
        Field::new("buy_volume", DataType::Float64, false),
        Field::new("sell_volume", DataType::Float64, false),
        Field::new("ofi", DataType::Float64, false),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lob_schema_fields() {
        let schema = lob_schema();
        assert_eq!(schema.fields().len(), 8);
        assert!(schema.field_with_name("timestamp_us").is_ok());
        assert!(schema.field_with_name("symbol").is_ok());
        assert!(schema.field_with_name("bid_prices").is_ok());
        assert!(schema.field_with_name("ask_prices").is_ok());
    }

    #[test]
    fn test_trade_schema_fields() {
        let schema = trade_schema();
        assert_eq!(schema.fields().len(), 7);
        assert!(schema.field_with_name("timestamp_us").is_ok());
        assert!(schema.field_with_name("price").is_ok());
        assert!(schema.field_with_name("side").is_ok());
    }

    #[test]
    fn test_ofi_schema_fields() {
        let schema = ofi_schema();
        assert_eq!(schema.fields().len(), 8);
        assert!(schema.field_with_name("ofi").is_ok());
        assert!(schema.field_with_name("buy_volume").is_ok());
    }
}

