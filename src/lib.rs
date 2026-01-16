//! Polymarket Data Collector
//!
//! A modular data collection system for capturing LOB snapshots and trade data
//! from Polymarket's WebSocket API and storing them in Parquet format.
//!
//! # Features
//!
//! - **Real-time WebSocket data streaming** with automatic reconnection
//! - **Buffered Parquet writing** for LOB snapshots and trades
//! - **Support for both UP and DOWN tokens** in a market
//! - **Date-partitioned storage** for easy data management
//! - **Configurable compression and buffer sizes**
//! - **Market discovery** for SOL 15-minute markets
//!
//! # Example Usage
//!
//! ```rust,ignore
//! use polymarket_data_collector::{CollectorBuilder, CollectorConfig};
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     // Auto-discover current SOL market
//!     let mut collector = CollectorBuilder::new()
//!         .build_with_discovery()
//!         .await?;
//!
//!     // Run collector
//!     collector.run().await?;
//!     Ok(())
//! }
//! ```
//!
//! # Data Schemas
//!
//! ## LOB Snapshots
//! - `timestamp_us`: Microsecond timestamp
//! - `symbol`: Token ID (up or down)
//! - `bid_prices`, `bid_quantities`: Lists of bid levels
//! - `ask_prices`, `ask_quantities`: Lists of ask levels
//! - `bid_count`, `ask_count`: Number of levels
//!
//! ## Trades
//! - `timestamp_us`: Microsecond timestamp
//! - `symbol`: Token ID
//! - `price`: Trade price
//! - `quantity`: Trade quantity
//! - `side`: BUY or SELL
//! - `trade_id`: Unique identifier
//! - `hash`: Optional transaction hash

pub mod collector;
pub mod config;
pub mod error;
pub mod market;
pub mod parquet_writer;
pub mod schema;
pub mod websocket;

// Re-exports for convenience
pub use collector::{CollectorBuilder, CollectorStats, ContinuousCollector, DataCollector};
pub use config::{CollectorConfig, CollectionConfig, StorageConfig, TokenConfig, WebSocketConfig};
pub use error::{CollectorError, Result};
pub use market::{discover_sol_market, is_market_expired};
pub use parquet_writer::{LobRecord, LobWriter, TradeRecord, TradeWriter};
pub use schema::{lob_schema, ofi_schema, trade_schema};
pub use websocket::{MarketDataEvent, WsClient};

