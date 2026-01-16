//! Configuration for the data collector.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Main configuration for the data collector.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectorConfig {
    /// WebSocket configuration
    pub websocket: WebSocketConfig,
    /// Storage configuration
    pub storage: StorageConfig,
    /// Collection settings
    pub collection: CollectionConfig,
}

impl Default for CollectorConfig {
    fn default() -> Self {
        Self {
            websocket: WebSocketConfig::default(),
            storage: StorageConfig::default(),
            collection: CollectionConfig::default(),
        }
    }
}

impl CollectorConfig {
    /// Load configuration from environment variables with defaults.
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(v) = std::env::var("WS_URL") {
            config.websocket.url = v;
        }
        if let Ok(v) = std::env::var("DATA_DIR") {
            config.storage.data_dir = PathBuf::from(v);
        }
        if let Ok(v) = std::env::var("FLUSH_INTERVAL_SECS") {
            config.storage.flush_interval_secs = v.parse().unwrap_or(60);
        }
        if let Ok(v) = std::env::var("MAX_RECONNECT_ATTEMPTS") {
            config.websocket.max_reconnect_attempts = v.parse().unwrap_or(100);
        }
        if let Ok(v) = std::env::var("RECONNECT_DELAY_MS") {
            config.websocket.reconnect_delay_ms = v.parse().unwrap_or(1000);
        }

        config
    }
}

/// WebSocket connection configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketConfig {
    /// WebSocket endpoint URL
    pub url: String,
    /// Maximum reconnection attempts (0 = infinite)
    pub max_reconnect_attempts: u32,
    /// Base reconnection delay in milliseconds
    pub reconnect_delay_ms: u64,
    /// Maximum reconnection delay in milliseconds (for exponential backoff)
    pub max_reconnect_delay_ms: u64,
    /// Heartbeat/ping interval in seconds
    pub heartbeat_interval_secs: u64,
    /// Connection timeout in seconds
    pub connection_timeout_secs: u64,
    /// Enable exponential backoff for reconnection
    pub exponential_backoff: bool,
}

impl Default for WebSocketConfig {
    fn default() -> Self {
        Self {
            url: "wss://ws-subscriptions-clob.polymarket.com/ws/market".to_string(),
            max_reconnect_attempts: 0, // 0 = infinite retries
            reconnect_delay_ms: 1000,
            max_reconnect_delay_ms: 30000, // Max 30 seconds
            heartbeat_interval_secs: 30,
            connection_timeout_secs: 10,
            exponential_backoff: true,
        }
    }
}

/// Storage configuration for Parquet files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    /// Base directory for data storage
    pub data_dir: PathBuf,
    /// Flush interval in seconds (write buffers to disk)
    pub flush_interval_secs: u64,
    /// Buffer size before auto-flush (number of records)
    pub buffer_size: usize,
    /// Create date-partitioned directories
    pub date_partitioned: bool,
    /// Parquet compression codec
    pub compression: CompressionType,
    /// Row group size for Parquet files
    pub row_group_size: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("./data"),
            flush_interval_secs: 60,
            buffer_size: 10000,
            date_partitioned: true,
            compression: CompressionType::Zstd,
            row_group_size: 5000,
        }
    }
}

/// Parquet compression options.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, Default)]
pub enum CompressionType {
    None,
    Snappy,
    #[default]
    Zstd,
    Lz4,
    Gzip,
}

impl From<CompressionType> for parquet::basic::Compression {
    fn from(ct: CompressionType) -> Self {
        match ct {
            CompressionType::None => parquet::basic::Compression::UNCOMPRESSED,
            CompressionType::Snappy => parquet::basic::Compression::SNAPPY,
            CompressionType::Zstd => parquet::basic::Compression::ZSTD(Default::default()),
            CompressionType::Lz4 => parquet::basic::Compression::LZ4,
            CompressionType::Gzip => parquet::basic::Compression::GZIP(Default::default()),
        }
    }
}

/// Collection settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollectionConfig {
    /// Collect LOB snapshots
    pub collect_lob: bool,
    /// Collect trade data
    pub collect_trades: bool,
    /// Collect OFI metrics
    pub collect_ofi: bool,
    /// OFI window size in milliseconds
    pub ofi_window_ms: u64,
    /// Log statistics interval in seconds
    pub stats_interval_secs: u64,
}

impl Default for CollectionConfig {
    fn default() -> Self {
        Self {
            collect_lob: true,
            collect_trades: true,
            collect_ofi: true,
            ofi_window_ms: 1000, // 1 second windows
            stats_interval_secs: 60,
        }
    }
}

/// Token configuration for a market.
#[derive(Debug, Clone)]
pub struct TokenConfig {
    /// Market condition ID
    pub condition_id: String,
    /// Up token ID
    pub up_token_id: String,
    /// Down token ID
    pub down_token_id: String,
    /// Market slug (e.g., "sol-updown-15m-1766142000")
    pub market_slug: String,
}

impl TokenConfig {
    pub fn new(
        condition_id: String,
        up_token_id: String,
        down_token_id: String,
        market_slug: String,
    ) -> Self {
        Self {
            condition_id,
            up_token_id,
            down_token_id,
            market_slug,
        }
    }

    /// Get all token IDs for subscription
    pub fn all_token_ids(&self) -> Vec<String> {
        vec![self.up_token_id.clone(), self.down_token_id.clone()]
    }
}

