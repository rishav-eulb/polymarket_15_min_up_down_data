//! Data collector orchestration.
//!
//! Coordinates WebSocket data reception, buffering, and Parquet writing
//! for both up_token and down_token market data.
//!
//! Supports automatic market rotation for 15-minute markets.

use crate::config::{CollectorConfig, TokenConfig};
use crate::error::{CollectorError, Result};
use crate::market::{discover_sol_market, is_market_expired};
use crate::parquet_writer::{LobRecord, LobWriter, TradeRecord, TradeWriter};
use crate::websocket::{create_ws_client, MarketDataEvent, WsClient};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Collection statistics.
#[derive(Debug, Default)]
pub struct CollectorStats {
    pub lob_snapshots_received: AtomicU64,
    pub trades_received: AtomicU64,
    pub up_token_lobs: AtomicU64,
    pub down_token_lobs: AtomicU64,
    pub up_token_trades: AtomicU64,
    pub down_token_trades: AtomicU64,
    pub files_written: AtomicU64,
    pub markets_processed: AtomicU64,
}

impl CollectorStats {
    pub fn log_summary(&self) {
        info!(
            "📈 Collection stats: Markets={}, LOB={}, Trades={}, Up-LOB={}, Down-LOB={}, Up-Trades={}, Down-Trades={}, Files={}",
            self.markets_processed.load(Ordering::Relaxed),
            self.lob_snapshots_received.load(Ordering::Relaxed),
            self.trades_received.load(Ordering::Relaxed),
            self.up_token_lobs.load(Ordering::Relaxed),
            self.down_token_lobs.load(Ordering::Relaxed),
            self.up_token_trades.load(Ordering::Relaxed),
            self.down_token_trades.load(Ordering::Relaxed),
            self.files_written.load(Ordering::Relaxed),
        );
    }
}

/// Main data collector that orchestrates all components.
pub struct DataCollector {
    config: CollectorConfig,
    token_config: TokenConfig,
    ws_client: Arc<WsClient>,
    rx: mpsc::Receiver<MarketDataEvent>,
    shutdown: Arc<AtomicBool>,
    stats: Arc<CollectorStats>,
}

impl DataCollector {
    /// Create a new data collector.
    pub fn new(config: CollectorConfig, token_config: TokenConfig) -> Self {
        let shutdown = Arc::new(AtomicBool::new(false));
        let (ws_client, rx) = create_ws_client(config.websocket.clone(), Arc::clone(&shutdown));

        Self {
            config,
            token_config,
            ws_client,
            rx,
            shutdown,
            stats: Arc::new(CollectorStats::default()),
        }
    }

    /// Get shutdown signal handle.
    pub fn shutdown_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Get collection statistics.
    pub fn stats(&self) -> Arc<CollectorStats> {
        Arc::clone(&self.stats)
    }

    /// Run the data collector.
    ///
    /// This spawns the WebSocket client and processes incoming data,
    /// writing to Parquet files periodically.
    pub async fn run(&mut self) -> Result<()> {
        info!("Starting data collector for market: {}", self.token_config.market_slug);
        info!("Up token: {}", self.token_config.up_token_id);
        info!("Down token: {}", self.token_config.down_token_id);

        // Create writers for both tokens
        let mut lob_writer = LobWriter::new(
            self.config.storage.clone(),
            self.token_config.market_slug.clone(),
        );
        let mut trade_writer = TradeWriter::new(
            self.config.storage.clone(),
            self.token_config.market_slug.clone(),
        );

        // Token ID lookup
        let up_token = &self.token_config.up_token_id;
        let down_token = &self.token_config.down_token_id;

        // Spawn WebSocket client
        let ws_client = Arc::clone(&self.ws_client);
        let token_ids = self.token_config.all_token_ids();
        let ws_handle = tokio::spawn(async move {
            ws_client.run(token_ids).await
        });

        // Periodic flush timer
        let flush_interval = Duration::from_secs(self.config.storage.flush_interval_secs);
        let mut flush_timer = tokio::time::interval(flush_interval);

        // Stats logging timer
        let stats_interval = Duration::from_secs(self.config.collection.stats_interval_secs);
        let mut stats_timer = tokio::time::interval(stats_interval);

        info!("Data collection started");

        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                info!("Shutdown signal received, stopping collector");
                break;
            }

            tokio::select! {
                // Process incoming market data
                Some(event) = self.rx.recv() => {
                    match event {
                        MarketDataEvent::BookSnapshot { token_id, bids, asks, timestamp_us } => {
                            if self.config.collection.collect_lob {
                                self.stats.lob_snapshots_received.fetch_add(1, Ordering::Relaxed);
                                
                                // Track per-token stats
                                if token_id == *up_token {
                                    self.stats.up_token_lobs.fetch_add(1, Ordering::Relaxed);
                                } else if token_id == *down_token {
                                    self.stats.down_token_lobs.fetch_add(1, Ordering::Relaxed);
                                }

                                let bid_prices: Vec<f64> = bids.iter().map(|(p, _)| *p).collect();
                                let bid_quantities: Vec<f64> = bids.iter().map(|(_, q)| *q).collect();
                                let ask_prices: Vec<f64> = asks.iter().map(|(p, _)| *p).collect();
                                let ask_quantities: Vec<f64> = asks.iter().map(|(_, q)| *q).collect();

                                lob_writer.add(LobRecord {
                                    timestamp_us,
                                    symbol: token_id,
                                    bid_prices,
                                    bid_quantities,
                                    ask_prices,
                                    ask_quantities,
                                });

                                // Auto-flush if buffer is full
                                if lob_writer.should_flush() {
                                    if let Some(_) = lob_writer.flush()? {
                                        self.stats.files_written.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                        MarketDataEvent::Trade { token_id, price, side, timestamp_us } => {
                            if self.config.collection.collect_trades {
                                self.stats.trades_received.fetch_add(1, Ordering::Relaxed);

                                // Track per-token stats
                                if token_id == *up_token {
                                    self.stats.up_token_trades.fetch_add(1, Ordering::Relaxed);
                                } else if token_id == *down_token {
                                    self.stats.down_token_trades.fetch_add(1, Ordering::Relaxed);
                                }

                                trade_writer.add(TradeRecord {
                                    timestamp_us,
                                    symbol: token_id,
                                    price,
                                    quantity: 0.0, // Not available from WS
                                    side,
                                    trade_id: 0, // Will be auto-assigned
                                    hash: None,
                                });

                                // Auto-flush if buffer is full
                                if trade_writer.should_flush() {
                                    if let Some(_) = trade_writer.flush()? {
                                        self.stats.files_written.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                        MarketDataEvent::Connected => {
                            info!("📡 WebSocket connected");
                        }
                        MarketDataEvent::Disconnected => {
                            warn!("📡 WebSocket disconnected");
                        }
                        MarketDataEvent::Reconnecting { attempt, delay_ms } => {
                            warn!("📡 Reconnecting (attempt {}, delay {}ms)", attempt, delay_ms);
                        }
                    }
                }

                // Periodic flush
                _ = flush_timer.tick() => {
                    debug!("Periodic flush triggered (LOB buffer: {}, Trade buffer: {})",
                        lob_writer.buffer_size(), trade_writer.buffer_size());
                    
                    if let Some(_) = lob_writer.flush()? {
                        self.stats.files_written.fetch_add(1, Ordering::Relaxed);
                    }
                    if let Some(_) = trade_writer.flush()? {
                        self.stats.files_written.fetch_add(1, Ordering::Relaxed);
                    }
                }

                // Periodic stats logging
                _ = stats_timer.tick() => {
                    self.stats.log_summary();
                }

                // WebSocket task completed (error or shutdown)
                result = &mut ws_handle => {
                    match result {
                        Ok(Ok(())) => {
                            info!("WebSocket client stopped normally");
                        }
                        Ok(Err(e)) => {
                            error!("WebSocket client error: {}", e);
                        }
                        Err(e) => {
                            error!("WebSocket task panic: {}", e);
                        }
                    }
                    break;
                }
            }
        }

        // Final flush on shutdown
        info!("Performing final flush...");
        if let Some(_) = lob_writer.flush()? {
            self.stats.files_written.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(_) = trade_writer.flush()? {
            self.stats.files_written.fetch_add(1, Ordering::Relaxed);
        }

        self.stats.log_summary();
        info!("Data collector stopped");
        Ok(())
    }
}

/// Builder for creating a DataCollector with market discovery.
pub struct CollectorBuilder {
    config: CollectorConfig,
}

impl CollectorBuilder {
    /// Create a new collector builder with default config.
    pub fn new() -> Self {
        Self {
            config: CollectorConfig::default(),
        }
    }

    /// Set custom configuration.
    pub fn with_config(mut self, config: CollectorConfig) -> Self {
        self.config = config;
        self
    }

    /// Build collector with manual token configuration.
    pub fn build_with_tokens(self, token_config: TokenConfig) -> DataCollector {
        DataCollector::new(self.config, token_config)
    }

    /// Build collector by discovering the next SOL market.
    ///
    /// This uses the Polymarket API to find the current or next
    /// SOL 15-minute up/down market.
    pub async fn build_with_discovery(self) -> Result<DataCollector> {
        let token_config = discover_sol_market().await?;
        Ok(DataCollector::new(self.config, token_config))
    }
}

impl Default for CollectorBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Per-market writers that manage data for a specific 15-minute window.
struct MarketWriters {
    market_slug: String,
    up_token_id: String,
    down_token_id: String,
    lob_writer: LobWriter,
    trade_writer: TradeWriter,
}

impl MarketWriters {
    fn new(config: &StorageConfig, token_config: &TokenConfig) -> Self {
        Self {
            market_slug: token_config.market_slug.clone(),
            up_token_id: token_config.up_token_id.clone(),
            down_token_id: token_config.down_token_id.clone(),
            lob_writer: LobWriter::new(config.clone(), token_config.market_slug.clone()),
            trade_writer: TradeWriter::new(config.clone(), token_config.market_slug.clone()),
        }
    }

    fn is_token_for_market(&self, token_id: &str) -> bool {
        token_id == self.up_token_id || token_id == self.down_token_id
    }

    fn flush(&mut self) -> Result<u32> {
        let mut files_written = 0;
        if self.lob_writer.flush()?.is_some() {
            files_written += 1;
        }
        if self.trade_writer.flush()?.is_some() {
            files_written += 1;
        }
        Ok(files_written)
    }
}

use crate::config::StorageConfig;

/// Continuous data collector with automatic market rotation.
///
/// This collector automatically discovers new markets every 15 minutes
/// and maintains separate data files for each market window.
pub struct ContinuousCollector {
    config: CollectorConfig,
    shutdown: Arc<AtomicBool>,
    stats: Arc<CollectorStats>,
}

impl ContinuousCollector {
    /// Create a new continuous collector.
    pub fn new(config: CollectorConfig) -> Self {
        Self {
            config,
            shutdown: Arc::new(AtomicBool::new(false)),
            stats: Arc::new(CollectorStats::default()),
        }
    }

    /// Get shutdown signal handle.
    pub fn shutdown_signal(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Get collection statistics.
    pub fn stats(&self) -> Arc<CollectorStats> {
        Arc::clone(&self.stats)
    }

    /// Run continuous collection with automatic market rotation.
    ///
    /// This will:
    /// 1. Discover the current/next market
    /// 2. Collect data until market expires
    /// 3. Flush data and rotate to next market
    /// 4. Repeat indefinitely until shutdown
    pub async fn run(&self) -> Result<()> {
        info!("🔄 Starting continuous collector with market rotation");

        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                info!("Shutdown signal received");
                break;
            }

            // Discover next market
            info!("🔍 Discovering next SOL 15-minute market...");
            let token_config = match discover_sol_market().await {
                Ok(tc) => tc,
                Err(e) => {
                    warn!("Failed to discover market: {}. Retrying in 30s...", e);
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    continue;
                }
            };

            info!("📊 Found market: {}", token_config.market_slug);
            info!("   Up token: {}", token_config.up_token_id);
            info!("   Down token: {}", token_config.down_token_id);

            // Collect data for this market
            self.stats.markets_processed.fetch_add(1, Ordering::Relaxed);
            match self.collect_single_market(&token_config).await {
                Ok(()) => {
                    info!("✅ Market {} collection completed", token_config.market_slug);
                }
                Err(e) => {
                    error!("❌ Market {} collection error: {}", token_config.market_slug, e);
                }
            }

            // Brief pause before discovering next market
            if !self.shutdown.load(Ordering::Relaxed) {
                info!("⏳ Waiting for next market window...");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }

        self.stats.log_summary();
        info!("Continuous collector stopped");
        Ok(())
    }

    /// Collect data for a single market until it expires.
    async fn collect_single_market(&self, token_config: &TokenConfig) -> Result<()> {
        // Create WebSocket client
        let (ws_client, mut rx) = create_ws_client(
            self.config.websocket.clone(),
            Arc::clone(&self.shutdown),
        );

        // Create market-specific writers
        let mut writers = MarketWriters::new(&self.config.storage, token_config);

        // Spawn WebSocket client
        let ws_handle = {
            let ws_client = Arc::clone(&ws_client);
            let token_ids = token_config.all_token_ids();
            tokio::spawn(async move { ws_client.run(token_ids).await })
        };

        // Timers
        let flush_interval = Duration::from_secs(self.config.storage.flush_interval_secs);
        let mut flush_timer = tokio::time::interval(flush_interval);

        let stats_interval = Duration::from_secs(self.config.collection.stats_interval_secs);
        let mut stats_timer = tokio::time::interval(stats_interval);

        // Market expiry check interval (every 10 seconds)
        let mut expiry_timer = tokio::time::interval(Duration::from_secs(10));

        loop {
            if self.shutdown.load(Ordering::Relaxed) {
                break;
            }

            tokio::select! {
                // Check market expiry
                _ = expiry_timer.tick() => {
                    if is_market_expired(&token_config.market_slug) {
                        info!("⏰ Market {} has expired, rotating...", token_config.market_slug);
                        break;
                    }
                }

                // Process market data
                Some(event) = rx.recv() => {
                    match event {
                        MarketDataEvent::BookSnapshot { token_id, bids, asks, timestamp_us } => {
                            if self.config.collection.collect_lob && writers.is_token_for_market(&token_id) {
                                self.stats.lob_snapshots_received.fetch_add(1, Ordering::Relaxed);

                                if token_id == writers.up_token_id {
                                    self.stats.up_token_lobs.fetch_add(1, Ordering::Relaxed);
                                } else {
                                    self.stats.down_token_lobs.fetch_add(1, Ordering::Relaxed);
                                }

                                let bid_prices: Vec<f64> = bids.iter().map(|(p, _)| *p).collect();
                                let bid_quantities: Vec<f64> = bids.iter().map(|(_, q)| *q).collect();
                                let ask_prices: Vec<f64> = asks.iter().map(|(p, _)| *p).collect();
                                let ask_quantities: Vec<f64> = asks.iter().map(|(_, q)| *q).collect();

                                writers.lob_writer.add(LobRecord {
                                    timestamp_us,
                                    symbol: token_id,
                                    bid_prices,
                                    bid_quantities,
                                    ask_prices,
                                    ask_quantities,
                                });

                                if writers.lob_writer.should_flush() {
                                    if writers.lob_writer.flush()?.is_some() {
                                        self.stats.files_written.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                        MarketDataEvent::Trade { token_id, price, side, timestamp_us } => {
                            if self.config.collection.collect_trades && writers.is_token_for_market(&token_id) {
                                self.stats.trades_received.fetch_add(1, Ordering::Relaxed);

                                if token_id == writers.up_token_id {
                                    self.stats.up_token_trades.fetch_add(1, Ordering::Relaxed);
                                } else {
                                    self.stats.down_token_trades.fetch_add(1, Ordering::Relaxed);
                                }

                                writers.trade_writer.add(TradeRecord {
                                    timestamp_us,
                                    symbol: token_id,
                                    price,
                                    quantity: 0.0,
                                    side,
                                    trade_id: 0,
                                    hash: None,
                                });

                                if writers.trade_writer.should_flush() {
                                    if writers.trade_writer.flush()?.is_some() {
                                        self.stats.files_written.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                            }
                        }
                        MarketDataEvent::Connected => {
                            info!("📡 WebSocket connected for {}", token_config.market_slug);
                        }
                        MarketDataEvent::Disconnected => {
                            warn!("📡 WebSocket disconnected");
                        }
                        MarketDataEvent::Reconnecting { attempt, delay_ms } => {
                            warn!("📡 Reconnecting (attempt {}, delay {}ms)", attempt, delay_ms);
                        }
                    }
                }

                // Periodic flush
                _ = flush_timer.tick() => {
                    let files = writers.flush()?;
                    self.stats.files_written.fetch_add(files as u64, Ordering::Relaxed);
                }

                // Stats logging
                _ = stats_timer.tick() => {
                    self.stats.log_summary();
                }

                // WebSocket task completed
                result = &mut ws_handle => {
                    match result {
                        Ok(Ok(())) => info!("WebSocket stopped normally"),
                        Ok(Err(e)) => error!("WebSocket error: {}", e),
                        Err(e) => error!("WebSocket task panic: {}", e),
                    }
                    break;
                }
            }
        }

        // Final flush for this market
        info!("💾 Final flush for market {}", token_config.market_slug);
        let files = writers.flush()?;
        self.stats.files_written.fetch_add(files as u64, Ordering::Relaxed);

        Ok(())
    }
}

