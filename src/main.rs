//! Polymarket Data Collector Binary
//!
//! Collects LOB snapshots and trade data from Polymarket WebSocket
//! and stores them in Parquet format.
//!
//! # Usage
//!
//! ```bash
//! # RECOMMENDED: Continuous mode with automatic market rotation
//! cargo run --release
//!
//! # Or explicitly enable continuous mode
//! CONTINUOUS=true cargo run --release
//!
//! # Single market mode (manual tokens, no rotation)
//! UP_TOKEN=<id> DOWN_TOKEN=<id> CONDITION_ID=<id> cargo run --release
//!
//! # With custom data directory
//! DATA_DIR=./market_data cargo run --release
//! ```
//!
//! # Output Structure (Continuous Mode)
//!
//! Data is stored per-market in date-partitioned directories:
//! ```
//! data/
//! ├── sol-updown-15m-1766142000/
//! │   └── 2026/01/16/
//! │       ├── lob_sol-updown-15m-1766142000_1737052800_0.parquet
//! │       └── trades_sol-updown-15m-1766142000_1737052800_0.parquet
//! ├── sol-updown-15m-1766142900/
//! │   └── 2026/01/16/
//! │       ├── lob_sol-updown-15m-1766142900_1737053700_0.parquet
//! │       └── trades_sol-updown-15m-1766142900_1737053700_0.parquet
//! └── ...
//! ```

use polymarket_data_collector::{
    CollectorBuilder, CollectorConfig, ContinuousCollector, TokenConfig,
};
use std::sync::atomic::Ordering;
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize logging
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            "polymarket_data_collector=info,warn".into()
        }))
        .with(tracing_subscriber::fmt::layer())
        .init();

    info!("🚀 Starting Polymarket Data Collector");

    // Load configuration
    let config = CollectorConfig::from_env();
    info!("Configuration loaded:");
    info!("  Data directory: {:?}", config.storage.data_dir);
    info!("  Flush interval: {}s", config.storage.flush_interval_secs);
    info!("  Buffer size: {} records", config.storage.buffer_size);
    info!("  Collect LOB: {}", config.collection.collect_lob);
    info!("  Collect trades: {}", config.collection.collect_trades);

    // Check if manual tokens are specified (single market mode)
    if let (Ok(up), Ok(down), Ok(cond)) = (
        std::env::var("UP_TOKEN"),
        std::env::var("DOWN_TOKEN"),
        std::env::var("CONDITION_ID"),
    ) {
        // Single market mode with manual tokens
        let market_slug = std::env::var("MARKET_SLUG")
            .unwrap_or_else(|_| format!("manual-market-{}", chrono::Utc::now().timestamp()));

        info!("📌 Single market mode (manual tokens):");
        info!("   Condition ID: {}", cond);
        info!("   Up token: {}", up);
        info!("   Down token: {}", down);
        info!("   Market slug: {}", market_slug);

        let token_config = TokenConfig::new(cond, up, down, market_slug);
        let mut collector = CollectorBuilder::new()
            .with_config(config)
            .build_with_tokens(token_config);

        run_single_collector(&mut collector).await
    } else {
        // Continuous mode with automatic market rotation (DEFAULT)
        info!("🔄 Continuous mode with automatic market rotation");
        info!("   Markets will be discovered and rotated every 15 minutes");
        info!("   Each market's data is stored separately");

        let collector = ContinuousCollector::new(config);
        run_continuous_collector(&collector).await
    }
}

/// Run a single market collector.
async fn run_single_collector(
    collector: &mut polymarket_data_collector::DataCollector,
) -> anyhow::Result<()> {
    let shutdown = collector.shutdown_signal();
    let stats = collector.stats();

    // Handle Ctrl+C
    let shutdown_clone = shutdown.clone();
    tokio::spawn(async move {
        if let Err(e) = tokio::signal::ctrl_c().await {
            error!("Failed to listen for ctrl+c: {}", e);
            return;
        }
        info!("⏹️ Shutdown signal received (Ctrl+C)");
        shutdown_clone.store(true, Ordering::Relaxed);
    });

    info!("📊 Data collection starting...");
    info!("Press Ctrl+C to stop gracefully");

    match collector.run().await {
        Ok(()) => {
            info!("✅ Data collector stopped successfully");
            Ok(())
        }
        Err(e) => {
            error!("❌ Data collector error: {}", e);
            stats.log_summary();
            Err(e.into())
        }
    }
}

/// Run continuous collector with market rotation.
async fn run_continuous_collector(collector: &ContinuousCollector) -> anyhow::Result<()> {
    let shutdown = collector.shutdown_signal();
    let stats = collector.stats();

    // Handle Ctrl+C
    let shutdown_clone = shutdown.clone();
    tokio::spawn(async move {
        if let Err(e) = tokio::signal::ctrl_c().await {
            error!("Failed to listen for ctrl+c: {}", e);
            return;
        }
        info!("⏹️ Shutdown signal received (Ctrl+C)");
        shutdown_clone.store(true, Ordering::Relaxed);
    });

    info!("📊 Continuous data collection starting...");
    info!("   Markets will auto-rotate every 15 minutes");
    info!("Press Ctrl+C to stop gracefully");

    match collector.run().await {
        Ok(()) => {
            info!("✅ Continuous collector stopped successfully");
            Ok(())
        }
        Err(e) => {
            error!("❌ Continuous collector error: {}", e);
            stats.log_summary();
            Err(e.into())
        }
    }
}

