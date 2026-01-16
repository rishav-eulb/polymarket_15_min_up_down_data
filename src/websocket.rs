//! WebSocket client with automatic reconnection.
//!
//! Provides a resilient WebSocket client that automatically reconnects
//! on disconnection with exponential backoff.

use crate::config::WebSocketConfig;
use crate::error::{CollectorError, Result};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

/// WebSocket message types from Polymarket.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type")]
pub enum WsMessage {
    #[serde(rename = "book")]
    Book(BookUpdate),
    #[serde(rename = "price_change")]
    PriceChange(PriceChangeUpdate),
    #[serde(rename = "last_trade_price")]
    LastTradePrice(LastTradePriceUpdate),
    #[serde(rename = "tick_size_change")]
    TickSizeChange(TickSizeChangeUpdate),
    #[serde(other)]
    Unknown,
}

/// Order book update message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookUpdate {
    pub asset_id: String,
    pub market: String,
    pub timestamp: String,
    #[serde(default)]
    pub bids: Vec<BookLevel>,
    #[serde(default)]
    pub asks: Vec<BookLevel>,
    #[serde(default)]
    pub hash: Option<String>,
}

/// Single price level from WebSocket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BookLevel {
    pub price: String,
    pub size: String,
}

impl BookLevel {
    /// Parse price as f64.
    pub fn price_f64(&self) -> Option<f64> {
        fast_float2::parse::<f64, _>(&self.price).ok()
    }

    /// Parse size as f64.
    pub fn size_f64(&self) -> Option<f64> {
        fast_float2::parse::<f64, _>(&self.size).ok()
    }
}

/// Price change notification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriceChangeUpdate {
    pub asset_id: String,
    pub market: String,
    pub price: String,
    pub side: String,
}

/// Last trade price update.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LastTradePriceUpdate {
    pub asset_id: String,
    pub market: String,
    pub price: String,
    pub side: String,
}

/// Tick size change notification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TickSizeChangeUpdate {
    pub asset_id: String,
    pub old_tick_size: String,
    pub new_tick_size: String,
}

/// Subscription request.
#[derive(Debug, Clone, Serialize)]
struct SubscribeRequest {
    #[serde(rename = "type")]
    msg_type: String,
    assets_ids: Vec<String>,
}

/// Market data event sent to consumers.
#[derive(Debug, Clone)]
pub enum MarketDataEvent {
    /// Full order book snapshot
    BookSnapshot {
        token_id: String,
        bids: Vec<(f64, f64)>, // (price, size)
        asks: Vec<(f64, f64)>,
        timestamp_us: i64,
    },
    /// Trade notification
    Trade {
        token_id: String,
        price: f64,
        side: String,
        timestamp_us: i64,
    },
    /// Connection status events
    Connected,
    Disconnected,
    Reconnecting { attempt: u32, delay_ms: u64 },
}

/// Connection statistics.
#[derive(Debug, Default)]
pub struct ConnectionStats {
    pub messages_received: AtomicU64,
    pub reconnect_count: AtomicU64,
    pub last_message_time_us: AtomicU64,
}

/// WebSocket client with automatic reconnection.
pub struct WsClient {
    config: WebSocketConfig,
    tx: mpsc::Sender<MarketDataEvent>,
    stats: Arc<ConnectionStats>,
    shutdown: Arc<AtomicBool>,
}

impl WsClient {
    /// Create a new WebSocket client.
    pub fn new(
        config: WebSocketConfig,
        tx: mpsc::Sender<MarketDataEvent>,
        shutdown: Arc<AtomicBool>,
    ) -> Self {
        Self {
            config,
            tx,
            stats: Arc::new(ConnectionStats::default()),
            shutdown,
        }
    }

    /// Get connection statistics.
    pub fn stats(&self) -> Arc<ConnectionStats> {
        Arc::clone(&self.stats)
    }

    /// Run the WebSocket client with automatic reconnection.
    ///
    /// This method will continuously attempt to maintain a connection,
    /// reconnecting automatically on disconnection with exponential backoff.
    pub async fn run(&self, token_ids: Vec<String>) -> Result<()> {
        let mut reconnect_attempts = 0u32;
        let mut current_delay = self.config.reconnect_delay_ms;

        loop {
            // Check for shutdown
            if self.shutdown.load(Ordering::Relaxed) {
                info!("Shutdown signal received, stopping WebSocket client");
                return Ok(());
            }

            match self.connect_and_subscribe(&token_ids).await {
                Ok(()) => {
                    // Successful connection ended normally (server closed)
                    // Reset backoff on successful connection
                    reconnect_attempts = 0;
                    current_delay = self.config.reconnect_delay_ms;
                }
                Err(e) => {
                    error!("WebSocket error: {}", e);
                }
            }

            reconnect_attempts += 1;
            self.stats.reconnect_count.fetch_add(1, Ordering::Relaxed);

            // Check max attempts (0 = infinite)
            if self.config.max_reconnect_attempts > 0
                && reconnect_attempts >= self.config.max_reconnect_attempts
            {
                error!("Max reconnection attempts ({}) exceeded", self.config.max_reconnect_attempts);
                return Err(CollectorError::MaxReconnectAttempts);
            }

            // Send reconnecting event
            let _ = self
                .tx
                .send(MarketDataEvent::Reconnecting {
                    attempt: reconnect_attempts,
                    delay_ms: current_delay,
                })
                .await;

            warn!(
                "Reconnecting in {}ms (attempt {}/{})",
                current_delay,
                reconnect_attempts,
                if self.config.max_reconnect_attempts == 0 {
                    "∞".to_string()
                } else {
                    self.config.max_reconnect_attempts.to_string()
                }
            );

            // Wait before reconnecting
            tokio::time::sleep(Duration::from_millis(current_delay)).await;

            // Exponential backoff
            if self.config.exponential_backoff {
                current_delay = (current_delay * 2).min(self.config.max_reconnect_delay_ms);
            }
        }
    }

    /// Connect to WebSocket and subscribe to tokens.
    async fn connect_and_subscribe(&self, token_ids: &[String]) -> Result<()> {
        info!("Connecting to WebSocket: {}", self.config.url);

        let connect_timeout = Duration::from_secs(self.config.connection_timeout_secs);
        let (ws_stream, _) = timeout(connect_timeout, connect_async(&self.config.url))
            .await
            .map_err(|_| CollectorError::Timeout("WebSocket connection timeout".to_string()))?
            .map_err(CollectorError::from)?;

        info!("WebSocket connected successfully");
        let _ = self.tx.send(MarketDataEvent::Connected).await;

        let (mut write, mut read) = ws_stream.split();

        // Subscribe to tokens
        let subscribe = SubscribeRequest {
            msg_type: "subscribe".to_string(),
            assets_ids: token_ids.to_vec(),
        };

        let subscribe_msg = serde_json::to_string(&subscribe)?;
        debug!("Subscribing to {} tokens: {:?}", token_ids.len(), token_ids);
        write.send(Message::Text(subscribe_msg)).await?;

        // Process messages with heartbeat
        let heartbeat_interval = Duration::from_secs(self.config.heartbeat_interval_secs);
        let mut heartbeat_timer = tokio::time::interval(heartbeat_interval);

        loop {
            // Check shutdown
            if self.shutdown.load(Ordering::Relaxed) {
                info!("Shutdown signal received during message processing");
                let _ = write.send(Message::Close(None)).await;
                return Ok(());
            }

            tokio::select! {
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            self.process_message(&text).await;
                        }
                        Some(Ok(Message::Ping(data))) => {
                            debug!("Received ping, sending pong");
                            let _ = write.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {
                            debug!("Received pong");
                        }
                        Some(Ok(Message::Close(frame))) => {
                            info!("WebSocket closed by server: {:?}", frame);
                            let _ = self.tx.send(MarketDataEvent::Disconnected).await;
                            return Ok(());
                        }
                        Some(Err(e)) => {
                            error!("WebSocket receive error: {}", e);
                            let _ = self.tx.send(MarketDataEvent::Disconnected).await;
                            return Err(e.into());
                        }
                        None => {
                            info!("WebSocket stream ended");
                            let _ = self.tx.send(MarketDataEvent::Disconnected).await;
                            return Ok(());
                        }
                        _ => {}
                    }
                }
                _ = heartbeat_timer.tick() => {
                    debug!("Sending heartbeat ping");
                    if let Err(e) = write.send(Message::Ping(vec![])).await {
                        error!("Failed to send ping: {}", e);
                        let _ = self.tx.send(MarketDataEvent::Disconnected).await;
                        return Err(e.into());
                    }
                }
            }
        }
    }

    /// Process a received WebSocket message.
    async fn process_message(&self, text: &str) {
        let recv_time = current_time_us();

        self.stats.messages_received.fetch_add(1, Ordering::Relaxed);
        self.stats
            .last_message_time_us
            .store(recv_time as u64, Ordering::Relaxed);

        // Try to parse as array of messages first (Polymarket sends batches)
        if let Ok(messages) = serde_json::from_str::<Vec<WsMessage>>(text) {
            for msg in messages {
                self.handle_message(msg, recv_time).await;
            }
            return;
        }

        // Try single message
        if let Ok(msg) = serde_json::from_str::<WsMessage>(text) {
            self.handle_message(msg, recv_time).await;
        } else {
            debug!(
                "Unknown message format: {}",
                &text[..text.len().min(200)]
            );
        }
    }

    /// Handle a parsed WebSocket message.
    async fn handle_message(&self, msg: WsMessage, recv_time: i64) {
        match msg {
            WsMessage::Book(update) => {
                let bids: Vec<(f64, f64)> = update
                    .bids
                    .iter()
                    .filter_map(|l| Some((l.price_f64()?, l.size_f64()?)))
                    .collect();
                let asks: Vec<(f64, f64)> = update
                    .asks
                    .iter()
                    .filter_map(|l| Some((l.price_f64()?, l.size_f64()?)))
                    .collect();

                let _ = self
                    .tx
                    .send(MarketDataEvent::BookSnapshot {
                        token_id: update.asset_id,
                        bids,
                        asks,
                        timestamp_us: recv_time,
                    })
                    .await;
            }
            WsMessage::LastTradePrice(update) => {
                if let Ok(price) = fast_float2::parse::<f64, _>(&update.price) {
                    let _ = self
                        .tx
                        .send(MarketDataEvent::Trade {
                            token_id: update.asset_id,
                            price,
                            side: update.side,
                            timestamp_us: recv_time,
                        })
                        .await;
                }
            }
            WsMessage::PriceChange(update) => {
                // Also treat price changes as trade-like events
                if let Ok(price) = fast_float2::parse::<f64, _>(&update.price) {
                    let _ = self
                        .tx
                        .send(MarketDataEvent::Trade {
                            token_id: update.asset_id,
                            price,
                            side: update.side,
                            timestamp_us: recv_time,
                        })
                        .await;
                }
            }
            _ => {}
        }
    }
}

/// Get current time in microseconds.
fn current_time_us() -> i64 {
    chrono::Utc::now().timestamp_micros()
}

/// Create a WebSocket client and return the event receiver.
pub fn create_ws_client(
    config: WebSocketConfig,
    shutdown: Arc<AtomicBool>,
) -> (Arc<WsClient>, mpsc::Receiver<MarketDataEvent>) {
    let (tx, rx) = mpsc::channel(50000); // Large buffer for bursts
    let client = Arc::new(WsClient::new(config, tx, shutdown));
    (client, rx)
}

