//! Error types for the data collector.

use thiserror::Error;

/// Result type alias for collector operations.
pub type Result<T> = std::result::Result<T, CollectorError>;

/// Main error type for the data collector.
#[derive(Error, Debug)]
pub enum CollectorError {
    /// WebSocket connection error
    #[error("WebSocket error: {0}")]
    WebSocket(String),

    /// Connection timeout
    #[error("Connection timeout: {0}")]
    Timeout(String),

    /// Reconnection failed after max attempts
    #[error("Max reconnection attempts exceeded")]
    MaxReconnectAttempts,

    /// I/O error
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON parsing error
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Arrow error
    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    /// Parquet error
    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    /// Channel send error
    #[error("Channel closed")]
    ChannelClosed,

    /// Configuration error
    #[error("Configuration error: {0}")]
    Config(String),

    /// Market discovery error
    #[error("Market error: {0}")]
    Market(String),
}

impl From<tokio_tungstenite::tungstenite::Error> for CollectorError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        CollectorError::WebSocket(err.to_string())
    }
}

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for CollectorError {
    fn from(_: tokio::sync::mpsc::error::SendError<T>) -> Self {
        CollectorError::ChannelClosed
    }
}

