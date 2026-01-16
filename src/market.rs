//! Market discovery for SOL 15-minute markets.
//!
//! Provides functionality to discover and track SOL up/down markets.

use crate::config::TokenConfig;
use crate::error::{CollectorError, Result};
use serde::Deserialize;
use std::time::Duration;
use tracing::{debug, info, warn};

/// Gamma API response structure.
#[derive(Debug, Clone, Deserialize)]
struct GammaEventResponse {
    #[serde(default)]
    markets: Vec<GammaMarket>,
}

/// Market data from Gamma API.
#[derive(Debug, Clone, Deserialize)]
struct GammaMarket {
    #[serde(alias = "conditionId", alias = "condition_id")]
    condition_id: Option<String>,
    #[serde(default)]
    tokens: Vec<GammaToken>,
    #[serde(alias = "marketSlug", alias = "market_slug")]
    market_slug: Option<String>,
    active: Option<bool>,
    closed: Option<bool>,
}

/// Token data from Gamma API.
#[derive(Debug, Clone, Deserialize)]
struct GammaToken {
    token_id: String,
    outcome: String,
}

/// CLOB API market response.
#[derive(Debug, Clone, Deserialize)]
struct ClobMarketResponse {
    condition_id: String,
    market_slug: String,
    active: bool,
    closed: bool,
    #[serde(default)]
    tokens: Vec<ClobToken>,
}

/// Token from CLOB API.
#[derive(Debug, Clone, Deserialize)]
struct ClobToken {
    token_id: String,
    outcome: String,
}

/// Discover the current or next SOL 15-minute market.
///
/// This function tries multiple timestamps to find an active market:
/// 1. Current 15-minute window
/// 2. Next 15-minute window
/// 3. Previous 15-minute window
/// 4. Window after next
pub async fn discover_sol_market() -> Result<TokenConfig> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| CollectorError::Market(e.to_string()))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    let fifteen_min = 15 * 60;
    let current_window = (now / fifteen_min) * fifteen_min;
    let next_window = current_window + fifteen_min;

    // Try timestamps in order of priority
    let timestamps = vec![
        current_window,
        next_window,
        current_window - fifteen_min,
        next_window + fifteen_min,
    ];

    for ts in timestamps {
        let slug = format!("sol-updown-15m-{}", ts);
        debug!("Trying market slug: {}", slug);

        match fetch_market_by_slug(&client, &slug).await {
            Ok(Some(config)) => {
                info!("Found active market: {}", config.market_slug);
                return Ok(config);
            }
            Ok(None) => {
                debug!("Market not found or inactive: {}", slug);
            }
            Err(e) => {
                warn!("Error fetching market {}: {}", slug, e);
            }
        }
    }

    Err(CollectorError::Market(
        "No active SOL 15-minute market found".to_string(),
    ))
}

/// Fetch market by slug using Gamma API.
async fn fetch_market_by_slug(client: &reqwest::Client, slug: &str) -> Result<Option<TokenConfig>> {
    // Try Gamma API first
    let gamma_url = format!("https://gamma-api.polymarket.com/events/slug/{}", slug);
    
    let response = client.get(&gamma_url).send().await
        .map_err(|e| CollectorError::Market(e.to_string()))?;

    if !response.status().is_success() {
        return Ok(None);
    }

    let event: GammaEventResponse = response.json().await
        .map_err(|e| CollectorError::Market(e.to_string()))?;

    if let Some(market) = event.markets.first() {
        // Check if market is active
        let is_active = market.active.unwrap_or(false);
        let is_closed = market.closed.unwrap_or(true);
        
        if !is_active || is_closed {
            return Ok(None);
        }

        // Find up and down tokens
        let condition_id = market.condition_id.clone()
            .ok_or_else(|| CollectorError::Market("Missing condition_id".to_string()))?;
        let market_slug = market.market_slug.clone()
            .unwrap_or_else(|| slug.to_string());

        let up_token = market.tokens.iter()
            .find(|t| t.outcome.to_lowercase() == "up")
            .map(|t| t.token_id.clone());
        let down_token = market.tokens.iter()
            .find(|t| t.outcome.to_lowercase() == "down")
            .map(|t| t.token_id.clone());

        match (up_token, down_token) {
            (Some(up), Some(down)) => {
                return Ok(Some(TokenConfig::new(condition_id, up, down, market_slug)));
            }
            _ => {
                // Try CLOB API as fallback
                return fetch_from_clob(client, &condition_id, &market_slug).await;
            }
        }
    }

    Ok(None)
}

/// Fetch market details from CLOB API.
async fn fetch_from_clob(
    client: &reqwest::Client,
    condition_id: &str,
    market_slug: &str,
) -> Result<Option<TokenConfig>> {
    let clob_url = format!("https://clob.polymarket.com/markets/{}", condition_id);
    
    let response = client.get(&clob_url).send().await
        .map_err(|e| CollectorError::Market(e.to_string()))?;

    if !response.status().is_success() {
        return Ok(None);
    }

    let market: ClobMarketResponse = response.json().await
        .map_err(|e| CollectorError::Market(e.to_string()))?;

    if !market.active || market.closed {
        return Ok(None);
    }

    let up_token = market.tokens.iter()
        .find(|t| t.outcome.to_lowercase() == "up")
        .map(|t| t.token_id.clone());
    let down_token = market.tokens.iter()
        .find(|t| t.outcome.to_lowercase() == "down")
        .map(|t| t.token_id.clone());

    match (up_token, down_token) {
        (Some(up), Some(down)) => {
            Ok(Some(TokenConfig::new(
                market.condition_id,
                up,
                down,
                market_slug.to_string(),
            )))
        }
        _ => Ok(None),
    }
}

/// Calculate time until next 15-minute window starts.
pub fn time_until_next_window() -> Duration {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();

    let fifteen_min = 15 * 60;
    let current_window = (now / fifteen_min) * fifteen_min;
    let next_window = current_window + fifteen_min;
    let seconds_until_next = next_window - now;

    Duration::from_secs(seconds_until_next)
}

/// Check if market end time has passed.
pub fn is_market_expired(market_slug: &str) -> bool {
    // Extract timestamp from slug (e.g., "sol-updown-15m-1766142000")
    if let Some(ts_str) = market_slug.split('-').last() {
        if let Ok(market_ts) = ts_str.parse::<i64>() {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64;
            
            // Market ends 15 minutes after start
            let market_end = market_ts + (15 * 60);
            return now > market_end;
        }
    }
    false
}

