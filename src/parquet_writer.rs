//! Parquet writers for LOB and trade data.
//!
//! Provides buffered writing to Parquet files with automatic flushing.

use crate::config::{CompressionType, StorageConfig};
use crate::error::Result;
use crate::schema::{lob_schema, trade_schema};
use arrow::array::{
    ArrayRef, Float64Array, Float64Builder, Int64Array, ListArray, ListBuilder, 
    StringBuilder, TimestampMicrosecondArray, UInt32Array, UInt64Array,
};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Datelike, Utc};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tracing::{debug, info};

/// LOB snapshot record for buffering.
#[derive(Debug, Clone)]
pub struct LobRecord {
    pub timestamp_us: i64,
    pub symbol: String,
    pub bid_prices: Vec<f64>,
    pub bid_quantities: Vec<f64>,
    pub ask_prices: Vec<f64>,
    pub ask_quantities: Vec<f64>,
}

/// Trade record for buffering.
#[derive(Debug, Clone)]
pub struct TradeRecord {
    pub timestamp_us: i64,
    pub symbol: String,
    pub price: f64,
    pub quantity: f64,
    pub side: String,
    pub trade_id: u64,
    pub hash: Option<String>,
}

/// Buffered Parquet writer for LOB snapshots.
pub struct LobWriter {
    config: StorageConfig,
    buffer: Vec<LobRecord>,
    file_counter: u32,
    market_slug: String,
}

impl LobWriter {
    /// Create a new LOB writer.
    pub fn new(config: StorageConfig, market_slug: String) -> Self {
        Self {
            config,
            buffer: Vec::with_capacity(10000),
            file_counter: 0,
            market_slug,
        }
    }

    /// Add a record to the buffer.
    pub fn add(&mut self, record: LobRecord) {
        self.buffer.push(record);
    }

    /// Get current buffer size.
    pub fn buffer_size(&self) -> usize {
        self.buffer.len()
    }

    /// Check if buffer should be flushed.
    pub fn should_flush(&self) -> bool {
        self.buffer.len() >= self.config.buffer_size
    }

    /// Flush buffer to Parquet file.
    pub fn flush(&mut self) -> Result<Option<PathBuf>> {
        if self.buffer.is_empty() {
            return Ok(None);
        }

        let records = std::mem::take(&mut self.buffer);
        let path = self.write_batch(&records)?;
        self.file_counter += 1;

        info!(
            "Flushed {} LOB records to {:?}",
            records.len(),
            path
        );

        Ok(Some(path))
    }

    /// Write a batch of records to a Parquet file.
    fn write_batch(&self, records: &[LobRecord]) -> Result<PathBuf> {
        let schema = lob_schema();
        let batch = self.records_to_batch(records, &schema)?;
        
        let path = self.get_file_path("lob");
        
        // Ensure directory exists
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let file = File::create(&path)?;
        let props = WriterProperties::builder()
            .set_compression(self.config.compression.into())
            .set_max_row_group_size(self.config.row_group_size)
            .build();

        let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;

        Ok(path)
    }

    /// Convert records to Arrow RecordBatch.
    fn records_to_batch(&self, records: &[LobRecord], schema: &Arc<Schema>) -> Result<RecordBatch> {
        let len = records.len();

        // Build arrays
        let timestamps: Vec<i64> = records.iter().map(|r| r.timestamp_us).collect();
        let symbols: Vec<&str> = records.iter().map(|r| r.symbol.as_str()).collect();
        
        // Build list arrays for bid/ask prices and quantities
        let mut bid_prices_builder = ListBuilder::new(Float64Builder::new());
        let mut bid_quantities_builder = ListBuilder::new(Float64Builder::new());
        let mut ask_prices_builder = ListBuilder::new(Float64Builder::new());
        let mut ask_quantities_builder = ListBuilder::new(Float64Builder::new());

        for record in records {
            // Bid prices
            let bp_builder = bid_prices_builder.values();
            for &p in &record.bid_prices {
                bp_builder.append_value(p);
            }
            bid_prices_builder.append(true);

            // Bid quantities
            let bq_builder = bid_quantities_builder.values();
            for &q in &record.bid_quantities {
                bq_builder.append_value(q);
            }
            bid_quantities_builder.append(true);

            // Ask prices
            let ap_builder = ask_prices_builder.values();
            for &p in &record.ask_prices {
                ap_builder.append_value(p);
            }
            ask_prices_builder.append(true);

            // Ask quantities
            let aq_builder = ask_quantities_builder.values();
            for &q in &record.ask_quantities {
                aq_builder.append_value(q);
            }
            ask_quantities_builder.append(true);
        }

        let bid_counts: Vec<u32> = records.iter().map(|r| r.bid_prices.len() as u32).collect();
        let ask_counts: Vec<u32> = records.iter().map(|r| r.ask_prices.len() as u32).collect();

        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(timestamps)),
            Arc::new(StringBuilder::new().finish_cloned_from_iter(symbols)),
            Arc::new(bid_prices_builder.finish()),
            Arc::new(bid_quantities_builder.finish()),
            Arc::new(ask_prices_builder.finish()),
            Arc::new(ask_quantities_builder.finish()),
            Arc::new(UInt32Array::from(bid_counts)),
            Arc::new(UInt32Array::from(ask_counts)),
        ];

        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }

    /// Get file path for output.
    fn get_file_path(&self, data_type: &str) -> PathBuf {
        let now: DateTime<Utc> = Utc::now();
        let timestamp = now.timestamp();

        if self.config.date_partitioned {
            self.config
                .data_dir
                .join(format!("{}/{:04}/{:02}/{:02}", 
                    &self.market_slug,
                    now.year(), now.month(), now.day()))
                .join(format!("{}_{}_{}_{}.parquet", 
                    data_type, &self.market_slug, timestamp, self.file_counter))
        } else {
            self.config
                .data_dir
                .join(format!("{}_{}_{}_{}.parquet", 
                    data_type, &self.market_slug, timestamp, self.file_counter))
        }
    }
}

/// Buffered Parquet writer for trade data.
pub struct TradeWriter {
    config: StorageConfig,
    buffer: Vec<TradeRecord>,
    file_counter: u32,
    trade_id_counter: u64,
    market_slug: String,
}

impl TradeWriter {
    /// Create a new trade writer.
    pub fn new(config: StorageConfig, market_slug: String) -> Self {
        Self {
            config,
            buffer: Vec::with_capacity(10000),
            file_counter: 0,
            trade_id_counter: 0,
            market_slug,
        }
    }

    /// Add a trade record to the buffer.
    pub fn add(&mut self, mut record: TradeRecord) {
        // Assign trade ID if not set
        if record.trade_id == 0 {
            self.trade_id_counter += 1;
            record.trade_id = self.trade_id_counter;
        }
        self.buffer.push(record);
    }

    /// Get current buffer size.
    pub fn buffer_size(&self) -> usize {
        self.buffer.len()
    }

    /// Check if buffer should be flushed.
    pub fn should_flush(&self) -> bool {
        self.buffer.len() >= self.config.buffer_size
    }

    /// Flush buffer to Parquet file.
    pub fn flush(&mut self) -> Result<Option<PathBuf>> {
        if self.buffer.is_empty() {
            return Ok(None);
        }

        let records = std::mem::take(&mut self.buffer);
        let path = self.write_batch(&records)?;
        self.file_counter += 1;

        info!(
            "Flushed {} trade records to {:?}",
            records.len(),
            path
        );

        Ok(Some(path))
    }

    /// Write a batch of records to a Parquet file.
    fn write_batch(&self, records: &[TradeRecord]) -> Result<PathBuf> {
        let schema = trade_schema();
        let batch = self.records_to_batch(records, &schema)?;
        
        let path = self.get_file_path("trades");
        
        // Ensure directory exists
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }

        let file = File::create(&path)?;
        let props = WriterProperties::builder()
            .set_compression(self.config.compression.into())
            .set_max_row_group_size(self.config.row_group_size)
            .build();

        let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;

        Ok(path)
    }

    /// Convert records to Arrow RecordBatch.
    fn records_to_batch(&self, records: &[TradeRecord], schema: &Arc<Schema>) -> Result<RecordBatch> {
        let timestamps: Vec<i64> = records.iter().map(|r| r.timestamp_us).collect();
        let symbols: Vec<&str> = records.iter().map(|r| r.symbol.as_str()).collect();
        let prices: Vec<f64> = records.iter().map(|r| r.price).collect();
        let quantities: Vec<f64> = records.iter().map(|r| r.quantity).collect();
        let sides: Vec<&str> = records.iter().map(|r| r.side.as_str()).collect();
        let trade_ids: Vec<u64> = records.iter().map(|r| r.trade_id).collect();
        
        // Handle optional hash field
        let hashes: Vec<Option<&str>> = records.iter().map(|r| r.hash.as_deref()).collect();
        let mut hash_builder = StringBuilder::new();
        for h in &hashes {
            match h {
                Some(s) => hash_builder.append_value(s),
                None => hash_builder.append_null(),
            }
        }

        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampMicrosecondArray::from(timestamps)),
            Arc::new(StringBuilder::new().finish_cloned_from_iter(symbols)),
            Arc::new(Float64Array::from(prices)),
            Arc::new(Float64Array::from(quantities)),
            Arc::new(StringBuilder::new().finish_cloned_from_iter(sides)),
            Arc::new(UInt64Array::from(trade_ids)),
            Arc::new(hash_builder.finish()),
        ];

        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }

    /// Get file path for output.
    fn get_file_path(&self, data_type: &str) -> PathBuf {
        let now: DateTime<Utc> = Utc::now();
        let timestamp = now.timestamp();

        if self.config.date_partitioned {
            self.config
                .data_dir
                .join(format!("{}/{:04}/{:02}/{:02}", 
                    &self.market_slug,
                    now.year(), now.month(), now.day()))
                .join(format!("{}_{}_{}_{}.parquet", 
                    data_type, &self.market_slug, timestamp, self.file_counter))
        } else {
            self.config
                .data_dir
                .join(format!("{}_{}_{}_{}.parquet", 
                    data_type, &self.market_slug, timestamp, self.file_counter))
        }
    }
}

/// Helper trait extension for StringBuilder.
trait StringBuilderExt {
    fn finish_cloned_from_iter<'a>(self, iter: impl IntoIterator<Item = &'a str>) -> arrow::array::StringArray;
}

impl StringBuilderExt for StringBuilder {
    fn finish_cloned_from_iter<'a>(mut self, iter: impl IntoIterator<Item = &'a str>) -> arrow::array::StringArray {
        for s in iter {
            self.append_value(s);
        }
        self.finish()
    }
}

