//! BatchBuffer -- accumulates validated readings and flushes as
//! a single batch INSERT when size or time threshold is reached.
//!
//! On INSERT failure, retries once after 100ms. On second failure,
//! logs at `error` level and returns the error (batch is dropped).
//!
//! Thread-safe via `tokio::sync::Mutex`. The background timer is
//! managed separately by the caller (main.rs spawns a task).

use std::time::Duration;

use sqlx::PgPool;
use time::OffsetDateTime;
use tokio::sync::Mutex;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Retry delay between first and second INSERT attempt.
const RETRY_DELAY: Duration = Duration::from_millis(100);

/// A validated reading ready for database insertion.
#[derive(Debug, Clone)]
pub struct ValidatedReading {
    pub time: OffsetDateTime,
    pub tenant_id: Uuid,
    pub device_id: Uuid,
    pub metric: String,
    pub value: f64,
    pub unit: String,
    pub quality: String,
}

/// Batches readings in memory and flushes to TimescaleDB.
///
/// Thread-safe via `tokio::sync::Mutex`. Flushes when the buffer
/// reaches `batch_size` or when the background timer fires.
pub struct BatchBuffer {
    pool: PgPool,
    batch_size: usize,
    buffer: Mutex<Vec<ValidatedReading>>,
    flush_interval_ms: u64,
}

impl BatchBuffer {
    /// Create a new BatchBuffer.
    pub fn new(pool: PgPool, batch_size: usize, flush_interval_ms: u64) -> Self {
        let effective_batch_size = batch_size.max(1);
        Self {
            pool,
            batch_size: effective_batch_size,
            buffer: Mutex::new(Vec::with_capacity(effective_batch_size)),
            flush_interval_ms: flush_interval_ms.max(1),
        }
    }

    /// Get the configured flush interval in milliseconds.
    pub fn flush_interval_ms(&self) -> u64 {
        self.flush_interval_ms
    }

    /// Push a reading into the buffer. Returns `Ok(Some(vec))` if the
    /// push triggered a flush (batch full), `Ok(None)` otherwise.
    pub async fn push(
        &self,
        reading: ValidatedReading,
    ) -> Result<Option<Vec<ValidatedReading>>, sqlx::Error> {
        let mut buf = self.buffer.lock().await;
        buf.push(reading);

        if buf.len() >= self.batch_size {
            let readings =
                std::mem::replace(&mut *buf, Vec::with_capacity(self.batch_size));
            drop(buf); // release lock before DB I/O
            let flushed = self.flush_to_db_with_retry(readings).await?;
            return Ok(Some(flushed));
        }

        Ok(None)
    }

    /// Flush all buffered readings to the database.
    /// Returns the flushed readings (empty vec if buffer was empty).
    pub async fn flush(&self) -> Result<Vec<ValidatedReading>, sqlx::Error> {
        let mut buf = self.buffer.lock().await;
        if buf.is_empty() {
            return Ok(Vec::new());
        }

        let readings =
            std::mem::replace(&mut *buf, Vec::with_capacity(self.batch_size));
        drop(buf); // release lock before DB I/O
        self.flush_to_db_with_retry(readings).await
    }

    /// Flush with retry: try once, on failure wait 100ms and retry.
    /// On second failure, log at error and return Err (batch dropped).
    async fn flush_to_db_with_retry(
        &self,
        readings: Vec<ValidatedReading>,
    ) -> Result<Vec<ValidatedReading>, sqlx::Error> {
        match self.execute_insert(&readings).await {
            Ok(()) => {
                info!(count = readings.len(), "Flushed readings to DB");
                Ok(readings)
            }
            Err(first_err) => {
                warn!(
                    count = readings.len(),
                    error = %first_err,
                    "First flush attempt failed, retrying in 100ms"
                );

                tokio::time::sleep(RETRY_DELAY).await;

                match self.execute_insert(&readings).await {
                    Ok(()) => {
                        info!(
                            count = readings.len(),
                            "Flushed readings to DB on retry"
                        );
                        Ok(readings)
                    }
                    Err(second_err) => {
                        error!(
                            count = readings.len(),
                            error = %second_err,
                            "Second flush attempt failed, dropping batch"
                        );
                        Err(second_err)
                    }
                }
            }
        }
    }

    /// Execute the batch INSERT using UNNEST arrays.
    async fn execute_insert(
        &self,
        readings: &[ValidatedReading],
    ) -> Result<(), sqlx::Error> {
        if readings.is_empty() {
            return Ok(());
        }

        let times: Vec<OffsetDateTime> = readings.iter().map(|r| r.time).collect();
        let tenant_ids: Vec<Uuid> = readings.iter().map(|r| r.tenant_id).collect();
        let device_ids: Vec<Uuid> = readings.iter().map(|r| r.device_id).collect();
        let metrics: Vec<&str> = readings.iter().map(|r| r.metric.as_str()).collect();
        let values: Vec<f64> = readings.iter().map(|r| r.value).collect();
        let units: Vec<&str> = readings.iter().map(|r| r.unit.as_str()).collect();
        let qualities: Vec<&str> =
            readings.iter().map(|r| r.quality.as_str()).collect();

        sqlx::query(
            "INSERT INTO readings \
                 (time, tenant_id, device_id, metric, value, unit, quality) \
             SELECT * FROM UNNEST(\
                 $1::timestamptz[], \
                 $2::uuid[], \
                 $3::uuid[], \
                 $4::text[], \
                 $5::double precision[], \
                 $6::text[], \
                 $7::text[])",
        )
        .bind(&times)
        .bind(&tenant_ids)
        .bind(&device_ids)
        .bind(&metrics)
        .bind(&values)
        .bind(&units)
        .bind(&qualities)
        .execute(&self.pool)
        .await?;

        Ok(())
    }
}
