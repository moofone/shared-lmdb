//! Asynchronous PostgreSQL backup and restore helpers for [`LmdbTimeseriesStore`].
//!
//! Synchronizes a single timeseries from a coherent LMDB read snapshot into a
//! PostgreSQL table using bounded streaming chunks, canonical OID advisory
//! transaction locks, and pre-flight validation so remote rows are never wiped
//! on local errors. Restores execute inside a single atomic LMDB write
//! transaction that rolls back cleanly on any fetch error, decode error, or
//! caller cancellation.

use std::cell::Cell;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::mpsc;
use tokio::task;

use crate::{LmdbError, LmdbTimeseriesStore, validate_series_key};

/// Default maximum number of rows sent per PostgreSQL `INSERT` or `FETCH` batch.
pub const DEFAULT_POSTGRES_CHUNK_SIZE: usize = 5_000;
/// Default maximum cumulative wire-framed bytes sent per PostgreSQL `INSERT` or
/// streaming restore batch (16 MiB).
pub const DEFAULT_POSTGRES_MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024;

const PG_MAX_IDENTIFIER_LEN: usize = 63;
const STREAM_CHANNEL_CAPACITY: usize = 4;
const ROW_FRAME_OVERHEAD_BYTES: usize = 16;

type SyncChunk = (Vec<i64>, Vec<Vec<u8>>);

enum SyncStreamMsg {
    Preflight(Result<Option<u64>, LmdbError>),
    Chunk(SyncChunk),
    Finish(usize),
}

enum RestoreStreamMsg {
    Batch(Vec<(u64, Vec<u8>)>),
    Finish,
}

struct CancelOnDrop {
    flag: Arc<AtomicBool>,
    armed: bool,
}

impl CancelOnDrop {
    fn new(flag: Arc<AtomicBool>) -> Self {
        Self { flag, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, Ordering::Release);
        }
    }
}

/// Configuration controlling target table naming, batching, and safety guards
/// for PostgreSQL timeseries synchronization and restore.
#[derive(Debug, Clone)]
pub struct PostgresTimeseriesConfig {
    /// Target PostgreSQL table identifier (`table` or `schema.table`).
    pub table_name: String,
    /// Maximum number of rows per `INSERT` or cursor `FETCH` batch (must be `>= 1`).
    pub chunk_size: usize,
    /// Maximum cumulative wire-framed bytes per chunk (must be `>= 1`).
    ///
    /// Accounts for per-row wire framing overhead (16 bytes per row) in
    /// addition to payload length. A single row exceeding this limit is still
    /// sent in its own one-row chunk to avoid stalling.
    pub max_chunk_bytes: usize,
    /// When `false` (default), protects both directions against accidental
    /// empty overwrites: [`sync_series_to_postgres`] refuses to delete an
    /// existing non-empty PostgreSQL series if the local LMDB store is empty,
    /// and [`restore_series_from_postgres`] /
    /// [`restore_series_from_postgres_streaming`] refuse to clear an existing
    /// non-empty local LMDB series when the PostgreSQL query returns zero rows.
    pub allow_empty_overwrite: bool,
}

impl PostgresTimeseriesConfig {
    /// Creates a configuration targeting `table_name` with safe defaults:
    /// `chunk_size = 5_000`, `max_chunk_bytes = 16 MiB`, and
    /// `allow_empty_overwrite = false`.
    pub fn new(table_name: impl Into<String>) -> Self {
        Self {
            table_name: table_name.into(),
            chunk_size: DEFAULT_POSTGRES_CHUNK_SIZE,
            max_chunk_bytes: DEFAULT_POSTGRES_MAX_CHUNK_BYTES,
            allow_empty_overwrite: false,
        }
    }

    /// Sets the maximum number of rows per `INSERT` or cursor `FETCH` batch.
    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    /// Sets the maximum cumulative wire-framed bytes per chunk.
    pub fn with_max_chunk_bytes(mut self, max_chunk_bytes: usize) -> Self {
        self.max_chunk_bytes = max_chunk_bytes;
        self
    }

    /// Controls whether an empty source is allowed to clear a non-empty target
    /// during both [`sync_series_to_postgres`] (empty local LMDB vs. non-empty
    /// PostgreSQL) and [`restore_series_from_postgres`] /
    /// [`restore_series_from_postgres_streaming`] (empty PostgreSQL result vs.
    /// non-empty local LMDB).
    pub fn with_allow_empty_overwrite(mut self, allow_empty_overwrite: bool) -> Self {
        self.allow_empty_overwrite = allow_empty_overwrite;
        self
    }
}

/// Creates the PostgreSQL timeseries table if it does not already exist.
pub async fn ensure_timeseries_schema(
    client: &tokio_postgres::Client,
    config: &PostgresTimeseriesConfig,
) -> Result<(), LmdbError> {
    let table = quote_table_identifier(config.table_name.as_str())?;
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {table} (series_key TEXT NOT NULL, timestamp_ms BIGINT NOT NULL, payload BYTEA NOT NULL, PRIMARY KEY(series_key, timestamp_ms))"
    );
    client
        .execute(sql.as_str(), &[])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres ensure schema failed".to_string(),
            source,
        })?;
    Ok(())
}

/// Atomically replaces `series_key` in PostgreSQL from a single coherent LMDB
/// read snapshot, streaming rows in bounded row-count and byte-size chunks.
///
/// Begins the PostgreSQL transaction first, acquires a transaction-scoped
/// advisory lock keyed on the canonical table OID (`to_regclass`) and
/// `series_key` so qualified and unqualified callers targeting the same
/// physical table serialize cleanly, checks whether remote rows exist under
/// that lock, and validates `max_ts` and emptiness from the exact same LMDB
/// `RoTxn` MVCC snapshot used to stream rows. Returns the number of rows
/// written.
pub async fn sync_series_to_postgres(
    store: &LmdbTimeseriesStore,
    client: &mut tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    validate_series_key(series_key)?;
    let series_key = series_key.to_string();
    let table = validate_config(config)?;
    let chunk_size = config.chunk_size;
    let max_chunk_bytes = config.max_chunk_bytes;

    let tx = client
        .transaction()
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres tx begin failed".to_string(),
            source,
        })?;

    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(COALESCE(to_regclass($1)::oid::text, $1) || ':' || $2, 0))",
        &[&table, &series_key],
    )
    .await
    .map_err(|source| LmdbError::Postgres {
        context: "postgres advisory lock failed".to_string(),
        source,
    })?;

    let exists_sql = format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE series_key = $1)");
    let row = tx
        .query_one(exists_sql.as_str(), &[&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres check existing series failed".to_string(),
            source,
        })?;
    let remote_exists: bool = row.try_get(0).map_err(|source| LmdbError::Postgres {
        context: "postgres decode exists flag failed".to_string(),
        source,
    })?;

    let cancelled = Arc::new(AtomicBool::new(false));
    let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<SyncStreamMsg>(STREAM_CHANNEL_CAPACITY);
    let producer_store = store.clone();
    let producer_key = series_key.clone();
    let producer_cancelled = Arc::clone(&cancelled);
    let producer = task::spawn_blocking(move || -> Result<usize, LmdbError> {
        produce_sync_chunks(
            &producer_store,
            producer_key.as_str(),
            chunk_size,
            max_chunk_bytes,
            &chunk_tx,
            producer_cancelled.as_ref(),
        )
    });

    match chunk_rx.recv().await {
        Some(SyncStreamMsg::Preflight(Ok(Some(_max_ts)))) => {}
        Some(SyncStreamMsg::Preflight(Ok(None))) => {
            drop(chunk_rx);
            let join_res = producer.await.map_err(|source| LmdbError::Join {
                context: "spawn_blocking sync producer join failed".to_string(),
                source,
            })?;
            cancel_guard.disarm();
            join_res?;

            if !remote_exists {
                return Ok(0);
            }
            if !config.allow_empty_overwrite {
                return Err(LmdbError::Validation(
                    "refusing to wipe non-empty postgres series from empty local store without allow_empty_overwrite"
                        .to_string(),
                ));
            }
            let delete_sql = format!("DELETE FROM {table} WHERE series_key = $1");
            tx.execute(delete_sql.as_str(), &[&series_key])
                .await
                .map_err(|source| LmdbError::Postgres {
                    context: "postgres delete existing rows failed".to_string(),
                    source,
                })?;
            tx.commit().await.map_err(|source| LmdbError::Postgres {
                context: "postgres tx commit failed".to_string(),
                source,
            })?;
            return Ok(0);
        }
        Some(SyncStreamMsg::Preflight(Err(err))) => {
            drop(chunk_rx);
            let _ = producer.await;
            cancel_guard.disarm();
            return Err(err);
        }
        other => {
            drop(chunk_rx);
            let join_res = producer.await.map_err(|source| LmdbError::Join {
                context: "spawn_blocking sync producer join failed".to_string(),
                source,
            })?;
            cancel_guard.disarm();
            join_res?;
            return Err(LmdbError::Validation(format!(
                "sync producer ended before preflight: {}",
                if other.is_none() {
                    "channel closed"
                } else {
                    "unexpected stream message"
                }
            )));
        }
    }

    let delete_sql = format!("DELETE FROM {table} WHERE series_key = $1");
    if let Err(source) = tx.execute(delete_sql.as_str(), &[&series_key]).await {
        drop(chunk_rx);
        let _ = producer.await;
        cancel_guard.disarm();
        return Err(LmdbError::Postgres {
            context: "postgres delete existing rows failed".to_string(),
            source,
        });
    }

    let insert_sql = format!(
        "INSERT INTO {table} (series_key, timestamp_ms, payload) SELECT $1, item.timestamp_ms, item.payload FROM unnest($2::bigint[], $3::bytea[]) AS item(timestamp_ms, payload)"
    );

    let mut insert_err: Option<LmdbError> = None;
    let mut inserted_rows = 0_usize;
    let mut finished_total: Option<usize> = None;
    while let Some(msg) = chunk_rx.recv().await {
        match msg {
            SyncStreamMsg::Chunk((timestamps, payloads)) => {
                let payload_refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
                if let Err(source) = tx
                    .execute(
                        insert_sql.as_str(),
                        &[&series_key, &timestamps, &payload_refs],
                    )
                    .await
                {
                    insert_err = Some(LmdbError::Postgres {
                        context: "postgres batch insert failed".to_string(),
                        source,
                    });
                    break;
                }
                inserted_rows = inserted_rows.saturating_add(timestamps.len());
            }
            SyncStreamMsg::Finish(total_rows) => {
                finished_total = Some(total_rows);
                break;
            }
            SyncStreamMsg::Preflight(_) => {
                insert_err = Some(LmdbError::Validation(
                    "unexpected duplicate sync preflight message".to_string(),
                ));
                break;
            }
        }
    }
    drop(chunk_rx);

    let join_res = producer.await.map_err(|source| LmdbError::Join {
        context: "spawn_blocking sync producer join failed".to_string(),
        source,
    })?;
    cancel_guard.disarm();

    if let Some(err) = insert_err {
        return Err(err);
    }
    let producer_total = join_res?;
    let Some(finished_total) = finished_total else {
        return Err(LmdbError::Validation(
            "sync producer terminated before sending finish sentinel".to_string(),
        ));
    };
    if finished_total != producer_total || inserted_rows != finished_total {
        return Err(LmdbError::Validation(format!(
            "sync row count mismatch: inserted={inserted_rows}, finished={finished_total}, produced={producer_total}"
        )));
    }
    if inserted_rows == 0 && remote_exists && !config.allow_empty_overwrite {
        return Err(LmdbError::Validation(
            "refusing to wipe non-empty postgres series from empty local store without allow_empty_overwrite"
                .to_string(),
        ));
    }

    tx.commit().await.map_err(|source| LmdbError::Postgres {
        context: "postgres tx commit failed".to_string(),
        source,
    })?;
    Ok(inserted_rows)
}

/// Restores `series_key` from PostgreSQL into LMDB inside a single atomic
/// write transaction, honoring [`PostgresTimeseriesConfig::allow_empty_overwrite`]
/// and rolling back if the caller drops the future before commit.
///
/// For very large series that exceed available RAM, prefer
/// [`restore_series_from_postgres_streaming`].
pub async fn restore_series_from_postgres(
    store: &LmdbTimeseriesStore,
    client: &tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    validate_series_key(series_key)?;
    let series_key = series_key.to_string();
    let table = validate_config(config)?;
    let sql = format!(
        "SELECT timestamp_ms, payload FROM {table} WHERE series_key = $1 ORDER BY timestamp_ms ASC"
    );

    let rows = client
        .query(sql.as_str(), &[&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres restore query failed".to_string(),
            source,
        })?;

    let mut decoded = Vec::with_capacity(rows.len());
    for row in rows {
        decoded.push(decode_postgres_row(&row)?);
    }

    replace_series_rows_nonblocking(store, series_key, decoded, config.allow_empty_overwrite).await
}

/// Streams `series_key` from PostgreSQL into LMDB using a server-side
/// `NO SCROLL CURSOR` and a single atomic LMDB write transaction so memory
/// usage stays bounded by `chunk_size` and `max_chunk_bytes` regardless of
/// total series size.
///
/// Existing local rows for `series_key` are left untouched if any fetch error,
/// decode error, or caller cancellation occurs before the explicit end-of-stream
/// sentinel is received, or if the remote query returns zero rows while
/// [`PostgresTimeseriesConfig::allow_empty_overwrite`] is `false`.
pub async fn restore_series_from_postgres_streaming(
    store: &LmdbTimeseriesStore,
    client: &mut tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    validate_series_key(series_key)?;
    let series_key = series_key.to_string();
    let table = validate_config(config)?;
    let batch_len = fetch_batch_len(config.chunk_size)?;
    let max_chunk_bytes = config.max_chunk_bytes;
    let allow_empty_overwrite = config.allow_empty_overwrite;

    let tx = client
        .transaction()
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres streaming restore tx begin failed".to_string(),
            source,
        })?;

    let declare_sql = format!(
        "DECLARE shared_lmdb_restore_cur NO SCROLL CURSOR FOR SELECT timestamp_ms, payload FROM {table} WHERE series_key = $1 ORDER BY timestamp_ms ASC"
    );
    tx.execute(declare_sql.as_str(), &[&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres declare restore cursor failed".to_string(),
            source,
        })?;

    let cancelled = Arc::new(AtomicBool::new(false));
    let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));
    let (batch_tx, batch_rx) = mpsc::channel::<RestoreStreamMsg>(STREAM_CHANNEL_CAPACITY);
    let writer_store = store.clone();
    let writer_key = series_key.clone();
    let writer_cancelled = Arc::clone(&cancelled);
    let writer = task::spawn_blocking(move || -> Result<usize, LmdbError> {
        drive_restore_batches(
            &writer_store,
            writer_key.as_str(),
            allow_empty_overwrite,
            batch_rx,
            writer_cancelled.as_ref(),
        )
    });

    let fetch_sql = format!("FETCH {batch_len} FROM shared_lmdb_restore_cur");
    let mut fetch_err: Option<LmdbError> = None;
    let mut writer_closed = false;

    loop {
        let rows = match tx.query(fetch_sql.as_str(), &[]).await {
            Ok(rows) => rows,
            Err(source) => {
                fetch_err = Some(LmdbError::Postgres {
                    context: "postgres fetch restore cursor failed".to_string(),
                    source,
                });
                break;
            }
        };
        if rows.is_empty() {
            break;
        }
        let mut batch = Vec::with_capacity(rows.len());
        let mut batch_bytes = 0_usize;
        for row in rows {
            let item = match decode_postgres_row(&row) {
                Ok(item) => item,
                Err(err) => {
                    fetch_err = Some(err);
                    break;
                }
            };
            let item_bytes = row_wire_bytes(item.1.len());
            if !batch.is_empty() && batch_bytes.saturating_add(item_bytes) > max_chunk_bytes {
                let to_send = std::mem::take(&mut batch);
                if batch_tx
                    .send(RestoreStreamMsg::Batch(to_send))
                    .await
                    .is_err()
                {
                    writer_closed = true;
                    break;
                }
                batch_bytes = 0;
            }
            batch_bytes = batch_bytes.saturating_add(item_bytes);
            batch.push(item);
        }
        if fetch_err.is_some() || writer_closed {
            break;
        }
        if !batch.is_empty() && batch_tx.send(RestoreStreamMsg::Batch(batch)).await.is_err() {
            writer_closed = true;
            break;
        }
    }

    if fetch_err.is_none() && !writer_closed {
        let _ = batch_tx.send(RestoreStreamMsg::Finish).await;
    }
    drop(batch_tx);

    let join_res = writer.await.map_err(|source| LmdbError::Join {
        context: "spawn_blocking streaming restore join failed".to_string(),
        source,
    })?;
    cancel_guard.disarm();

    if let Some(err) = fetch_err {
        return Err(err);
    }
    let total_rows = join_res?;

    let _ = tx.execute("CLOSE shared_lmdb_restore_cur", &[]).await;
    tx.commit().await.map_err(|source| LmdbError::Postgres {
        context: "postgres streaming restore tx commit failed".to_string(),
        source,
    })?;
    Ok(total_rows)
}

fn produce_sync_chunks(
    store: &LmdbTimeseriesStore,
    series_key: &str,
    chunk_size: usize,
    max_chunk_bytes: usize,
    chunk_tx: &mpsc::Sender<SyncStreamMsg>,
    cancelled: &AtomicBool,
) -> Result<usize, LmdbError> {
    let mut timestamps = Vec::new();
    let mut payloads = Vec::new();
    let mut chunk_bytes = 0_usize;
    let mut total_rows = 0_usize;
    let aborted_early = Cell::new(false);

    store.walk_from_with_max_ts(
        series_key,
        0,
        |max_ts| {
            if cancelled.load(Ordering::Acquire) {
                aborted_early.set(true);
                return Ok(());
            }
            match max_ts {
                Some(ts) => match i64::try_from(ts) {
                    Ok(_) => {
                        if chunk_tx
                            .blocking_send(SyncStreamMsg::Preflight(Ok(Some(ts))))
                            .is_err()
                        {
                            aborted_early.set(true);
                        }
                        Ok(())
                    }
                    Err(_) => {
                        let msg = format!("timestamp overflow for postgres i64: {ts}");
                        let _ = chunk_tx.blocking_send(SyncStreamMsg::Preflight(Err(
                            LmdbError::Validation(msg.clone()),
                        )));
                        aborted_early.set(true);
                        Err(LmdbError::Validation(msg))
                    }
                },
                None => {
                    if chunk_tx
                        .blocking_send(SyncStreamMsg::Preflight(Ok(None)))
                        .is_err()
                    {
                        aborted_early.set(true);
                    }
                    Ok(())
                }
            }
        },
        |ts, raw| {
            if aborted_early.get() || cancelled.load(Ordering::Acquire) {
                aborted_early.set(true);
                return Ok(ControlFlow::Break(()));
            }
            let ts_i64 = i64::try_from(ts).map_err(|_| {
                LmdbError::Validation(format!("timestamp overflow for postgres i64: {ts}"))
            })?;
            let item_bytes = row_wire_bytes(raw.len());
            if should_flush_chunk(
                timestamps.len(),
                chunk_bytes,
                item_bytes,
                chunk_size,
                max_chunk_bytes,
            ) {
                let batch = (
                    std::mem::take(&mut timestamps),
                    std::mem::take(&mut payloads),
                );
                chunk_bytes = 0;
                if chunk_tx.blocking_send(SyncStreamMsg::Chunk(batch)).is_err() {
                    aborted_early.set(true);
                    return Ok(ControlFlow::Break(()));
                }
            }
            timestamps.push(ts_i64);
            payloads.push(raw.to_vec());
            chunk_bytes = chunk_bytes.saturating_add(item_bytes);
            total_rows = total_rows.saturating_add(1);
            Ok(ControlFlow::Continue(()))
        },
    )?;

    if !aborted_early.get() && !cancelled.load(Ordering::Acquire) {
        if !timestamps.is_empty()
            && chunk_tx
                .blocking_send(SyncStreamMsg::Chunk((timestamps, payloads)))
                .is_err()
        {
            aborted_early.set(true);
        }
        if !aborted_early.get() && !cancelled.load(Ordering::Acquire) {
            let _ = chunk_tx.blocking_send(SyncStreamMsg::Finish(total_rows));
        }
    }
    Ok(total_rows)
}

fn drive_restore_batches(
    store: &LmdbTimeseriesStore,
    series_key: &str,
    allow_empty_overwrite: bool,
    mut batch_rx: mpsc::Receiver<RestoreStreamMsg>,
    cancelled: &AtomicBool,
) -> Result<usize, LmdbError> {
    store.restore_series_from_batches(series_key, allow_empty_overwrite, |push_batch| {
        while let Some(msg) = batch_rx.blocking_recv() {
            if cancelled.load(Ordering::Acquire) {
                return Ok(false);
            }
            match msg {
                RestoreStreamMsg::Batch(batch) => {
                    if !batch.is_empty() {
                        push_batch(batch.as_slice())?;
                    }
                }
                RestoreStreamMsg::Finish => {
                    return Ok(!cancelled.load(Ordering::Acquire));
                }
            }
        }
        // Channel closed before receiving explicit Finish (error or caller drop).
        Ok(false)
    })
}

fn row_wire_bytes(payload_len: usize) -> usize {
    payload_len.saturating_add(ROW_FRAME_OVERHEAD_BYTES)
}

fn should_flush_chunk(
    current_rows: usize,
    current_bytes: usize,
    next_item_bytes: usize,
    chunk_size: usize,
    max_chunk_bytes: usize,
) -> bool {
    current_rows > 0
        && (current_rows >= chunk_size
            || current_bytes.saturating_add(next_item_bytes) > max_chunk_bytes)
}

fn fetch_batch_len(chunk_size: usize) -> Result<i32, LmdbError> {
    if chunk_size == 0 {
        return Err(LmdbError::Validation("chunk_size must be >= 1".to_string()));
    }
    i32::try_from(chunk_size).map_err(|_| {
        LmdbError::Validation(format!(
            "chunk_size {chunk_size} exceeds postgres FETCH limit {}",
            i32::MAX
        ))
    })
}

fn decode_postgres_row(row: &tokio_postgres::Row) -> Result<(u64, Vec<u8>), LmdbError> {
    let ts_i64: i64 = row.try_get(0).map_err(|source| LmdbError::Postgres {
        context: "postgres row timestamp decode failed".to_string(),
        source,
    })?;
    let ts_u64 = u64::try_from(ts_i64).map_err(|_| {
        LmdbError::Validation(format!("postgres row timestamp is negative: {ts_i64}"))
    })?;
    let payload: Vec<u8> = row.try_get(1).map_err(|source| LmdbError::Postgres {
        context: "postgres row payload decode failed".to_string(),
        source,
    })?;
    Ok((ts_u64, payload))
}

async fn replace_series_rows_nonblocking(
    store: &LmdbTimeseriesStore,
    series_key: String,
    rows: Vec<(u64, Vec<u8>)>,
    allow_empty_overwrite: bool,
) -> Result<usize, LmdbError> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));
    let store = store.clone();
    let writer_cancelled = Arc::clone(&cancelled);
    let handle = task::spawn_blocking(move || {
        store.restore_series_from_batches(
            series_key.as_str(),
            allow_empty_overwrite,
            |push_batch| {
                if writer_cancelled.load(Ordering::Acquire) {
                    return Ok(false);
                }
                if !rows.is_empty() {
                    push_batch(rows.as_slice())?;
                }
                Ok(!writer_cancelled.load(Ordering::Acquire))
            },
        )
    });
    let res = handle.await.map_err(|source| LmdbError::Join {
        context: "spawn_blocking restore_series_from_batches join failed".to_string(),
        source,
    })?;
    cancel_guard.disarm();
    res
}

fn validate_config(config: &PostgresTimeseriesConfig) -> Result<String, LmdbError> {
    if config.chunk_size == 0 {
        return Err(LmdbError::Validation("chunk_size must be >= 1".to_string()));
    }
    if config.max_chunk_bytes == 0 {
        return Err(LmdbError::Validation(
            "max_chunk_bytes must be >= 1".to_string(),
        ));
    }
    quote_table_identifier(config.table_name.as_str())
}

fn quote_table_identifier(raw: &str) -> Result<String, LmdbError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LmdbError::Validation("table_name is required".to_string()));
    }
    let parts = trimmed.split('.').collect::<Vec<_>>();
    if parts.len() > 2 {
        return Err(LmdbError::Validation(format!(
            "invalid table identifier: {raw}"
        )));
    }
    let mut quoted = Vec::with_capacity(parts.len());
    for part in parts {
        if part.is_empty()
            || part.len() > PG_MAX_IDENTIFIER_LEN
            || !part
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return Err(LmdbError::Validation(format!(
                "invalid table identifier: {raw}"
            )));
        }
        quoted.push(format!("\"{part}\""));
    }
    Ok(quoted.join("."))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;

    use heed::types::Bytes;
    use proptest::prelude::*;
    use tokio::sync::mpsc;

    use super::{
        CancelOnDrop, DEFAULT_POSTGRES_CHUNK_SIZE, DEFAULT_POSTGRES_MAX_CHUNK_BYTES,
        PostgresTimeseriesConfig, RestoreStreamMsg, SyncStreamMsg, drive_restore_batches,
        fetch_batch_len, produce_sync_chunks, quote_table_identifier,
        replace_series_rows_nonblocking, row_wire_bytes, should_flush_chunk, validate_config,
    };
    use crate::{
        DurabilityMode, LmdbError, LmdbTimeseriesStore, MAX_SERIES_KEY_BYTES, META_DB_NAME,
        RotationPolicy, StoreConfig, validate_series_key,
    };

    fn open_store(
        dir: &tempfile::TempDir,
        durability: DurabilityMode,
        max_future_skew_ms: Option<u64>,
    ) -> LmdbTimeseriesStore {
        open_store_with_config(
            dir,
            64 * 1024 * 1024,
            RotationPolicy::Forever,
            durability,
            max_future_skew_ms,
        )
    }

    fn open_store_with_config(
        dir: &tempfile::TempDir,
        map_size_bytes: usize,
        policy: RotationPolicy,
        durability: DurabilityMode,
        max_future_skew_ms: Option<u64>,
    ) -> LmdbTimeseriesStore {
        let mut cfg = StoreConfig::new("series", policy).with_durability(durability);
        cfg.map_size_bytes = map_size_bytes;
        if let Some(skew) = max_future_skew_ms {
            cfg = cfg.with_max_future_skew_ms(skew);
        }
        LmdbTimeseriesStore::open(dir.path(), cfg, "pg_sync_unit").expect("open store")
    }

    type DictMetaSnapshot = (
        BTreeMap<String, u64>,
        BTreeMap<u64, String>,
        Vec<(u32, u64)>,
    );

    fn inspect_dict_meta(store: &LmdbTimeseriesStore) -> DictMetaSnapshot {
        let env = store.env();
        let rtxn = env.read_txn().expect("meta read txn");
        let meta_db = env
            .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB_NAME))
            .expect("open meta db")
            .expect("meta db exists");
        let mut s2i = BTreeMap::new();
        let mut i2s = BTreeMap::new();
        let mut ni2 = Vec::new();
        for entry in meta_db.iter(&rtxn).expect("iter meta db") {
            let (k, v) = entry.expect("meta entry");
            if k.starts_with(b"s2i:") {
                let series_key = std::str::from_utf8(&k[8..]).expect("utf8 s2i key");
                let id = u64::from_be_bytes(v.try_into().expect("8-byte s2i value"));
                assert!(s2i.insert(series_key.to_string(), id).is_none());
            } else if k.starts_with(b"i2s:") {
                let id = u64::from_be_bytes(k[8..16].try_into().expect("8-byte i2s id"));
                let series_key = std::str::from_utf8(v).expect("utf8 i2s value");
                assert!(i2s.insert(id, series_key.to_string()).is_none());
            } else if k.starts_with(b"ni2:") {
                let db_id = u32::from_be_bytes(k[4..8].try_into().expect("4-byte db_id"));
                let next_id = u64::from_le_bytes(v.try_into().expect("8-byte ni2 value"));
                ni2.push((db_id, next_id));
            }
        }
        (s2i, i2s, ni2)
    }

    fn expected_retained_rows(
        input: &[(u64, Vec<u8>)],
        policy: RotationPolicy,
    ) -> Vec<(u64, Vec<u8>)> {
        let mut map = BTreeMap::new();
        for (ts, payload) in input {
            map.insert(*ts, payload.clone());
        }
        let mut rows: Vec<(u64, Vec<u8>)> = map.into_iter().collect();
        match policy {
            RotationPolicy::Forever => rows,
            RotationPolicy::Circular { max_count } => {
                if rows.len() > max_count {
                    rows.drain(0..rows.len() - max_count);
                }
                rows
            }
            RotationPolicy::MaxAgeMs { max_age_ms } => {
                if let Some(&(latest, _)) = rows.last() {
                    let cutoff = latest.saturating_sub(max_age_ms);
                    rows.retain(|(ts, _)| *ts >= cutoff);
                }
                rows
            }
        }
    }

    fn split_into_wire_batches(
        rows: &[(u64, Vec<u8>)],
        chunk_size: usize,
        max_chunk_bytes: usize,
    ) -> Vec<Vec<(u64, Vec<u8>)>> {
        let mut batches = Vec::new();
        let mut cur = Vec::new();
        let mut cur_bytes = 0_usize;
        for (ts, payload) in rows {
            let item_bytes = row_wire_bytes(payload.len());
            if should_flush_chunk(
                cur.len(),
                cur_bytes,
                item_bytes,
                chunk_size,
                max_chunk_bytes,
            ) {
                batches.push(std::mem::take(&mut cur));
                cur_bytes = 0;
            }
            cur.push((*ts, payload.clone()));
            cur_bytes = cur_bytes.saturating_add(item_bytes);
        }
        if !cur.is_empty() {
            batches.push(cur);
        }
        batches
    }

    #[test]
    fn quote_identifier_accepts_safe_names() {
        assert_eq!(
            quote_table_identifier("lmdb_timeseries").expect("quoted"),
            "\"lmdb_timeseries\""
        );
        assert_eq!(
            quote_table_identifier("public.lmdb_timeseries").expect("quoted"),
            "\"public\".\"lmdb_timeseries\""
        );
        let max_len = "a".repeat(63);
        assert_eq!(
            quote_table_identifier(&max_len).expect("63-char identifier"),
            format!("\"{max_len}\"")
        );
    }

    #[test]
    fn quote_identifier_rejects_unsafe_names() {
        let too_long = "a".repeat(64);
        let schema_too_long = format!("public.{}", "b".repeat(64));
        let bad = [
            "",
            "   ",
            "public.",
            ".tbl",
            "a.b.c",
            "my-table",
            "x;drop table y",
            "a.b.c-",
            too_long.as_str(),
            schema_too_long.as_str(),
        ];
        for name in bad {
            let err = quote_table_identifier(name).expect_err("should fail");
            let msg = err.to_string();
            assert!(
                msg.contains("invalid") || msg.contains("required"),
                "unexpected error for {name:?}: {msg}"
            );
        }
    }

    #[test]
    fn validate_series_key_enforces_503_byte_limit_empty_and_nul() {
        assert_eq!(MAX_SERIES_KEY_BYTES, 503);
        assert!(validate_series_key("  padded  ").is_ok());
        assert!(validate_series_key("padded").is_ok());
        assert!(validate_series_key("tenant-a:device-42:TempC").is_ok());
        assert!(matches!(
            validate_series_key(""),
            Err(LmdbError::Validation(_))
        ));
        assert!(matches!(
            validate_series_key("\0"),
            Err(LmdbError::Validation(_))
        ));
        assert!(matches!(
            validate_series_key("foo\0bar"),
            Err(LmdbError::Validation(_))
        ));

        let ascii_ok = "k".repeat(MAX_SERIES_KEY_BYTES);
        let ascii_too_long = "k".repeat(MAX_SERIES_KEY_BYTES + 1);
        assert!(validate_series_key(&ascii_ok).is_ok());
        assert!(matches!(
            validate_series_key(&ascii_too_long),
            Err(LmdbError::Validation(_))
        ));

        let utf8_ok = format!("{}z", "é".repeat(251));
        assert_eq!(utf8_ok.len(), MAX_SERIES_KEY_BYTES);
        let utf8_too_long = "é".repeat(252);
        assert_eq!(utf8_too_long.len(), MAX_SERIES_KEY_BYTES + 1);
        assert!(validate_series_key(&utf8_ok).is_ok());
        assert!(matches!(
            validate_series_key(&utf8_too_long),
            Err(LmdbError::Validation(_))
        ));
    }

    #[test]
    fn config_defaults_builders_and_validation() {
        let default_cfg = PostgresTimeseriesConfig::new("public.ts_data");
        assert_eq!(default_cfg.table_name, "public.ts_data");
        assert_eq!(default_cfg.chunk_size, DEFAULT_POSTGRES_CHUNK_SIZE);
        assert_eq!(
            default_cfg.max_chunk_bytes,
            DEFAULT_POSTGRES_MAX_CHUNK_BYTES
        );
        assert!(!default_cfg.allow_empty_overwrite);
        assert_eq!(
            validate_config(&default_cfg).expect("valid default config"),
            "\"public\".\"ts_data\""
        );

        let custom = default_cfg
            .clone()
            .with_chunk_size(128)
            .with_max_chunk_bytes(4096)
            .with_allow_empty_overwrite(true);
        assert_eq!(custom.chunk_size, 128);
        assert_eq!(custom.max_chunk_bytes, 4096);
        assert!(custom.allow_empty_overwrite);
        assert!(validate_config(&custom).is_ok());

        let zero_rows = default_cfg.clone().with_chunk_size(0);
        assert!(validate_config(&zero_rows).is_err());

        let zero_bytes = default_cfg.clone().with_max_chunk_bytes(0);
        assert!(validate_config(&zero_bytes).is_err());

        let bad_table = PostgresTimeseriesConfig::new("a.b.c");
        assert!(validate_config(&bad_table).is_err());
    }

    #[test]
    fn fetch_batch_len_rejects_zero_and_over_i32_max() {
        assert_eq!(fetch_batch_len(1).expect("1"), 1);
        assert_eq!(
            fetch_batch_len(i32::MAX as usize).expect("i32::MAX"),
            i32::MAX
        );
        assert!(matches!(fetch_batch_len(0), Err(LmdbError::Validation(_))));
        assert!(matches!(
            fetch_batch_len((i32::MAX as usize) + 1),
            Err(LmdbError::Validation(_))
        ));
    }

    #[test]
    fn cancel_on_drop_sets_flag_unless_disarmed() {
        let flag = Arc::new(AtomicBool::new(false));
        {
            let mut guard = CancelOnDrop::new(Arc::clone(&flag));
            guard.disarm();
        }
        assert!(!flag.load(Ordering::Acquire));

        {
            let _guard = CancelOnDrop::new(Arc::clone(&flag));
        }
        assert!(flag.load(Ordering::Acquire));
    }

    #[test]
    fn streaming_restore_rolls_back_when_channel_closes_after_batch_one() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "rollback:mid";
        let original = vec![(5, b"orig-1".to_vec()), (15, b"orig-2".to_vec())];
        store
            .upsert_batch_refs(key, &[(5, b"orig-1"), (15, b"orig-2")], |_, _, _| Ok(()))
            .expect("seed local");

        let (tx, rx) = mpsc::channel(4);
        tx.blocking_send(RestoreStreamMsg::Batch(vec![
            (10, b"new-1".to_vec()),
            (20, b"new-2".to_vec()),
        ]))
        .expect("send batch 1");
        // Drop without sending Finish to simulate a batch-2 fetch/decode error.
        drop(tx);

        let cancelled = AtomicBool::new(false);
        let err = drive_restore_batches(&store, key, false, rx, &cancelled)
            .expect_err("missing Finish must abort write txn");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("load local"), original);
    }

    #[test]
    fn streaming_restore_rolls_back_when_cancelled_before_finish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "rollback:cancel";
        let original = vec![(1, b"keep-a".to_vec()), (2, b"keep-b".to_vec())];
        store
            .upsert_batch_refs(key, &[(1, b"keep-a"), (2, b"keep-b")], |_, _, _| Ok(()))
            .expect("seed local");

        let (tx, rx) = mpsc::channel(4);
        let cancelled = AtomicBool::new(false);
        let cancel_guard = CancelOnDrop::new(Arc::new(AtomicBool::new(false)));
        tx.blocking_send(RestoreStreamMsg::Batch(vec![(100, b"temp".to_vec())]))
            .expect("send batch");
        tx.blocking_send(RestoreStreamMsg::Finish)
            .expect("send finish");
        drop(tx);
        drop(cancel_guard);
        // Simulate CancelOnDrop having fired before commit.
        cancelled.store(true, Ordering::Release);

        let err = drive_restore_batches(&store, key, true, rx, &cancelled)
            .expect_err("cancelled restore must abort");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("load local"), original);
    }

    #[test]
    fn streaming_restore_allows_large_historical_gaps_across_chunks_and_syncs_nosync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, Some(100));
        let key = "gap:series";

        let (tx, rx) = mpsc::channel(4);
        tx.blocking_send(RestoreStreamMsg::Batch(vec![
            (1_000, b"early-1".to_vec()),
            (1_050, b"early-2".to_vec()),
        ]))
        .expect("send batch 1");
        tx.blocking_send(RestoreStreamMsg::Batch(vec![
            (500_000, b"late-1".to_vec()),
            (999_999, b"late-2".to_vec()),
        ]))
        .expect("send batch 2");
        tx.blocking_send(RestoreStreamMsg::Finish)
            .expect("send finish");
        drop(tx);

        let cancelled = AtomicBool::new(false);
        let written = drive_restore_batches(&store, key, false, rx, &cancelled)
            .expect("historical gap across chunks must succeed");
        assert_eq!(written, 4);
        let expected = vec![
            (1_000, b"early-1".to_vec()),
            (1_050, b"early-2".to_vec()),
            (500_000, b"late-1".to_vec()),
            (999_999, b"late-2".to_vec()),
        ];
        assert_eq!(store.load_from(key, 0).expect("load"), expected);

        // Reopen from disk to confirm force_sync persisted the NoSync restore.
        let closing = store.prepare_for_closing();
        closing.wait();
        let reopened = open_store(&dir, DurabilityMode::Sync, Some(100));
        assert_eq!(reopened.load_from(key, 0).expect("load reopened"), expected);
    }

    #[test]
    fn restore_empty_overwrite_guard_works_for_streaming_and_non_streaming() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "empty:guard";
        let seeded = vec![(10, b"v1".to_vec()), (20, b"v2".to_vec())];
        store
            .upsert_batch_refs(key, &[(10, b"v1"), (20, b"v2")], |_, _, _| Ok(()))
            .expect("seed local");

        // Streaming with allow_empty_overwrite = false refuses and preserves local data.
        let (tx, rx) = mpsc::channel(2);
        tx.blocking_send(RestoreStreamMsg::Finish)
            .expect("send finish");
        drop(tx);
        let err = drive_restore_batches(&store, key, false, rx, &AtomicBool::new(false))
            .expect_err("must refuse empty streaming overwrite");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("intact"), seeded);

        // Non-streaming with allow_empty_overwrite = false refuses and preserves local data.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        let err = rt
            .block_on(replace_series_rows_nonblocking(
                &store,
                key.to_string(),
                Vec::new(),
                false,
            ))
            .expect_err("must refuse empty non-streaming overwrite");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("intact"), seeded);

        // Streaming with allow_empty_overwrite = true clears local data.
        let (tx, rx) = mpsc::channel(2);
        tx.blocking_send(RestoreStreamMsg::Finish)
            .expect("send finish");
        drop(tx);
        assert_eq!(
            drive_restore_batches(&store, key, true, rx, &AtomicBool::new(false))
                .expect("allowed empty streaming overwrite"),
            0
        );
        assert!(store.load_from(key, 0).expect("cleared").is_empty());

        // Re-seed and clear via non-streaming with allow_empty_overwrite = true.
        store
            .upsert_batch_refs(key, &[(10, b"v1"), (20, b"v2")], |_, _, _| Ok(()))
            .expect("re-seed");
        assert_eq!(
            rt.block_on(replace_series_rows_nonblocking(
                &store,
                key.to_string(),
                Vec::new(),
                true,
            ))
            .expect("allowed empty non-streaming overwrite"),
            0
        );
        assert!(store.load_from(key, 0).expect("cleared").is_empty());
    }

    #[test]
    fn produce_sync_chunks_accounts_for_wire_framing_overhead_on_empty_payloads() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "empty:payloads";
        let rows: Vec<(u64, &[u8])> = (0_u64..5).map(|i| (i * 10, b"".as_slice())).collect();
        store
            .upsert_batch_refs(key, &rows, |_, _, _| Ok(()))
            .expect("seed empty payloads");

        // Each 0-byte payload has 16 bytes of wire framing overhead, so
        // max_chunk_bytes = 32 must split 5 rows into chunks of [2, 2, 1].
        let (tx, mut rx) = mpsc::channel(16);
        let total = produce_sync_chunks(&store, key, 100, 32, &tx, &AtomicBool::new(false))
            .expect("produce chunks");
        drop(tx);
        assert_eq!(total, 5);

        let mut preflight_max = None;
        let mut chunk_sizes = Vec::new();
        let mut finished = None;
        while let Some(msg) = rx.blocking_recv() {
            match msg {
                SyncStreamMsg::Preflight(res) => preflight_max = Some(res.expect("preflight ok")),
                SyncStreamMsg::Chunk((ts, payloads)) => {
                    assert_eq!(ts.len(), payloads.len());
                    chunk_sizes.push(ts.len());
                }
                SyncStreamMsg::Finish(n) => finished = Some(n),
            }
        }
        assert_eq!(preflight_max, Some(Some(40)));
        assert_eq!(chunk_sizes, vec![2, 2, 1]);
        assert_eq!(finished, Some(5));

        // max_chunk_bytes = 1 must still emit one row per chunk without stalling.
        let (tx, mut rx) = mpsc::channel(16);
        let total = produce_sync_chunks(&store, key, 100, 1, &tx, &AtomicBool::new(false))
            .expect("produce 1-byte limit chunks");
        drop(tx);
        assert_eq!(total, 5);

        let mut single_chunk_sizes = Vec::new();
        while let Some(msg) = rx.blocking_recv() {
            if let SyncStreamMsg::Chunk((ts, _)) = msg {
                single_chunk_sizes.push(ts.len());
            }
        }
        assert_eq!(single_chunk_sizes, vec![1, 1, 1, 1, 1]);
    }

    #[test]
    fn produce_sync_chunks_rejects_overflow_timestamp_in_preflight() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "ovf:preflight";
        store
            .upsert_batch_refs(key, &[(10, b"ok"), (u64::MAX, b"boom")], |_, _, _| Ok(()))
            .expect("seed overflow");

        let (tx, mut rx) = mpsc::channel(8);
        let err = produce_sync_chunks(&store, key, 10, 1024, &tx, &AtomicBool::new(false))
            .expect_err("must reject u64::MAX");
        drop(tx);
        assert!(matches!(err, LmdbError::Validation(_)));

        let first = rx.blocking_recv().expect("preflight message");
        assert!(matches!(
            first,
            SyncStreamMsg::Preflight(Err(LmdbError::Validation(_)))
        ));
        assert!(rx.blocking_recv().is_none());
    }

    #[test]
    fn adversarial_streaming_restore_rollback_prevents_cache_poisoning_on_new_series() {
        enum AbortMode {
            ChannelClose,
            CancelledBeforeFinish,
            MapFullOnBatch2,
        }

        let cases = [
            (AbortMode::ChannelClose, DurabilityMode::NoSync),
            (AbortMode::ChannelClose, DurabilityMode::Sync),
            (AbortMode::CancelledBeforeFinish, DurabilityMode::NoSync),
            (AbortMode::CancelledBeforeFinish, DurabilityMode::Sync),
            (AbortMode::MapFullOnBatch2, DurabilityMode::NoSync),
            (AbortMode::MapFullOnBatch2, DurabilityMode::Sync),
        ];

        for (mode, durability) in cases {
            let dir = tempfile::tempdir().expect("tempdir");
            let map_size = match mode {
                AbortMode::MapFullOnBatch2 => 256 * 1024,
                _ => 64 * 1024 * 1024,
            };
            let store =
                open_store_with_config(&dir, map_size, RotationPolicy::Forever, durability, None);

            let alpha = "pg_uncommitted_alpha";
            let beta = "pg_committed_beta";
            let (tx, rx) = mpsc::channel(4);
            let cancelled = AtomicBool::new(false);

            // Batch 1 allocates series_id = 1 inside wtxn.
            tx.blocking_send(RestoreStreamMsg::Batch(vec![
                (100, b"v1".to_vec()),
                (200, b"v2".to_vec()),
            ]))
            .expect("send batch 1");

            match mode {
                AbortMode::ChannelClose => {
                    drop(tx);
                }
                AbortMode::CancelledBeforeFinish => {
                    tx.blocking_send(RestoreStreamMsg::Finish)
                        .expect("send finish");
                    drop(tx);
                    cancelled.store(true, Ordering::Release);
                }
                AbortMode::MapFullOnBatch2 => {
                    // Single 512 KiB value exceeds the 256 KiB LMDB map, forcing MDB_MAP_FULL.
                    tx.blocking_send(RestoreStreamMsg::Batch(vec![(
                        300,
                        vec![0xAB_u8; 512 * 1024],
                    )]))
                    .expect("send oversized batch 2");
                    tx.blocking_send(RestoreStreamMsg::Finish)
                        .expect("send finish");
                    drop(tx);
                }
            }

            let err = drive_restore_batches(&store, alpha, false, rx, &cancelled)
                .expect_err("aborted streaming restore must fail");
            match mode {
                AbortMode::MapFullOnBatch2 => {
                    assert!(
                        matches!(
                            err,
                            LmdbError::Heed {
                                source: heed::Error::Mdb(heed::MdbError::MapFull),
                                ..
                            }
                        ),
                        "expected MDB_MAP_FULL, got {err:?}"
                    );
                }
                AbortMode::ChannelClose | AbortMode::CancelledBeforeFinish => {
                    assert!(
                        matches!(err, LmdbError::Validation(_)),
                        "expected Validation abort error, got {err:?}"
                    );
                }
            }

            // Dictionary must be completely untouched after rollback.
            let (s2i, i2s, ni2) = inspect_dict_meta(&store);
            assert!(s2i.is_empty(), "expected zero s2i entries, got {s2i:?}");
            assert!(i2s.is_empty(), "expected zero i2s entries, got {i2s:?}");
            assert!(ni2.is_empty(), "expected zero ni2 entries, got {ni2:?}");

            // Insert a different brand-new series; it must receive series_id = 1.
            store
                .upsert_sample(beta, 999, b"real", |_| Ok(()))
                .expect("insert beta");

            assert!(
                store.load_from(alpha, 0).expect("load alpha").is_empty(),
                "alpha must not see beta rows (series_cache poisoning)"
            );
            assert_eq!(store.max_timestamp(alpha).expect("alpha max_ts"), None);
            assert_eq!(
                store.load_from(beta, 0).expect("load beta"),
                vec![(999, b"real".to_vec())]
            );

            let (s2i, i2s, ni2) = inspect_dict_meta(&store);
            assert!(!s2i.contains_key(alpha), "alpha must have no s2i entry");
            assert_eq!(s2i.get(beta).copied(), Some(1));
            assert_eq!(i2s.get(&1).map(String::as_str), Some(beta));
            assert_eq!(ni2.len(), 1);
            assert_eq!(ni2[0].1, 2);

            // Reopen and verify persisted state matches in-memory state.
            store.prepare_for_closing().wait();
            let reopened =
                open_store_with_config(&dir, map_size, RotationPolicy::Forever, durability, None);
            assert!(
                reopened
                    .load_from(alpha, 0)
                    .expect("reopened alpha")
                    .is_empty()
            );
            assert_eq!(
                reopened.max_timestamp(alpha).expect("reopened max_ts"),
                None
            );
            assert_eq!(
                reopened.load_from(beta, 0).expect("reopened beta"),
                vec![(999, b"real".to_vec())]
            );

            // Later committing alpha must allocate series_id = 2 cleanly.
            let (tx, rx) = mpsc::channel(4);
            tx.blocking_send(RestoreStreamMsg::Batch(vec![(10, b"alpha-ok".to_vec())]))
                .expect("send alpha retry");
            tx.blocking_send(RestoreStreamMsg::Finish)
                .expect("send finish");
            drop(tx);
            assert_eq!(
                drive_restore_batches(&reopened, alpha, false, rx, &AtomicBool::new(false))
                    .expect("alpha retry commit"),
                1
            );
            assert_eq!(
                reopened.load_from(alpha, 0).expect("alpha after retry"),
                vec![(10, b"alpha-ok".to_vec())]
            );
            assert_eq!(
                reopened.load_from(beta, 0).expect("beta unaffected"),
                vec![(999, b"real".to_vec())]
            );
            let (s2i, i2s, ni2) = inspect_dict_meta(&reopened);
            assert_eq!(s2i.get(beta).copied(), Some(1));
            assert_eq!(s2i.get(alpha).copied(), Some(2));
            assert_eq!(i2s.get(&1).map(String::as_str), Some(beta));
            assert_eq!(i2s.get(&2).map(String::as_str), Some(alpha));
            assert_eq!(ni2[0].1, 3);
        }
    }

    #[test]
    fn zero_ghost_series_allocation_on_empty_rejected_and_invalid_operations() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");

        for i in 0..50 {
            let key = format!("ghost_series_{i:02}");

            // 0-row streaming restore with allow_empty_overwrite = false and true.
            for allow_empty in [false, true] {
                let (tx, rx) = mpsc::channel(2);
                tx.blocking_send(RestoreStreamMsg::Finish)
                    .expect("send finish");
                drop(tx);
                assert_eq!(
                    drive_restore_batches(&store, &key, allow_empty, rx, &AtomicBool::new(false))
                        .expect("empty restore on unseen key"),
                    0
                );

                assert_eq!(
                    rt.block_on(replace_series_rows_nonblocking(
                        &store,
                        key.clone(),
                        Vec::new(),
                        allow_empty,
                    ))
                    .expect("empty non-streaming restore on unseen key"),
                    0
                );
            }

            // Cancelled restore before pushing any batch.
            let (tx, rx) = mpsc::channel(2);
            drop(tx);
            assert!(matches!(
                drive_restore_batches(&store, &key, true, rx, &AtomicBool::new(false)),
                Err(LmdbError::Validation(_))
            ));

            // Sync / walk_from_with_max_ts on unseen key.
            let (tx, mut rx) = mpsc::channel(4);
            assert_eq!(
                produce_sync_chunks(&store, &key, 10, 1024, &tx, &AtomicBool::new(false))
                    .expect("sync unseen key"),
                0
            );
            drop(tx);
            assert!(matches!(
                rx.blocking_recv(),
                Some(SyncStreamMsg::Preflight(Ok(None)))
            ));
            assert!(matches!(rx.blocking_recv(), Some(SyncStreamMsg::Finish(0))));
            assert!(rx.blocking_recv().is_none());
        }

        // Invalid keys must also allocate nothing.
        let too_long = "k".repeat(MAX_SERIES_KEY_BYTES + 1);
        for bad in ["", "\0", "bad\0key", too_long.as_str()] {
            assert!(matches!(
                store.restore_series_from_batches(bad, true, |_| Ok(true)),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.walk_from_with_max_ts(
                    bad,
                    0,
                    |_| Ok(()),
                    |_, _| Ok(std::ops::ControlFlow::Continue(()))
                ),
                Err(LmdbError::Validation(_))
            ));
        }

        let (s2i, i2s, ni2) = inspect_dict_meta(&store);
        assert!(s2i.is_empty(), "ghost s2i entries found: {s2i:?}");
        assert!(i2s.is_empty(), "ghost i2s entries found: {i2s:?}");
        assert!(ni2.is_empty(), "ghost ni2 entries found: {ni2:?}");

        store.prepare_for_closing().wait();
        let reopened = open_store(&dir, DurabilityMode::Sync, None);
        let (s2i, i2s, ni2) = inspect_dict_meta(&reopened);
        assert!(s2i.is_empty());
        assert!(i2s.is_empty());
        assert!(ni2.is_empty());
    }

    #[test]
    fn boundary_series_keys_and_extreme_timestamps_roundtrip_and_preflight() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);

        let key_503_ascii = "a".repeat(MAX_SERIES_KEY_BYTES);
        let key_503_utf8 = format!("{}z", "é".repeat(251));
        assert_eq!(key_503_utf8.len(), MAX_SERIES_KEY_BYTES);
        let key_504_ascii = "a".repeat(MAX_SERIES_KEY_BYTES + 1);
        let key_504_utf8 = "é".repeat(252);
        assert_eq!(key_504_utf8.len(), MAX_SERIES_KEY_BYTES + 1);

        // 503-byte ASCII and UTF-8 keys round-trip with extreme valid timestamps (0 and i64::MAX).
        let valid_rows = vec![
            (0_u64, b"epoch-zero".to_vec()),
            (i64::MAX as u64, b"i64-max".to_vec()),
        ];
        for key in [
            key_503_ascii.as_str(),
            key_503_utf8.as_str(),
            "  spaced  ",
            "spaced",
        ] {
            let (tx, rx) = mpsc::channel(4);
            tx.blocking_send(RestoreStreamMsg::Batch(valid_rows.clone()))
                .expect("send valid batch");
            tx.blocking_send(RestoreStreamMsg::Finish)
                .expect("send finish");
            drop(tx);
            assert_eq!(
                drive_restore_batches(&store, key, false, rx, &AtomicBool::new(false))
                    .expect("503-byte restore"),
                2
            );

            let (tx, mut rx) = mpsc::channel(8);
            assert_eq!(
                produce_sync_chunks(&store, key, 10, 4096, &tx, &AtomicBool::new(false))
                    .expect("produce sync chunks"),
                2
            );
            drop(tx);
            match rx.blocking_recv().expect("preflight") {
                SyncStreamMsg::Preflight(Ok(Some(max_ts))) => {
                    assert_eq!(max_ts, i64::MAX as u64);
                }
                other => panic!(
                    "unexpected preflight: {}",
                    matches!(other, SyncStreamMsg::Finish(_))
                ),
            }
            match rx.blocking_recv().expect("chunk") {
                SyncStreamMsg::Chunk((ts, payloads)) => {
                    assert_eq!(ts, vec![0_i64, i64::MAX]);
                    assert_eq!(payloads, vec![b"epoch-zero".to_vec(), b"i64-max".to_vec()]);
                }
                _ => panic!("expected chunk"),
            }
            assert!(matches!(rx.blocking_recv(), Some(SyncStreamMsg::Finish(2))));
            assert!(rx.blocking_recv().is_none());
        }

        // 504-byte keys rejected everywhere.
        for bad_key in [key_504_ascii.as_str(), key_504_utf8.as_str(), "", "a\0b"] {
            assert!(matches!(
                validate_series_key(bad_key),
                Err(LmdbError::Validation(_))
            ));
            let (tx, rx) = mpsc::channel(2);
            drop(tx);
            assert!(matches!(
                drive_restore_batches(&store, bad_key, true, rx, &AtomicBool::new(false)),
                Err(LmdbError::Validation(_))
            ));
            let (tx, _rx) = mpsc::channel(2);
            assert!(matches!(
                produce_sync_chunks(&store, bad_key, 10, 1024, &tx, &AtomicBool::new(false)),
                Err(LmdbError::Validation(_))
            ));
        }

        // Overflow timestamps (i64::MAX as u64 + 1 and u64::MAX) fail closed in preflight.
        for (idx, bad_ts) in [((i64::MAX as u64) + 1), u64::MAX].into_iter().enumerate() {
            let ovf_key = format!("ovf_boundary_{idx}");
            let (tx, rx) = mpsc::channel(4);
            tx.blocking_send(RestoreStreamMsg::Batch(vec![
                (10, b"safe".to_vec()),
                (bad_ts, b"overflow".to_vec()),
            ]))
            .expect("send overflow batch");
            tx.blocking_send(RestoreStreamMsg::Finish)
                .expect("send finish");
            drop(tx);
            assert_eq!(
                drive_restore_batches(&store, &ovf_key, false, rx, &AtomicBool::new(false))
                    .expect("store accepts u64 timestamps"),
                2
            );

            let (tx, mut rx) = mpsc::channel(4);
            let err = produce_sync_chunks(&store, &ovf_key, 10, 4096, &tx, &AtomicBool::new(false))
                .expect_err("preflight must reject timestamp > i64::MAX");
            drop(tx);
            assert!(matches!(err, LmdbError::Validation(_)));
            assert!(matches!(
                rx.blocking_recv(),
                Some(SyncStreamMsg::Preflight(Err(LmdbError::Validation(_))))
            ));
            assert!(rx.blocking_recv().is_none());
        }

        // Reopen and verify exact persisted data and dictionary keys.
        store.prepare_for_closing().wait();
        let reopened = open_store(&dir, DurabilityMode::Sync, None);
        assert_eq!(
            reopened.load_from(&key_503_ascii, 0).expect("reopen ascii"),
            valid_rows
        );
        assert_eq!(
            reopened.load_from(&key_503_utf8, 0).expect("reopen utf8"),
            valid_rows
        );
        let (s2i, i2s, _) = inspect_dict_meta(&reopened);
        let ascii_id = *s2i.get(&key_503_ascii).expect("ascii s2i");
        let utf8_id = *s2i.get(&key_503_utf8).expect("utf8 s2i");
        let spaced_id = *s2i.get("  spaced  ").expect("spaced s2i");
        let trimmed_id = *s2i.get("spaced").expect("trimmed s2i");
        assert_ne!(spaced_id, trimmed_id);
        assert_eq!(
            i2s.get(&ascii_id).map(String::as_str),
            Some(key_503_ascii.as_str())
        );
        assert_eq!(
            i2s.get(&utf8_id).map(String::as_str),
            Some(key_503_utf8.as_str())
        );
    }

    #[test]
    fn concurrent_mvcc_snapshot_isolation_during_multi_chunk_restore_and_abort() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "hot_series";

        let pre_rows: Vec<(u64, Vec<u8>)> = (0_u64..200)
            .map(|i| (i, format!("pre-{i:04}").into_bytes()))
            .collect();
        let post_rows: Vec<(u64, Vec<u8>)> = (10_000_u64..10_150)
            .map(|i| (i, format!("post-{i:05}").into_bytes()))
            .collect();

        let (tx, rx) = mpsc::channel(4);
        tx.blocking_send(RestoreStreamMsg::Batch(pre_rows.clone()))
            .expect("seed pre");
        tx.blocking_send(RestoreStreamMsg::Finish)
            .expect("finish pre");
        drop(tx);
        assert_eq!(
            drive_restore_batches(&store, key, false, rx, &AtomicBool::new(false))
                .expect("seed pre rows"),
            pre_rows.len()
        );

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let stop_poller = Arc::new(AtomicBool::new(false));
        let poll_count = Arc::new(AtomicUsize::new(0));

        // Thread A: holds an RoTxn snapshot across Thread B's commit and Thread C's abort.
        let store_a = store.clone();
        let thread_a = thread::spawn(move || {
            let mut max_seen = None;
            let mut walked = Vec::new();
            store_a
                .walk_from_with_max_ts(
                    key,
                    0,
                    |max_ts| {
                        max_seen = max_ts;
                        entered_tx.send(()).expect("signal snapshot acquired");
                        release_rx.recv().expect("wait for mutations");
                        Ok(())
                    },
                    |ts, raw| {
                        walked.push((ts, raw.to_vec()));
                        Ok(std::ops::ControlFlow::Continue(()))
                    },
                )
                .expect("thread A walk");
            (max_seen, walked)
        });

        entered_rx.recv().expect("wait for Thread A snapshot");

        // Thread D: continuously reads during B's multi-batch write and C's aborted restore.
        let store_d = store.clone();
        let stop_d = Arc::clone(&stop_poller);
        let polls_d = Arc::clone(&poll_count);
        let expected_pre_d = pre_rows.clone();
        let expected_post_d = post_rows.clone();
        let thread_d = thread::spawn(move || {
            let mut saw_pre = false;
            let mut saw_post = false;
            while !stop_d.load(Ordering::Acquire) {
                let snap = store_d.load_from(key, 0).expect("poller load_from");
                if snap == expected_pre_d {
                    saw_pre = true;
                } else if snap == expected_post_d {
                    saw_post = true;
                } else {
                    panic!("observed torn or aborted snapshot of len {}", snap.len());
                }
                polls_d.fetch_add(1, Ordering::Relaxed);
                thread::yield_now();
            }
            (saw_pre, saw_post)
        });

        // Thread B: multi-batch atomic restore replacing pre_rows with post_rows.
        let store_b = store.clone();
        let post_for_b = post_rows.clone();
        let thread_b = thread::spawn(move || {
            let (tx, rx) = mpsc::channel(2);
            let writer = thread::spawn(move || {
                drive_restore_batches(&store_b, key, false, rx, &AtomicBool::new(false))
            });
            for chunk in post_for_b.chunks(25) {
                tx.blocking_send(RestoreStreamMsg::Batch(chunk.to_vec()))
                    .expect("send post chunk");
                thread::yield_now();
            }
            tx.blocking_send(RestoreStreamMsg::Finish)
                .expect("finish post");
            drop(tx);
            writer.join().expect("join writer B")
        });
        assert_eq!(
            thread_b
                .join()
                .expect("join thread B")
                .expect("B committed"),
            post_rows.len()
        );

        // Thread C: multi-batch restore attempting poison rows, then aborting without Finish.
        let store_c = store.clone();
        let thread_c = thread::spawn(move || {
            let (tx, rx) = mpsc::channel(2);
            let writer = thread::spawn(move || {
                drive_restore_batches(&store_c, key, false, rx, &AtomicBool::new(false))
            });
            for batch in 0..3_u64 {
                let poison = (0..10_u64)
                    .map(|i| (50_000 + batch * 10 + i, b"abort-poison".to_vec()))
                    .collect();
                tx.blocking_send(RestoreStreamMsg::Batch(poison))
                    .expect("send poison batch");
                thread::yield_now();
            }
            drop(tx);
            writer.join().expect("join writer C")
        });
        assert!(matches!(
            thread_c.join().expect("join thread C"),
            Err(LmdbError::Validation(_))
        ));

        stop_poller.store(true, Ordering::Release);
        let (_, saw_post) = thread_d.join().expect("join thread D");
        assert!(poll_count.load(Ordering::Relaxed) >= 1);
        assert!(saw_post || store.load_from(key, 0).expect("final post") == post_rows);

        // Release Thread A to finish iterating its original pre-restore snapshot.
        release_tx.send(()).expect("release Thread A");
        let (max_seen, walked) = thread_a.join().expect("join thread A");
        assert_eq!(max_seen, Some(199));
        assert_eq!(walked, pre_rows);

        assert_eq!(store.load_from(key, 0).expect("final load"), post_rows);
        store.prepare_for_closing().wait();
        let reopened = open_store(&dir, DurabilityMode::Sync, None);
        assert_eq!(
            reopened.load_from(key, 0).expect("reopened load"),
            post_rows
        );
    }

    fn policy_strategy() -> impl Strategy<Value = RotationPolicy> {
        prop_oneof![
            Just(RotationPolicy::Forever),
            (1_usize..=10).prop_map(|max_count| RotationPolicy::Circular { max_count }),
            (0_u64..=100).prop_map(|max_age_ms| RotationPolicy::MaxAgeMs { max_age_ms }),
        ]
    }

    fn rows_strategy(max_len: usize) -> impl Strategy<Value = Vec<(u64, Vec<u8>)>> {
        proptest::collection::vec(
            (0_u64..=200, proptest::collection::vec(any::<u8>(), 0..=256)),
            0..=max_len,
        )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn proptest_streaming_restore_and_chunk_splitter(
            seed_rows in rows_strategy(15),
            stream_rows in rows_strategy(60),
            chunk_size in 1_usize..=13,
            max_chunk_bytes in 1_usize..=128,
            policy in policy_strategy(),
            abort_at_chunk in prop::option::of(0_usize..=20),
        ) {
            let dir = tempfile::tempdir().expect("tempdir");
            let store = open_store_with_config(
                &dir,
                32 * 1024 * 1024,
                policy,
                DurabilityMode::NoSync,
                None,
            );
            let key = "fuzz:stream_series";

            // Seed pre-restore baseline rows.
            if !seed_rows.is_empty() {
                let (tx, rx) = mpsc::channel(4);
                tx.blocking_send(RestoreStreamMsg::Batch(seed_rows.clone()))
                    .expect("send seed");
                tx.blocking_send(RestoreStreamMsg::Finish)
                    .expect("finish seed");
                drop(tx);
                drive_restore_batches(&store, key, false, rx, &AtomicBool::new(false))
                    .expect("seed restore");
            }
            let expected_seed = expected_retained_rows(&seed_rows, policy);
            prop_assert_eq!(store.load_from(key, 0).expect("load seed"), expected_seed.clone());

            let batches = split_into_wire_batches(&stream_rows, chunk_size, max_chunk_bytes);
            let will_abort = matches!(abort_at_chunk, Some(idx) if idx < batches.len());

            if will_abort {
                let abort_idx = abort_at_chunk.expect("some");
                let (tx, rx) = mpsc::channel(batches.len().max(1) + 2);
                for batch in batches.iter().take(abort_idx + 1) {
                    tx.blocking_send(RestoreStreamMsg::Batch(batch.clone()))
                        .expect("send pre-abort batch");
                }
                // Drop without Finish to simulate mid-stream abort.
                drop(tx);
                let res = drive_restore_batches(&store, key, true, rx, &AtomicBool::new(false));
                prop_assert!(matches!(res, Err(LmdbError::Validation(_))));
                prop_assert_eq!(store.load_from(key, 0).expect("post-abort load"), expected_seed.clone());

                store.prepare_for_closing().wait();
                let reopened = open_store_with_config(
                    &dir,
                    32 * 1024 * 1024,
                    policy,
                    DurabilityMode::Sync,
                    None,
                );
                prop_assert_eq!(
                    reopened.load_from(key, 0).expect("reopened post-abort"),
                    expected_seed
                );
            } else {
                let (tx, rx) = mpsc::channel(batches.len().max(1) + 2);
                for batch in &batches {
                    tx.blocking_send(RestoreStreamMsg::Batch(batch.clone()))
                        .expect("send batch");
                }
                tx.blocking_send(RestoreStreamMsg::Finish)
                    .expect("send finish");
                drop(tx);

                let allow_empty = stream_rows.is_empty();
                let written = drive_restore_batches(
                    &store,
                    key,
                    allow_empty,
                    rx,
                    &AtomicBool::new(false),
                )
                .expect("restore commit");
                prop_assert_eq!(written, stream_rows.len());

                let expected = expected_retained_rows(&stream_rows, policy);
                prop_assert_eq!(store.load_from(key, 0).expect("load restored"), expected.clone());

                // Verify wire chunk splitter never loses, duplicates, or reorders a byte.
                let (tx, mut rx) = mpsc::channel(expected.len().max(1) + 4);
                let total = produce_sync_chunks(
                    &store,
                    key,
                    chunk_size,
                    max_chunk_bytes,
                    &tx,
                    &AtomicBool::new(false),
                )
                .expect("produce_sync_chunks");
                drop(tx);
                prop_assert_eq!(total, expected.len());

                let mut preflight = None;
                let mut reassembled = Vec::new();
                let mut finished = None;
                while let Some(msg) = rx.blocking_recv() {
                    match msg {
                        SyncStreamMsg::Preflight(res) => preflight = Some(res.expect("preflight ok")),
                        SyncStreamMsg::Chunk((ts, payloads)) => {
                            prop_assert!(!ts.is_empty());
                            prop_assert_eq!(ts.len(), payloads.len());
                            prop_assert!(ts.len() <= chunk_size);
                            let wire_bytes: usize = payloads
                                .iter()
                                .map(|p| row_wire_bytes(p.len()))
                                .sum();
                            prop_assert!(ts.len() == 1 || wire_bytes <= max_chunk_bytes);
                            for (t, p) in ts.into_iter().zip(payloads.into_iter()) {
                                reassembled.push((u64::try_from(t).expect("non-negative"), p));
                            }
                        }
                        SyncStreamMsg::Finish(n) => finished = Some(n),
                    }
                }
                let expected_max = expected.last().map(|(ts, _)| *ts);
                prop_assert_eq!(preflight, Some(expected_max));
                prop_assert_eq!(reassembled, expected.clone());
                prop_assert_eq!(finished, Some(expected.len()));

                // Reopen from disk and confirm persistence.
                store.prepare_for_closing().wait();
                let reopened = open_store_with_config(
                    &dir,
                    32 * 1024 * 1024,
                    policy,
                    DurabilityMode::Sync,
                    None,
                );
                prop_assert_eq!(
                    reopened.load_from(key, 0).expect("reopened restored"),
                    expected
                );
            }
        }
    }
}
