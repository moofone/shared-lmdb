//! Asynchronous PostgreSQL backup and restore helpers for [`LmdbTimeseriesStore`].
//!
//! Synchronizes a single timeseries from a coherent LMDB read snapshot into a
//! PostgreSQL table using bounded streaming chunks, canonical OID advisory
//! transaction locks, and pre-flight validation so remote rows are never wiped
//! on local errors. Restores stream rows incrementally via `query_raw`, defer
//! acquiring LMDB's exclusive writer lock until the first batch or end-of-stream
//! sentinel is ready, and execute inside a single atomic LMDB write transaction
//! that rolls back cleanly on any fetch error, decode error, or caller
//! cancellation.

use std::future::poll_fn;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures_core::Stream;
use tokio::sync::mpsc;
use tokio::task;

use crate::{LmdbError, LmdbTimeseriesStore, sanitize_for_log, validate_series_key};

/// Default maximum number of rows sent per PostgreSQL `INSERT` or streaming
/// restore batch.
pub const DEFAULT_POSTGRES_CHUNK_SIZE: usize = 5_000;
/// Default maximum cumulative wire-framed bytes sent per PostgreSQL `INSERT` or
/// streaming restore batch (16 MiB).
pub const DEFAULT_POSTGRES_MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024;
/// Maximum supported wire-framed bytes per PostgreSQL chunk (256 MiB).
///
/// Keeps `bytea[]` arrays safely below PostgreSQL's ~1 GiB varlena limit
/// (`0x3fffffff` bytes) and `i32` `Bind` wire-frame length limits.
pub const MAX_POSTGRES_CHUNK_BYTES: usize = 256 * 1024 * 1024;

const PG_MAX_IDENTIFIER_LEN: usize = 63;
const STREAM_CHANNEL_CAPACITY: usize = 4;
const STREAM_CHANNEL_BUDGET_BYTES: usize = 64 * 1024 * 1024;
const ROW_FRAME_OVERHEAD_BYTES: usize = 16;
const EMPTY_OVERWRITE_ERR: &str = "refusing to wipe non-empty postgres series from empty local store without allow_empty_overwrite";

fn stream_channel_capacity(max_chunk_bytes: usize) -> usize {
    (STREAM_CHANNEL_BUDGET_BYTES / max_chunk_bytes.max(1)).clamp(1, STREAM_CHANNEL_CAPACITY)
}

type SyncChunk = (Vec<i64>, Vec<Vec<u8>>);

enum SyncStreamMsg {
    Preflight(bool),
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

struct BlockingHandle<T> {
    handle: task::JoinHandle<Result<T, LmdbError>>,
    cancel_guard: CancelOnDrop,
    join_context: &'static str,
}

impl<T: Send + 'static> BlockingHandle<T> {
    fn spawn<F>(join_context: &'static str, f: F) -> Self
    where
        F: FnOnce(Arc<AtomicBool>) -> Result<T, LmdbError> + Send + 'static,
    {
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));
        let handle = task::spawn_blocking(move || f(cancelled));
        Self {
            handle,
            cancel_guard,
            join_context,
        }
    }

    async fn finish(mut self) -> Result<T, LmdbError> {
        let join_res = self.handle.await.map_err(|source| LmdbError::Join {
            context: self.join_context.to_string(),
            source,
        })?;
        self.cancel_guard.disarm();
        join_res
    }
}

fn spawn_sync_producer(
    store: &LmdbTimeseriesStore,
    series_key: String,
    chunk_size: usize,
    max_chunk_bytes: usize,
) -> (BlockingHandle<usize>, mpsc::Receiver<SyncStreamMsg>) {
    let (tx, rx) = mpsc::channel::<SyncStreamMsg>(stream_channel_capacity(max_chunk_bytes));
    let store = store.clone();
    let handle = BlockingHandle::spawn(
        "spawn_blocking sync producer join failed",
        move |cancelled| {
            produce_sync_chunks_with_limit(
                &store,
                series_key.as_str(),
                chunk_size,
                max_chunk_bytes,
                MAX_POSTGRES_CHUNK_BYTES,
                &tx,
                cancelled.as_ref(),
            )
        },
    );
    (handle, rx)
}

fn spawn_restore_writer(
    store: &LmdbTimeseriesStore,
    series_key: String,
    allow_empty_overwrite: bool,
    max_chunk_bytes: usize,
) -> (BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>) {
    let (tx, rx) = mpsc::channel::<RestoreStreamMsg>(stream_channel_capacity(max_chunk_bytes));
    let store = store.clone();
    let handle = BlockingHandle::spawn(
        "spawn_blocking streaming restore join failed",
        move |cancelled| {
            drive_restore_batches(
                &store,
                series_key.as_str(),
                allow_empty_overwrite,
                rx,
                cancelled.as_ref(),
            )
        },
    );
    (handle, tx)
}

/// Configuration controlling target table naming, batching, and safety guards
/// for PostgreSQL timeseries synchronization and restore.
#[derive(Debug, Clone)]
pub struct PostgresTimeseriesConfig {
    /// Target PostgreSQL table identifier (`table` or `schema.table`).
    pub table_name: String,
    /// Maximum number of rows per `INSERT` or streaming restore batch (must be `>= 1`).
    pub chunk_size: usize,
    /// Maximum cumulative wire-framed bytes per chunk (must be in
    /// `1..=MAX_POSTGRES_CHUNK_BYTES`).
    ///
    /// Accounts for per-row wire framing overhead (16 bytes per row) in
    /// addition to payload length. A single row exceeding this limit is still
    /// sent in its own one-row chunk to avoid stalling, up to
    /// [`MAX_POSTGRES_CHUNK_BYTES`].
    ///
    /// Bounded stream channels dynamically scale their slot capacity to stay
    /// within a ~64 MiB queued budget (`4` slots at the default 16 MiB chunk
    /// size, `2` at 32 MiB, and `1` for `64..=256 MiB`), so peak in-flight
    /// memory scales as `<= max(64 MiB, max_chunk_bytes) + 2 * max_chunk_bytes`
    /// across the queued channel plus the active producer and consumer chunks.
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

    /// Sets the maximum number of rows per `INSERT` or streaming restore batch.
    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    /// Sets the maximum cumulative wire-framed bytes per chunk.
    ///
    /// Both sync and streaming restore size their internal bounded `mpsc`
    /// channels dynamically against a 64 MiB queue budget (`16 MiB -> 4`
    /// queued chunks, `32 MiB -> 2`, `64..=256 MiB -> 1`), so peak in-flight
    /// memory is bounded by the queued channel budget plus one active chunk on
    /// the producer and one active chunk on the consumer.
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
/// `RoTxn` MVCC snapshot used to stream rows. Verifies every batch's affected
/// row count before committing. Returns the number of rows written.
///
/// Callers should configure PostgreSQL `statement_timeout` and `lock_timeout`
/// and wrap calls in `tokio::time::timeout` so network stalls cannot pin LMDB
/// read transactions indefinitely.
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

    let sync_outcome = async {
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

        let (producer_handle, mut producer_rx) =
            spawn_sync_producer(store, series_key.clone(), chunk_size, max_chunk_bytes);

        let stream_res = consume_sync_producer(
            &tx,
            &table,
            &series_key,
            remote_exists,
            config.allow_empty_overwrite,
            &mut producer_rx,
        )
        .await;

        drop(producer_rx);
        let producer_total = producer_handle.finish().await;
        match stream_res {
            Ok(outcome) => {
                producer_total?;
                Ok(outcome)
            }
            Err((err, prefer_producer_err)) => {
                if prefer_producer_err
                    && let Err(prod_err) = producer_total
                {
                    return Err(prod_err);
                }
                Err(err)
            }
        }
    }
    .await;

    match sync_outcome {
        Ok(Some(inserted_rows)) => {
            tx.commit().await.map_err(|source| LmdbError::Postgres {
                context: "postgres tx commit failed".to_string(),
                source,
            })?;
            Ok(inserted_rows)
        }
        Ok(None) => {
            let _ = tx.rollback().await;
            Ok(0)
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

enum PreflightOutcome {
    Noop,
    DeletedEmpty,
    FirstChunk(SyncChunk),
}

async fn consume_sync_preflight<F, Fut>(
    remote_exists: bool,
    allow_empty_overwrite: bool,
    producer_rx: &mut mpsc::Receiver<SyncStreamMsg>,
    delete_remote: F,
) -> Result<PreflightOutcome, (LmdbError, bool)>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), LmdbError>>,
{
    match producer_rx.recv().await {
        Some(SyncStreamMsg::Preflight(true)) => {}
        Some(SyncStreamMsg::Preflight(false)) => {
            if !remote_exists {
                return Ok(PreflightOutcome::Noop);
            }
            if !allow_empty_overwrite {
                return Err((
                    LmdbError::Validation(EMPTY_OVERWRITE_ERR.to_string()),
                    false,
                ));
            }
            delete_remote().await.map_err(|e| (e, false))?;
            return Ok(PreflightOutcome::DeletedEmpty);
        }
        None => {
            return Err((
                LmdbError::Validation(
                    "sync producer ended before preflight: channel closed".to_string(),
                ),
                true,
            ));
        }
        Some(_) => {
            return Err((
                LmdbError::Validation(
                    "sync producer ended before preflight: unexpected stream message".to_string(),
                ),
                true,
            ));
        }
    }

    // Peek the first post-preflight message before issuing DELETE so early
    // row-level validation errors (e.g. oversized payload) or malformed stream
    // messages abort without executing a rollback-only DELETE statement.
    match producer_rx.recv().await {
        Some(SyncStreamMsg::Chunk(chunk)) => Ok(PreflightOutcome::FirstChunk(chunk)),
        None => Err((
            LmdbError::Validation(
                "sync producer terminated before sending finish sentinel".to_string(),
            ),
            true,
        )),
        Some(SyncStreamMsg::Finish(total)) => Err((
            LmdbError::Validation(format!(
                "sync producer sent finish({total}) after preflight(true) without any data chunks"
            )),
            false,
        )),
        Some(SyncStreamMsg::Preflight(_)) => Err((
            LmdbError::Validation(
                "unexpected duplicate sync preflight message after preflight(true)".to_string(),
            ),
            false,
        )),
    }
}

async fn consume_sync_producer(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    series_key: &str,
    remote_exists: bool,
    allow_empty_overwrite: bool,
    producer_rx: &mut mpsc::Receiver<SyncStreamMsg>,
) -> Result<Option<usize>, (LmdbError, bool)> {
    let first_chunk =
        match consume_sync_preflight(remote_exists, allow_empty_overwrite, producer_rx, || {
            delete_series_rows(tx, table, series_key)
        })
        .await?
        {
            PreflightOutcome::Noop => return Ok(None),
            PreflightOutcome::DeletedEmpty => return Ok(Some(0)),
            PreflightOutcome::FirstChunk(chunk) => chunk,
        };

    delete_series_rows(tx, table, series_key)
        .await
        .map_err(|e| (e, false))?;

    let insert_sql = format!(
        "INSERT INTO {table} (series_key, timestamp_ms, payload) SELECT $1, item.timestamp_ms, item.payload FROM unnest($2::bigint[], $3::bytea[]) AS item(timestamp_ms, payload)"
    );
    let insert_stmt = tx.prepare(insert_sql.as_str()).await.map_err(|source| {
        (
            LmdbError::Postgres {
                context: "postgres prepare insert statement failed".to_string(),
                source,
            },
            false,
        )
    })?;

    let mut inserted_rows = 0_usize;
    let mut finished_total: Option<usize> = None;
    let mut next_msg = Some(SyncStreamMsg::Chunk(first_chunk));
    while let Some(msg) = next_msg {
        match msg {
            SyncStreamMsg::Chunk((timestamps, payloads)) => {
                let affected = tx
                    .execute(&insert_stmt, &[&series_key, &timestamps, &payloads])
                    .await
                    .map_err(|source| {
                        (
                            LmdbError::Postgres {
                                context: "postgres batch insert failed".to_string(),
                                source,
                            },
                            false,
                        )
                    })?;
                let expected = timestamps.len() as u64;
                if affected != expected {
                    return Err((
                        LmdbError::Validation(format!(
                            "postgres batch insert affected row mismatch: affected={affected}, expected={expected}"
                        )),
                        false,
                    ));
                }
                inserted_rows = inserted_rows.saturating_add(timestamps.len());
            }
            SyncStreamMsg::Finish(total_rows) => {
                finished_total = Some(total_rows);
                break;
            }
            SyncStreamMsg::Preflight(_) => {
                return Err((
                    LmdbError::Validation(
                        "unexpected duplicate sync preflight message".to_string(),
                    ),
                    false,
                ));
            }
        }
        next_msg = producer_rx.recv().await;
    }

    let Some(finished_total) = finished_total else {
        return Err((
            LmdbError::Validation(
                "sync producer terminated before sending finish sentinel".to_string(),
            ),
            true,
        ));
    };
    if inserted_rows != finished_total {
        return Err((
            LmdbError::Validation(format!(
                "sync row count mismatch: inserted={inserted_rows}, finished={finished_total}"
            )),
            false,
        ));
    }
    Ok(Some(inserted_rows))
}

/// Restores `series_key` from PostgreSQL into LMDB inside a single atomic
/// write transaction, streaming rows incrementally via `query_raw`, honoring
/// [`PostgresTimeseriesConfig::allow_empty_overwrite`], and rolling back if
/// the caller drops the future before commit.
///
/// Only `config.table_name` is validated strictly; `config.chunk_size` and
/// `config.max_chunk_bytes` are clamped to `>= 1` and
/// `1..=MAX_POSTGRES_CHUNK_BYTES` respectively. For strict config validation,
/// prefer [`restore_series_from_postgres_streaming`]. Returns the total number
/// of input rows processed from PostgreSQL (which may exceed the final retained
/// row count under [`crate::RotationPolicy::Circular`] or
/// [`crate::RotationPolicy::MaxAgeMs`]).
///
/// Acquiring LMDB's exclusive `RwTxn` is deferred until the first batch flushes
/// (or end-of-stream is reached), and once acquired is held across the
/// remainder of the stream to guarantee single-`RwTxn` atomic rollback.
/// Production callers MUST configure PostgreSQL `statement_timeout` (and
/// `lock_timeout`) and wrap calls in `tokio::time::timeout` so network stalls
/// cannot pin LMDB write transactions indefinitely.
pub async fn restore_series_from_postgres(
    store: &LmdbTimeseriesStore,
    client: &tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    validate_series_key(series_key)?;
    let table = quote_table_identifier(config.table_name.as_str())?;
    let chunk_size = config.chunk_size.max(1);
    let max_chunk_bytes = config.max_chunk_bytes.clamp(1, MAX_POSTGRES_CHUNK_BYTES);
    restore_from_client(
        store,
        client,
        series_key.to_string(),
        table.as_str(),
        chunk_size,
        max_chunk_bytes,
        config.allow_empty_overwrite,
    )
    .await
}

/// Streams `series_key` from PostgreSQL into LMDB using `query_raw` row
/// streaming and a single atomic LMDB write transaction so memory usage stays
/// strictly bounded by `chunk_size` and `max_chunk_bytes` regardless of total
/// series size.
///
/// Acquiring LMDB's exclusive `RwTxn` is deferred until the first batch flushes
/// (or end-of-stream sentinel is ready), and once acquired is held across the
/// remainder of the stream to guarantee single-`RwTxn` atomic rollback. Query
/// failures before any batch is flushed never block writers or acquire
/// `write_txn()`. Existing local rows for `series_key` are left untouched if
/// any fetch error, decode error, or caller cancellation occurs before the
/// explicit end-of-stream sentinel is received, or if the remote query returns
/// zero rows while [`PostgresTimeseriesConfig::allow_empty_overwrite`] is
/// `false`. Returns the total number of input rows processed from PostgreSQL.
///
/// Production callers MUST configure PostgreSQL `statement_timeout` (and
/// `lock_timeout`) and wrap calls in `tokio::time::timeout` so network stalls
/// cannot pin LMDB write transactions indefinitely.
pub async fn restore_series_from_postgres_streaming(
    store: &LmdbTimeseriesStore,
    client: &mut tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    validate_series_key(series_key)?;
    let table = validate_config(config)?;
    restore_from_client(
        store,
        client,
        series_key.to_string(),
        table.as_str(),
        config.chunk_size,
        config.max_chunk_bytes,
        config.allow_empty_overwrite,
    )
    .await
}

async fn restore_from_client(
    store: &LmdbTimeseriesStore,
    client: &tokio_postgres::Client,
    series_key: String,
    table: &str,
    chunk_size: usize,
    max_chunk_bytes: usize,
    allow_empty_overwrite: bool,
) -> Result<usize, LmdbError> {
    let sql = format!(
        "SELECT timestamp_ms, payload FROM {table} WHERE series_key = $1 ORDER BY timestamp_ms ASC"
    );
    let stream = client
        .query_raw(sql.as_str(), [&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres restore query failed".to_string(),
            source,
        })?;

    stream_rows_to_restore(
        chunk_size,
        max_chunk_bytes,
        stream,
        |source| LmdbError::Postgres {
            context: "postgres restore row fetch failed".to_string(),
            source,
        },
        decode_postgres_row,
        || spawn_restore_writer(store, series_key, allow_empty_overwrite, max_chunk_bytes),
    )
    .await
}

fn ensure_restore_writer<'a, F>(
    writer: &'a mut Option<(BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>)>,
    spawn_writer: &mut Option<F>,
) -> Option<&'a mpsc::Sender<RestoreStreamMsg>>
where
    F: FnOnce() -> (BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>),
{
    if writer.is_none() {
        let spawn = spawn_writer.take()?;
        *writer = Some(spawn());
    }
    writer.as_ref().map(|(_, tx)| tx)
}

async fn flush_restore_batch<F>(
    batch: &mut Vec<(u64, Vec<u8>)>,
    batch_bytes: &mut usize,
    writer: &mut Option<(BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>)>,
    spawn_writer: &mut Option<F>,
) -> bool
where
    F: FnOnce() -> (BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>),
{
    let to_send = std::mem::take(batch);
    *batch_bytes = 0;
    let Some(tx) = ensure_restore_writer(writer, spawn_writer) else {
        return false;
    };
    tx.send(RestoreStreamMsg::Batch(to_send)).await.is_ok()
}

async fn stream_rows_to_restore<S, T, E>(
    chunk_size: usize,
    max_chunk_bytes: usize,
    stream: S,
    map_stream_err: impl Fn(E) -> LmdbError,
    decode: impl Fn(&T) -> Result<(u64, Vec<u8>), LmdbError>,
    spawn_writer: impl FnOnce() -> (BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>),
) -> Result<usize, LmdbError>
where
    S: Stream<Item = Result<T, E>>,
{
    let mut writer: Option<(BlockingHandle<usize>, mpsc::Sender<RestoreStreamMsg>)> = None;
    let mut spawn_writer = Some(spawn_writer);
    let mut batch = Vec::new();
    let mut batch_bytes = 0_usize;
    let mut fetch_err: Option<LmdbError> = None;
    let mut writer_closed = false;

    {
        let mut stream = pin!(stream);
        while let Some(item_res) = poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
            let raw = match item_res {
                Ok(raw) => raw,
                Err(err) => {
                    fetch_err = Some(map_stream_err(err));
                    break;
                }
            };
            let item = match decode(&raw) {
                Ok(item) => item,
                Err(err) => {
                    fetch_err = Some(err);
                    break;
                }
            };
            let item_bytes = row_wire_bytes(item.1.len());
            if should_flush_chunk(
                batch.len(),
                batch_bytes,
                item_bytes,
                chunk_size,
                max_chunk_bytes,
            ) && !flush_restore_batch(
                &mut batch,
                &mut batch_bytes,
                &mut writer,
                &mut spawn_writer,
            )
            .await
            {
                writer_closed = true;
                break;
            }
            batch_bytes = batch_bytes.saturating_add(item_bytes);
            batch.push(item);
            if (batch.len() >= chunk_size || batch_bytes >= max_chunk_bytes)
                && !flush_restore_batch(
                    &mut batch,
                    &mut batch_bytes,
                    &mut writer,
                    &mut spawn_writer,
                )
                .await
            {
                writer_closed = true;
                break;
            }
        }
    }

    if fetch_err.is_none() && !writer_closed {
        let Some(tx) = ensure_restore_writer(&mut writer, &mut spawn_writer) else {
            return Err(LmdbError::Validation(
                "streaming restore finished without starting writer".to_string(),
            ));
        };
        let batch_ok = if batch.is_empty() {
            true
        } else {
            tx.send(RestoreStreamMsg::Batch(batch)).await.is_ok()
        };
        if batch_ok {
            let _ = tx.send(RestoreStreamMsg::Finish).await;
        }
    }

    let join_res = match writer {
        Some((handle, tx)) => {
            drop(tx);
            Some(handle.finish().await)
        }
        None => None,
    };

    if let Some(err) = fetch_err {
        return Err(err);
    }
    match join_res {
        Some(res) => res,
        None => Err(LmdbError::Validation(
            "streaming restore finished without starting writer".to_string(),
        )),
    }
}

async fn delete_series_rows(
    tx: &tokio_postgres::Transaction<'_>,
    table: &str,
    series_key: &str,
) -> Result<(), LmdbError> {
    let delete_sql = format!("DELETE FROM {table} WHERE series_key = $1");
    tx.execute(delete_sql.as_str(), &[&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres delete existing rows failed".to_string(),
            source,
        })?;
    Ok(())
}

fn produce_sync_chunks_with_limit(
    store: &LmdbTimeseriesStore,
    series_key: &str,
    chunk_size: usize,
    max_chunk_bytes: usize,
    max_row_payload_bytes: usize,
    chunk_tx: &mpsc::Sender<SyncStreamMsg>,
    cancelled: &AtomicBool,
) -> Result<usize, LmdbError> {
    let mut timestamps = Vec::new();
    let mut payloads = Vec::new();
    let mut chunk_bytes = 0_usize;
    let mut total_rows = 0_usize;

    store.walk_from_with_max_ts(
        series_key,
        0,
        |max_ts| {
            if cancelled.load(Ordering::Acquire) || chunk_tx.is_closed() {
                return Ok(());
            }
            match max_ts {
                Some(ts) => {
                    if i64::try_from(ts).is_err() {
                        return Err(LmdbError::Validation(format!(
                            "timestamp overflow for postgres i64: {ts}"
                        )));
                    }
                    let _ = chunk_tx.blocking_send(SyncStreamMsg::Preflight(true));
                    Ok(())
                }
                None => {
                    let _ = chunk_tx.blocking_send(SyncStreamMsg::Preflight(false));
                    Ok(())
                }
            }
        },
        |ts, raw| {
            if cancelled.load(Ordering::Acquire) || chunk_tx.is_closed() {
                return Ok(ControlFlow::Break(()));
            }
            let ts_i64 = i64::try_from(ts).map_err(|_| {
                LmdbError::Validation(format!("timestamp overflow for postgres i64: {ts}"))
            })?;
            if raw.len() > max_row_payload_bytes {
                return Err(LmdbError::Validation(format!(
                    "row payload exceeds maximum postgres chunk bytes: payload_len={}, max={max_row_payload_bytes}",
                    raw.len()
                )));
            }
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

    if !cancelled.load(Ordering::Acquire) && !chunk_tx.is_closed() {
        if !timestamps.is_empty()
            && chunk_tx
                .blocking_send(SyncStreamMsg::Chunk((timestamps, payloads)))
                .is_err()
        {
            return Ok(total_rows);
        }
        if !cancelled.load(Ordering::Acquire) && !chunk_tx.is_closed() {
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
    if cancelled.load(Ordering::Acquire) {
        return Err(LmdbError::Validation(format!(
            "restore cancelled for series_key={}",
            sanitize_for_log(series_key)
        )));
    }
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

fn validate_postgres_timestamp(ts_i64: i64) -> Result<u64, LmdbError> {
    u64::try_from(ts_i64)
        .map_err(|_| LmdbError::Validation(format!("postgres row timestamp is negative: {ts_i64}")))
}

fn decode_postgres_row_parts(
    timestamp_ms: u64,
    payload: &[u8],
    max_payload_bytes: usize,
) -> Result<(u64, Vec<u8>), LmdbError> {
    if payload.len() > max_payload_bytes {
        return Err(LmdbError::Validation(format!(
            "row payload at timestamp {timestamp_ms} ({} bytes) exceeds maximum allowed chunk byte budget ({max_payload_bytes})",
            payload.len()
        )));
    }
    Ok((timestamp_ms, payload.to_vec()))
}

fn decode_postgres_row_with_limit(
    row: &tokio_postgres::Row,
    max_payload_bytes: usize,
) -> Result<(u64, Vec<u8>), LmdbError> {
    let ts_i64: i64 = row.try_get(0).map_err(|source| LmdbError::Postgres {
        context: "postgres row timestamp decode failed".to_string(),
        source,
    })?;
    let timestamp_ms = validate_postgres_timestamp(ts_i64)?;
    let payload: &[u8] = row.try_get(1).map_err(|source| LmdbError::Postgres {
        context: "postgres row payload decode failed".to_string(),
        source,
    })?;
    decode_postgres_row_parts(timestamp_ms, payload, max_payload_bytes)
}

fn decode_postgres_row(row: &tokio_postgres::Row) -> Result<(u64, Vec<u8>), LmdbError> {
    decode_postgres_row_with_limit(row, MAX_POSTGRES_CHUNK_BYTES)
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
    if config.max_chunk_bytes > MAX_POSTGRES_CHUNK_BYTES {
        return Err(LmdbError::Validation(format!(
            "max_chunk_bytes exceeds MAX_POSTGRES_CHUNK_BYTES ({MAX_POSTGRES_CHUNK_BYTES})"
        )));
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
            "invalid table identifier: {}",
            sanitize_for_log(raw)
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
                "invalid table identifier: {}",
                sanitize_for_log(raw)
            )));
        }
        quoted.push(format!("\"{part}\""));
    }
    Ok(quoted.join("."))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use std::thread;
    use std::time::Duration;

    use futures_core::Stream;
    use proptest::prelude::*;
    use tokio::sync::mpsc;

    use super::{
        BlockingHandle, CancelOnDrop, DEFAULT_POSTGRES_MAX_CHUNK_BYTES, MAX_POSTGRES_CHUNK_BYTES,
        PostgresTimeseriesConfig, PreflightOutcome, RestoreStreamMsg, SyncStreamMsg,
        consume_sync_preflight, decode_postgres_row_parts, drive_restore_batches,
        produce_sync_chunks_with_limit, quote_table_identifier, row_wire_bytes, should_flush_chunk,
        spawn_restore_writer, stream_channel_capacity, stream_rows_to_restore, validate_config,
        validate_postgres_timestamp,
    };
    use crate::{DurabilityMode, LmdbError, LmdbTimeseriesStore, RotationPolicy, StoreConfig};

    struct VecStream<T>(VecDeque<Result<T, LmdbError>>);

    impl<T: Unpin> Stream for VecStream<T> {
        type Item = Result<T, LmdbError>;

        fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.get_mut().0.pop_front())
        }
    }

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

    fn feed_restore(
        store: &LmdbTimeseriesStore,
        key: &str,
        allow_empty: bool,
        batches: Vec<Vec<(u64, Vec<u8>)>>,
        send_finish: bool,
        cancelled: &AtomicBool,
    ) -> Result<usize, LmdbError> {
        let (tx, rx) = mpsc::channel(batches.len().max(1) + 2);
        for batch in batches {
            tx.blocking_send(RestoreStreamMsg::Batch(batch))
                .expect("send batch");
        }
        if send_finish {
            tx.blocking_send(RestoreStreamMsg::Finish)
                .expect("send finish");
        }
        drop(tx);
        drive_restore_batches(store, key, allow_empty, rx, cancelled)
    }

    struct CollectedSyncChunks {
        result: Result<usize, LmdbError>,
        preflight: Option<bool>,
        chunks: Vec<super::SyncChunk>,
        finished: Option<usize>,
    }

    fn collect_sync_chunks(
        store: &LmdbTimeseriesStore,
        key: &str,
        chunk_size: usize,
        max_chunk_bytes: usize,
        expected_cap: usize,
    ) -> CollectedSyncChunks {
        collect_sync_chunks_with_limit(
            store,
            key,
            chunk_size,
            max_chunk_bytes,
            MAX_POSTGRES_CHUNK_BYTES,
            expected_cap,
        )
    }

    fn collect_sync_chunks_with_limit(
        store: &LmdbTimeseriesStore,
        key: &str,
        chunk_size: usize,
        max_chunk_bytes: usize,
        max_row_payload_bytes: usize,
        expected_cap: usize,
    ) -> CollectedSyncChunks {
        collect_sync_chunks_inner(expected_cap, |tx| {
            produce_sync_chunks_with_limit(
                store,
                key,
                chunk_size,
                max_chunk_bytes,
                max_row_payload_bytes,
                tx,
                &AtomicBool::new(false),
            )
        })
    }

    fn collect_sync_chunks_inner(
        expected_cap: usize,
        run: impl FnOnce(&mpsc::Sender<SyncStreamMsg>) -> Result<usize, LmdbError>,
    ) -> CollectedSyncChunks {
        let (tx, mut rx) = mpsc::channel(expected_cap.max(4));
        let result = run(&tx);
        drop(tx);

        let mut preflight = None;
        let mut chunks = Vec::new();
        let mut finished = None;
        while let Some(msg) = rx.blocking_recv() {
            match msg {
                SyncStreamMsg::Preflight(has_rows) => preflight = Some(has_rows),
                SyncStreamMsg::Chunk(c) => chunks.push(c),
                SyncStreamMsg::Finish(n) => finished = Some(n),
            }
        }
        CollectedSyncChunks {
            result,
            preflight,
            chunks,
            finished,
        }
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
        for name in [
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
        ] {
            let msg = quote_table_identifier(name)
                .expect_err("should fail")
                .to_string();
            assert!(
                msg.contains("invalid") || msg.contains("required"),
                "unexpected error for {name:?}: {msg}"
            );
        }

        // Control characters in invalid table names must be hex-sanitized against log injection.
        let injected = quote_table_identifier("bad\ntable")
            .expect_err("newline table rejected")
            .to_string();
        assert!(
            !injected.contains('\n'),
            "unsanitized newline: {injected:?}"
        );
        assert!(injected.contains("0x"), "expected hex encoding: {injected}");
    }

    #[test]
    fn drive_restore_batches_pre_cancelled_skips_write_txn() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        // Hold LMDB's exclusive write_txn on the current thread: if drive_restore_batches
        // tried to acquire write_txn() when already cancelled, this single-threaded call
        // would deadlock!
        let _active_wtxn = store.env().write_txn().expect("hold write txn");
        let (_tx, rx) = mpsc::channel(2);
        let cancelled = AtomicBool::new(true);
        let err = drive_restore_batches(&store, "pre_cancelled", false, rx, &cancelled)
            .expect_err("pre-cancelled restore must fail immediately");
        assert!(matches!(err, LmdbError::Validation(_)));
    }

    #[test]
    fn stream_channel_capacity_scales_with_chunk_bytes() {
        assert_eq!(stream_channel_capacity(0), 4);
        assert_eq!(stream_channel_capacity(1), 4);
        assert_eq!(stream_channel_capacity(1024), 4);
        assert_eq!(stream_channel_capacity(DEFAULT_POSTGRES_MAX_CHUNK_BYTES), 4);
        assert_eq!(stream_channel_capacity(32 * 1024 * 1024), 2);
        assert_eq!(stream_channel_capacity(64 * 1024 * 1024), 1);
        assert_eq!(stream_channel_capacity(128 * 1024 * 1024), 1);
        assert_eq!(stream_channel_capacity(MAX_POSTGRES_CHUNK_BYTES), 1);
    }

    #[test]
    fn validate_config_rejects_invalid_limits_and_tables() {
        let base = PostgresTimeseriesConfig::new("public.ts_data");
        assert_eq!(
            validate_config(&base).expect("valid"),
            "\"public\".\"ts_data\""
        );
        assert_eq!(
            validate_config(&base.clone().with_max_chunk_bytes(MAX_POSTGRES_CHUNK_BYTES))
                .expect("accepts MAX_POSTGRES_CHUNK_BYTES"),
            "\"public\".\"ts_data\""
        );
        assert!(matches!(
            validate_config(
                &base
                    .clone()
                    .with_max_chunk_bytes(MAX_POSTGRES_CHUNK_BYTES + 1)
            ),
            Err(LmdbError::Validation(_))
        ));
        assert!(validate_config(&base.clone().with_chunk_size(0)).is_err());
        assert!(validate_config(&base.clone().with_max_chunk_bytes(0)).is_err());
        assert!(validate_config(&PostgresTimeseriesConfig::new("a.b.c")).is_err());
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
    fn stream_rows_to_restore_flushes_strictly_on_max_chunk_bytes_and_handles_oversized_row() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");

        // 5 rows of 1000 bytes (1016 wire bytes each) with chunk_size = 5_000 and
        // max_chunk_bytes = 2_048 must flush into 3 batches: [2, 2, 1], each <= 2_048 bytes.
        let mut rows: Vec<Result<(u64, Vec<u8>), LmdbError>> = (0_u64..5)
            .map(|i| Ok((i * 10, vec![i as u8; 1000])))
            .collect();
        // Plus one oversized row (3_000 bytes) that must flush in its own 1-row batch.
        rows.push(Ok((9_000, vec![0xAB; 3_000])));

        let recorded = Arc::new(std::sync::Mutex::new(Vec::<Vec<(u64, Vec<u8>)>>::new()));
        let recorded_writer = Arc::clone(&recorded);

        let total = rt
            .block_on(stream_rows_to_restore(
                5_000,
                2_048,
                VecStream(rows.into()),
                |err| err,
                |row| Ok(row.clone()),
                move || {
                    let (tx, mut rx) = mpsc::channel::<RestoreStreamMsg>(8);
                    let handle = BlockingHandle::spawn("recorder", move |_| {
                        let mut count = 0_usize;
                        while let Some(msg) = rx.blocking_recv() {
                            match msg {
                                RestoreStreamMsg::Batch(batch) => {
                                    count += batch.len();
                                    recorded_writer
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(batch);
                                }
                                RestoreStreamMsg::Finish => return Ok(count),
                            }
                        }
                        Err(LmdbError::Validation("missing finish".to_string()))
                    });
                    (handle, tx)
                },
            ))
            .expect("streaming batch split");

        assert_eq!(total, 6);
        let batches = recorded.lock().unwrap_or_else(|e| e.into_inner());
        let sizes: Vec<usize> = batches.iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![2, 2, 1, 1]);
        for batch in batches.iter().take(3) {
            let wire_bytes: usize = batch.iter().map(|(_, p)| row_wire_bytes(p.len())).sum();
            assert!(
                wire_bytes <= 2_048,
                "batch exceeded max_chunk_bytes: {wire_bytes}"
            );
        }
        assert_eq!(batches[3][0].1.len(), 3_000);
    }

    #[test]
    fn stream_rows_to_restore_defers_lmdb_writer_lock_on_early_stream_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "deferred:lock";

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");

        // Hold LMDB's exclusive write_txn concurrently on the test thread. If
        // stream_rows_to_restore eagerly acquired write_txn(), this would deadlock.
        let _active_wtxn = store.env().write_txn().expect("hold active write txn");

        let cases = vec![
            // Fails before emitting any row.
            vec![Err(LmdbError::Validation("immediate error".to_string()))],
            // Emits one buffered row (below max_chunk_bytes), then fails before flushing.
            vec![
                Ok((10_u64, vec![1_u8; 64])),
                Err(LmdbError::Validation("mid-batch error".to_string())),
            ],
        ];

        for stream_items in cases {
            let writer_spawned = Arc::new(AtomicBool::new(false));
            let spawned_flag = Arc::clone(&writer_spawned);
            let err = rt
                .block_on(stream_rows_to_restore(
                    5_000,
                    16_384,
                    VecStream(stream_items.into()),
                    |e| e,
                    |r| Ok(r.clone()),
                    || {
                        spawned_flag.store(true, Ordering::Release);
                        spawn_restore_writer(&store, key.to_string(), false, 16_384)
                    },
                ))
                .expect_err("failing stream must return error");
            assert!(matches!(err, LmdbError::Validation(_)));
            assert!(
                !writer_spawned.load(Ordering::Acquire),
                "writer must not be spawned on early stream failure"
            );
        }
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

        let err = feed_restore(
            &store,
            key,
            false,
            vec![vec![(10, b"new-1".to_vec()), (20, b"new-2".to_vec())]],
            false,
            &AtomicBool::new(false),
        )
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

        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_guard = CancelOnDrop::new(Arc::clone(&cancelled));
        drop(cancel_guard);
        assert!(
            cancelled.load(Ordering::Acquire),
            "CancelOnDrop must set shared flag when dropped armed"
        );

        let err = feed_restore(
            &store,
            key,
            true,
            vec![vec![(100, b"temp".to_vec())]],
            true,
            cancelled.as_ref(),
        )
        .expect_err("cancelled restore must abort");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("load local"), original);
    }

    #[test]
    fn streaming_restore_allows_large_historical_gaps_across_chunks_and_syncs_nosync() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, Some(100));
        let key = "gap:series";

        let written = feed_restore(
            &store,
            key,
            false,
            vec![
                vec![(1_000, b"early-1".to_vec()), (1_050, b"early-2".to_vec())],
                vec![(500_000, b"late-1".to_vec()), (999_999, b"late-2".to_vec())],
            ],
            true,
            &AtomicBool::new(false),
        )
        .expect("historical gap across chunks must succeed");
        assert_eq!(written, 4);
        let expected = vec![
            (1_000, b"early-1".to_vec()),
            (1_050, b"early-2".to_vec()),
            (500_000, b"late-1".to_vec()),
            (999_999, b"late-2".to_vec()),
        ];
        assert_eq!(store.load_from(key, 0).expect("load"), expected);

        store.prepare_for_closing().wait();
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

        let err = feed_restore(&store, key, false, vec![], true, &AtomicBool::new(false))
            .expect_err("must refuse empty streaming overwrite");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("intact"), seeded);

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        let err = rt
            .block_on(stream_rows_to_restore(
                10,
                1024,
                VecStream(Vec::<Result<(u64, Vec<u8>), LmdbError>>::new().into()),
                |e| e,
                |r| Ok(r.clone()),
                || spawn_restore_writer(&store, key.to_string(), false, 1024),
            ))
            .expect_err("must refuse empty overwrite via stream_rows_to_restore");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(store.load_from(key, 0).expect("intact"), seeded);

        assert_eq!(
            feed_restore(&store, key, true, vec![], true, &AtomicBool::new(false))
                .expect("allowed empty streaming overwrite"),
            0
        );
        assert!(store.load_from(key, 0).expect("cleared").is_empty());

        store
            .upsert_batch_refs(key, &[(10, b"v1"), (20, b"v2")], |_, _, _| Ok(()))
            .expect("re-seed");
        assert_eq!(
            rt.block_on(stream_rows_to_restore(
                10,
                1024,
                VecStream(Vec::<Result<(u64, Vec<u8>), LmdbError>>::new().into()),
                |e| e,
                |r| Ok(r.clone()),
                || spawn_restore_writer(&store, key.to_string(), true, 1024),
            ))
            .expect("allowed empty overwrite via stream_rows_to_restore"),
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
        let out = collect_sync_chunks(&store, key, 100, 32, 16);
        assert_eq!(out.result.expect("produce chunks"), 5);
        assert_eq!(out.preflight, Some(true));
        let sizes: Vec<usize> = out.chunks.iter().map(|(ts, _)| ts.len()).collect();
        assert_eq!(sizes, vec![2, 2, 1]);
        assert_eq!(out.finished, Some(5));

        // max_chunk_bytes = 1 must still emit one row per chunk without stalling.
        let out = collect_sync_chunks(&store, key, 100, 1, 16);
        assert_eq!(out.result.expect("produce 1-byte limit chunks"), 5);
        let single_sizes: Vec<usize> = out.chunks.iter().map(|(ts, _)| ts.len()).collect();
        assert_eq!(single_sizes, vec![1, 1, 1, 1, 1]);
    }

    #[test]
    fn produce_sync_chunks_preflight_boundaries_and_overflow_timestamps() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);

        // Valid extreme timestamps: 0 and i64::MAX.
        let valid_key = "extreme:valid";
        let valid_rows = vec![
            (0_u64, b"epoch-zero".to_vec()),
            (i64::MAX as u64, b"i64-max".to_vec()),
        ];
        feed_restore(
            &store,
            valid_key,
            false,
            vec![valid_rows],
            true,
            &AtomicBool::new(false),
        )
        .expect("seed valid extremes");
        let out = collect_sync_chunks(&store, valid_key, 10, 4096, 8);
        assert_eq!(out.result.expect("valid preflight"), 2);
        assert_eq!(out.preflight, Some(true));
        assert_eq!(out.chunks.len(), 1);
        assert_eq!(out.chunks[0].0, vec![0_i64, i64::MAX]);
        assert_eq!(out.finished, Some(2));

        // Overflow timestamps (> i64::MAX) fail closed in preflight without emitting chunks.
        for (idx, bad_ts) in [((i64::MAX as u64) + 1), u64::MAX].into_iter().enumerate() {
            let ovf_key = format!("ovf:{idx}");
            store
                .upsert_batch_refs(
                    &ovf_key,
                    &[(10, b"ok"), (bad_ts, b"boom")],
                    |_, _, _| Ok(()),
                )
                .expect("seed overflow");
            let out = collect_sync_chunks(&store, &ovf_key, 10, 1024, 8);
            assert!(matches!(out.result, Err(LmdbError::Validation(_))));
            assert!(out.preflight.is_none());
            assert!(out.chunks.is_empty());
            assert!(out.finished.is_none());
        }
    }

    #[test]
    fn produce_sync_chunks_rejects_row_payload_exceeding_max_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);

        let exact_key = "payload:exact";
        let exact_payload = vec![0x11_u8; 64];
        store
            .upsert_sample(exact_key, 10, exact_payload.as_slice(), |_| Ok(()))
            .expect("seed exact payload");
        let ok = collect_sync_chunks_with_limit(&store, exact_key, 10, 1024, 64, 8);
        assert_eq!(ok.result.expect("exact limit allowed"), 1);
        assert_eq!(ok.preflight, Some(true));
        assert_eq!(ok.chunks.len(), 1);
        assert_eq!(ok.finished, Some(1));

        let over_key = "payload:over";
        let over_payload = vec![0x22_u8; 65];
        store
            .upsert_sample(over_key, 10, over_payload.as_slice(), |_| Ok(()))
            .expect("seed oversized payload");
        let err = collect_sync_chunks_with_limit(&store, over_key, 10, 1024, 64, 8);
        assert!(matches!(err.result, Err(LmdbError::Validation(_))));
        assert!(err.chunks.is_empty());
        assert!(err.finished.is_none());
    }

    #[test]
    fn adversarial_streaming_restore_rollback_prevents_cache_poisoning_on_new_series() {
        enum AbortMode {
            ChannelClose,
            CancelledBeforeFinish,
            MapFullOnBatch2,
        }

        for (mode, durability) in [
            (AbortMode::ChannelClose, DurabilityMode::NoSync),
            (AbortMode::ChannelClose, DurabilityMode::Sync),
            (AbortMode::CancelledBeforeFinish, DurabilityMode::NoSync),
            (AbortMode::CancelledBeforeFinish, DurabilityMode::Sync),
            (AbortMode::MapFullOnBatch2, DurabilityMode::NoSync),
            (AbortMode::MapFullOnBatch2, DurabilityMode::Sync),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let map_size = match mode {
                AbortMode::MapFullOnBatch2 => 256 * 1024,
                _ => 64 * 1024 * 1024,
            };
            let store =
                open_store_with_config(&dir, map_size, RotationPolicy::Forever, durability, None);

            let alpha = "pg_uncommitted_alpha";
            let beta = "pg_committed_beta";
            let cancelled = Arc::new(AtomicBool::new(false));
            let batch1 = vec![(100, b"v1".to_vec()), (200, b"v2".to_vec())];

            let (batches, send_finish) = match mode {
                AbortMode::ChannelClose => (vec![batch1], false),
                AbortMode::CancelledBeforeFinish => {
                    let guard = CancelOnDrop::new(Arc::clone(&cancelled));
                    drop(guard);
                    (vec![batch1], true)
                }
                AbortMode::MapFullOnBatch2 => {
                    (vec![batch1, vec![(300, vec![0xAB_u8; 512 * 1024])]], true)
                }
            };

            let err = feed_restore(
                &store,
                alpha,
                false,
                batches,
                send_finish,
                cancelled.as_ref(),
            )
            .expect_err("aborted streaming restore must fail");
            match mode {
                AbortMode::MapFullOnBatch2 => assert!(matches!(
                    err,
                    LmdbError::Heed {
                        source: heed::Error::Mdb(heed::MdbError::MapFull),
                        ..
                    }
                )),
                AbortMode::ChannelClose | AbortMode::CancelledBeforeFinish => {
                    assert!(matches!(err, LmdbError::Validation(_)));
                }
            }

            // Insert a different brand-new series; alpha must remain empty and isolated.
            store
                .upsert_sample(beta, 999, b"real", |_| Ok(()))
                .expect("insert beta");
            assert!(store.load_from(alpha, 0).expect("load alpha").is_empty());
            assert_eq!(store.max_timestamp(alpha).expect("alpha max_ts"), None);
            assert_eq!(
                store.load_from(beta, 0).expect("load beta"),
                vec![(999, b"real".to_vec())]
            );

            // Reopen and verify persisted state, then retry alpha cleanly.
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
                reopened.load_from(beta, 0).expect("reopened beta"),
                vec![(999, b"real".to_vec())]
            );

            assert_eq!(
                feed_restore(
                    &reopened,
                    alpha,
                    false,
                    vec![vec![(10, b"alpha-ok".to_vec())]],
                    true,
                    &AtomicBool::new(false),
                )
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
        }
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

        assert_eq!(
            feed_restore(
                &store,
                key,
                false,
                vec![pre_rows.clone()],
                true,
                &AtomicBool::new(false),
            )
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

        let store_d = store.clone();
        let stop_d = Arc::clone(&stop_poller);
        let polls_d = Arc::clone(&poll_count);
        let expected_pre_d = pre_rows.clone();
        let expected_post_d = post_rows.clone();
        let thread_d = thread::spawn(move || {
            let mut saw_post = false;
            while !stop_d.load(Ordering::Acquire) {
                let snap = store_d.load_from(key, 0).expect("poller load_from");
                if snap == expected_post_d {
                    saw_post = true;
                } else {
                    assert_eq!(
                        snap,
                        expected_pre_d,
                        "observed torn or aborted snapshot of len {}",
                        snap.len()
                    );
                }
                polls_d.fetch_add(1, Ordering::Relaxed);
                thread::yield_now();
            }
            saw_post
        });

        let store_b = store.clone();
        let post_chunks: Vec<Vec<(u64, Vec<u8>)>> =
            post_rows.chunks(25).map(<[_]>::to_vec).collect();
        let thread_b = thread::spawn(move || {
            feed_restore(
                &store_b,
                key,
                false,
                post_chunks,
                true,
                &AtomicBool::new(false),
            )
        });
        assert_eq!(
            thread_b
                .join()
                .expect("join thread B")
                .expect("B committed"),
            post_rows.len()
        );

        let store_c = store.clone();
        let poison_chunks: Vec<Vec<(u64, Vec<u8>)>> = (0..3_u64)
            .map(|batch| {
                (0..10_u64)
                    .map(|i| (50_000 + batch * 10 + i, b"abort-poison".to_vec()))
                    .collect()
            })
            .collect();
        let thread_c = thread::spawn(move || {
            feed_restore(
                &store_c,
                key,
                false,
                poison_chunks,
                false,
                &AtomicBool::new(false),
            )
        });
        assert!(matches!(
            thread_c.join().expect("join thread C"),
            Err(LmdbError::Validation(_))
        ));

        stop_poller.store(true, Ordering::Release);
        let saw_post = thread_d.join().expect("join thread D");
        assert!(poll_count.load(Ordering::Relaxed) >= 1);
        assert!(saw_post || store.load_from(key, 0).expect("final post") == post_rows);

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

    #[test]
    fn decode_postgres_row_parts_rejects_payload_exceeding_limit_and_negative_timestamp() {
        let exact = vec![0x42_u8; 64];
        assert_eq!(
            decode_postgres_row_parts(42, exact.as_slice(), 64).expect("exact limit allowed"),
            (42, exact)
        );

        let oversized = vec![0x99_u8; 65];
        let err = decode_postgres_row_parts(42, oversized.as_slice(), 64)
            .expect_err("oversized payload must be rejected");
        match err {
            LmdbError::Validation(msg) => assert_eq!(
                msg,
                "row payload at timestamp 42 (65 bytes) exceeds maximum allowed chunk byte budget (64)"
            ),
            other => panic!("expected Validation error, got {other:?}"),
        }

        let neg_err = validate_postgres_timestamp(-1).expect_err("negative timestamp rejected");
        assert!(matches!(neg_err, LmdbError::Validation(msg) if msg.contains("negative")));
    }

    #[test]
    fn consume_sync_preflight_rejects_non_chunk_after_preflight_true_without_delete() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");

        rt.block_on(async {
            for (label, second_msg, expected_prefer_producer) in [
                ("finish_zero", Some(SyncStreamMsg::Finish(0)), false),
                ("finish_nonzero", Some(SyncStreamMsg::Finish(5)), false),
                (
                    "dup_preflight_true",
                    Some(SyncStreamMsg::Preflight(true)),
                    false,
                ),
                (
                    "dup_preflight_false",
                    Some(SyncStreamMsg::Preflight(false)),
                    false,
                ),
                ("channel_closed", None, true),
            ] {
                let (tx, mut rx) = mpsc::channel(4);
                tx.send(SyncStreamMsg::Preflight(true))
                    .await
                    .expect("send preflight");
                if let Some(msg) = second_msg {
                    tx.send(msg).await.expect("send second msg");
                }
                drop(tx);

                let delete_called = Arc::new(AtomicBool::new(false));
                let delete_flag = Arc::clone(&delete_called);
                let res = consume_sync_preflight(true, true, &mut rx, || async {
                    delete_flag.store(true, Ordering::Release);
                    Ok(())
                })
                .await;

                let (err, prefer_producer) = match res {
                    Err(pair) => pair,
                    Ok(_) => panic!("case={label}: expected Err before delete"),
                };
                assert!(
                    matches!(err, LmdbError::Validation(_)),
                    "case={label}: expected Validation error, got {err:?}"
                );
                assert_eq!(
                    prefer_producer, expected_prefer_producer,
                    "case={label}: unexpected prefer_producer flag"
                );
                assert!(
                    !delete_called.load(Ordering::Acquire),
                    "case={label}: delete must not be called"
                );
            }

            // Valid Preflight(true) followed by Chunk returns FirstChunk without deleting yet.
            let (tx, mut rx) = mpsc::channel(4);
            tx.send(SyncStreamMsg::Preflight(true))
                .await
                .expect("send preflight");
            tx.send(SyncStreamMsg::Chunk((vec![7], vec![b"val".to_vec()])))
                .await
                .expect("send chunk");
            drop(tx);

            let delete_called = Arc::new(AtomicBool::new(false));
            let delete_flag = Arc::clone(&delete_called);
            let outcome = consume_sync_preflight(true, false, &mut rx, || async {
                delete_flag.store(true, Ordering::Release);
                Ok(())
            })
            .await
            .expect("valid preflight + chunk");
            assert!(matches!(
                outcome,
                PreflightOutcome::FirstChunk((ts, payloads))
                    if ts == vec![7] && payloads == vec![b"val".to_vec()]
            ));
            assert!(!delete_called.load(Ordering::Acquire));

            // Preflight(false) branches remain unchanged.
            let (tx, mut rx) = mpsc::channel(2);
            tx.send(SyncStreamMsg::Preflight(false))
                .await
                .expect("send preflight false");
            let delete_called = Arc::new(AtomicBool::new(false));
            let delete_flag = Arc::clone(&delete_called);
            let res = consume_sync_preflight(true, false, &mut rx, || async {
                delete_flag.store(true, Ordering::Release);
                Ok(())
            })
            .await;
            assert!(matches!(res, Err((LmdbError::Validation(_), false))));
            assert!(!delete_called.load(Ordering::Acquire));

            let (tx, mut rx) = mpsc::channel(2);
            tx.send(SyncStreamMsg::Preflight(false))
                .await
                .expect("send preflight false");
            let delete_called = Arc::new(AtomicBool::new(false));
            let delete_flag = Arc::clone(&delete_called);
            let outcome = consume_sync_preflight(true, true, &mut rx, || async {
                delete_flag.store(true, Ordering::Release);
                Ok(())
            })
            .await
            .expect("allowed empty overwrite");
            assert!(matches!(outcome, PreflightOutcome::DeletedEmpty));
            assert!(delete_called.load(Ordering::Acquire));

            let (tx, mut rx) = mpsc::channel(2);
            tx.send(SyncStreamMsg::Preflight(false))
                .await
                .expect("send preflight false");
            let delete_called = Arc::new(AtomicBool::new(false));
            let delete_flag = Arc::clone(&delete_called);
            let outcome = consume_sync_preflight(false, false, &mut rx, || async {
                delete_flag.store(true, Ordering::Release);
                Ok(())
            })
            .await
            .expect("empty local and remote noop");
            assert!(matches!(outcome, PreflightOutcome::Noop));
            assert!(!delete_called.load(Ordering::Acquire));
        });
    }

    #[test]
    fn stream_rows_to_restore_flushes_oversized_single_row_before_polling_next_row() {
        struct CheckFlushedStream {
            first: Option<(u64, Vec<u8>)>,
            flushed_rx: Pin<Box<tokio::sync::oneshot::Receiver<()>>>,
            deadline: Pin<Box<tokio::time::Sleep>>,
            saw_flush_before_next_poll: Arc<AtomicBool>,
        }

        impl Stream for CheckFlushedStream {
            type Item = Result<(u64, Vec<u8>), LmdbError>;

            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                let this = self.get_mut();
                if let Some(row) = this.first.take() {
                    return Poll::Ready(Some(Ok(row)));
                }
                if this.flushed_rx.as_mut().poll(cx).is_ready() {
                    this.saw_flush_before_next_poll
                        .store(true, Ordering::Release);
                    return Poll::Ready(None);
                }
                if this.deadline.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                Poll::Pending
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");

        // Cover both strictly oversized (`item_bytes > max_chunk_bytes`) and exact budget
        // (`item_bytes == max_chunk_bytes`) single rows.
        for (label, payload_len) in [("oversized", 200_usize), ("exact_budget", 84_usize)] {
            let (flushed_tx, flushed_rx) = tokio::sync::oneshot::channel();
            let saw_flush = Arc::new(AtomicBool::new(false));
            let saw_flush_check = Arc::clone(&saw_flush);
            let total = rt
                .block_on(async {
                    let stream = CheckFlushedStream {
                        first: Some((10, vec![0xAA; payload_len])),
                        flushed_rx: Box::pin(flushed_rx),
                        deadline: Box::pin(tokio::time::sleep(Duration::from_secs(2))),
                        saw_flush_before_next_poll: saw_flush,
                    };
                    stream_rows_to_restore(
                        5_000,
                        100,
                        stream,
                        |err| err,
                        |row| Ok(row.clone()),
                        move || {
                            let (tx, mut rx) = mpsc::channel::<RestoreStreamMsg>(8);
                            let handle = BlockingHandle::spawn("flush-check-writer", move |_| {
                                let mut flushed_tx = Some(flushed_tx);
                                let mut count = 0_usize;
                                while let Some(msg) = rx.blocking_recv() {
                                    match msg {
                                        RestoreStreamMsg::Batch(batch) => {
                                            count += batch.len();
                                            if let Some(done) = flushed_tx.take() {
                                                let _ = done.send(());
                                            }
                                        }
                                        RestoreStreamMsg::Finish => return Ok(count),
                                    }
                                }
                                Err(LmdbError::Validation("missing finish".to_string()))
                            });
                            (handle, tx)
                        },
                    )
                    .await
                })
                .expect("restore completes");

            assert_eq!(total, 1, "case={label}");
            assert!(
                saw_flush_check.load(Ordering::Acquire),
                "case={label}: single row with item_bytes >= max_chunk_bytes must flush before polling next stream item"
            );
        }
    }

    #[test]
    fn stream_rows_to_restore_timeout_cancellation_rolls_back_and_releases_writer_lock() {
        struct YieldThenPendingStream {
            items: VecDeque<(u64, Vec<u8>)>,
        }

        impl Stream for YieldThenPendingStream {
            type Item = Result<(u64, Vec<u8>), LmdbError>;

            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                if let Some(row) = self.get_mut().items.pop_front() {
                    return Poll::Ready(Some(Ok(row)));
                }
                let mut pending = std::pin::pin!(std::future::pending::<()>());
                let _ = pending.as_mut().poll(cx);
                Poll::Pending
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_store(&dir, DurabilityMode::NoSync, None);
        let key = "rollback:timeout";
        let original = vec![(1, b"orig-a".to_vec()), (2, b"orig-b".to_vec())];
        store
            .upsert_batch_refs(key, &[(1, b"orig-a"), (2, b"orig-b")], |_, _, _| Ok(()))
            .expect("seed original rows");

        // Emit 12 rows with chunk_size = 2 (6 batches > STREAM_CHANNEL_CAPACITY = 4)
        // so the writer task is guaranteed to have acquired LMDB's exclusive write_txn
        // and applied uncommitted writes before the stream stalls forever.
        let staged: VecDeque<(u64, Vec<u8>)> = (100_u64..112)
            .map(|ts| (ts, format!("staged-{ts}").into_bytes()))
            .collect();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");

        rt.block_on(async {
            let timed_out = tokio::time::timeout(
                Duration::from_millis(100),
                stream_rows_to_restore(
                    2,
                    16_384,
                    YieldThenPendingStream { items: staged },
                    |e| e,
                    |r| Ok(r.clone()),
                    || spawn_restore_writer(&store, key.to_string(), false, 16_384),
                ),
            )
            .await;
            assert!(
                timed_out.is_err(),
                "stalled stream must be cancelled by tokio::time::timeout"
            );

            // Subsequent write must succeed promptly without blocking on a leaked writer lock.
            let store_for_write = store.clone();
            let write_res = tokio::time::timeout(
                Duration::from_secs(2),
                tokio::task::spawn_blocking(move || {
                    store_for_write.upsert_sample(key, 999, b"after-cancel", |_| Ok(()))
                }),
            )
            .await
            .expect("upsert_sample must not block on a leaked writer lock")
            .expect("join upsert task");
            write_res.expect("upsert_sample after cancellation succeeds");
        });

        let mut expected = original;
        expected.push((999, b"after-cancel".to_vec()));
        assert_eq!(
            store.load_from(key, 0).expect("load after cancel"),
            expected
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

            if !seed_rows.is_empty() {
                feed_restore(
                    &store,
                    key,
                    false,
                    vec![seed_rows.clone()],
                    true,
                    &AtomicBool::new(false),
                )
                .expect("seed restore");
            }
            let expected_seed = expected_retained_rows(&seed_rows, policy);
            prop_assert_eq!(store.load_from(key, 0).expect("load seed"), expected_seed.clone());

            let batches = split_into_wire_batches(&stream_rows, chunk_size, max_chunk_bytes);
            let abort_idx = abort_at_chunk.filter(|&idx| idx < batches.len());

            if let Some(idx) = abort_idx {
                let res = feed_restore(
                    &store,
                    key,
                    true,
                    batches.into_iter().take(idx + 1).collect(),
                    false,
                    &AtomicBool::new(false),
                );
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
                let written = feed_restore(
                    &store,
                    key,
                    stream_rows.is_empty(),
                    batches,
                    true,
                    &AtomicBool::new(false),
                )
                .expect("restore commit");
                prop_assert_eq!(written, stream_rows.len());

                let expected = expected_retained_rows(&stream_rows, policy);
                prop_assert_eq!(store.load_from(key, 0).expect("load restored"), expected.clone());

                let out =
                    collect_sync_chunks(&store, key, chunk_size, max_chunk_bytes, expected.len() + 4);
                prop_assert_eq!(out.result.expect("produce_sync_chunks"), expected.len());

                let mut reassembled = Vec::new();
                for (ts, payloads) in out.chunks {
                    prop_assert!(!ts.is_empty());
                    prop_assert_eq!(ts.len(), payloads.len());
                    prop_assert!(ts.len() <= chunk_size);
                    let wire_bytes: usize = payloads.iter().map(|p| row_wire_bytes(p.len())).sum();
                    prop_assert!(ts.len() == 1 || wire_bytes <= max_chunk_bytes);
                    for (t, p) in ts.into_iter().zip(payloads.into_iter()) {
                        reassembled.push((u64::try_from(t).expect("non-negative"), p));
                    }
                }
                prop_assert_eq!(out.preflight, Some(!expected.is_empty()));
                prop_assert_eq!(reassembled, expected.clone());
                prop_assert_eq!(out.finished, Some(expected.len()));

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
