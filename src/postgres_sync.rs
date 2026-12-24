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

use crate::{LmdbError, LmdbTimeseriesStore, validate_series_key};

/// Default maximum number of rows sent per PostgreSQL `INSERT` or streaming
/// restore batch.
pub const DEFAULT_POSTGRES_CHUNK_SIZE: usize = 5_000;
/// Default maximum cumulative wire-framed bytes sent per PostgreSQL `INSERT` or
/// streaming restore batch (16 MiB).
pub const DEFAULT_POSTGRES_MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024;

const PG_MAX_IDENTIFIER_LEN: usize = 63;
const STREAM_CHANNEL_CAPACITY: usize = 4;
const ROW_FRAME_OVERHEAD_BYTES: usize = 16;
const EMPTY_OVERWRITE_ERR: &str = "refusing to wipe non-empty postgres series from empty local store without allow_empty_overwrite";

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

struct SyncProducer {
    handle: BlockingHandle<usize>,
    rx: mpsc::Receiver<SyncStreamMsg>,
}

impl SyncProducer {
    fn spawn(
        store: &LmdbTimeseriesStore,
        series_key: String,
        chunk_size: usize,
        max_chunk_bytes: usize,
    ) -> Self {
        let (tx, rx) = mpsc::channel::<SyncStreamMsg>(STREAM_CHANNEL_CAPACITY);
        let store = store.clone();
        let handle = BlockingHandle::spawn(
            "spawn_blocking sync producer join failed",
            move |cancelled| {
                produce_sync_chunks(
                    &store,
                    series_key.as_str(),
                    chunk_size,
                    max_chunk_bytes,
                    &tx,
                    cancelled.as_ref(),
                )
            },
        );
        Self { handle, rx }
    }

    async fn recv(&mut self) -> Option<SyncStreamMsg> {
        self.rx.recv().await
    }

    async fn finish(self) -> Result<usize, LmdbError> {
        drop(self.rx);
        self.handle.finish().await
    }
}

struct RestoreWriter {
    handle: BlockingHandle<usize>,
    tx: mpsc::Sender<RestoreStreamMsg>,
}

impl RestoreWriter {
    fn spawn(store: &LmdbTimeseriesStore, series_key: String, allow_empty_overwrite: bool) -> Self {
        let (tx, rx) = mpsc::channel::<RestoreStreamMsg>(STREAM_CHANNEL_CAPACITY);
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
        Self { handle, tx }
    }

    async fn send(&self, msg: RestoreStreamMsg) -> bool {
        self.tx.send(msg).await.is_ok()
    }

    async fn finish(self) -> Result<usize, LmdbError> {
        drop(self.tx);
        self.handle.finish().await
    }
}

/// Configuration controlling target table naming, batching, and safety guards
/// for PostgreSQL timeseries synchronization and restore.
#[derive(Debug, Clone)]
pub struct PostgresTimeseriesConfig {
    /// Target PostgreSQL table identifier (`table` or `schema.table`).
    pub table_name: String,
    /// Maximum number of rows per `INSERT` or streaming restore batch (must be `>= 1`).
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

    /// Sets the maximum number of rows per `INSERT` or streaming restore batch.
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

    let mut producer = SyncProducer::spawn(store, series_key.clone(), chunk_size, max_chunk_bytes);

    match producer.recv().await {
        Some(SyncStreamMsg::Preflight(Ok(Some(_max_ts)))) => {}
        Some(SyncStreamMsg::Preflight(Ok(None))) => {
            producer.finish().await?;
            if !remote_exists {
                return Ok(0);
            }
            if !config.allow_empty_overwrite {
                return Err(LmdbError::Validation(EMPTY_OVERWRITE_ERR.to_string()));
            }
            delete_series_rows(&tx, &table, &series_key).await?;
            tx.commit().await.map_err(|source| LmdbError::Postgres {
                context: "postgres tx commit failed".to_string(),
                source,
            })?;
            return Ok(0);
        }
        Some(SyncStreamMsg::Preflight(Err(err))) => {
            let _ = producer.finish().await;
            return Err(err);
        }
        other => {
            producer.finish().await?;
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

    if let Err(err) = delete_series_rows(&tx, &table, &series_key).await {
        let _ = producer.finish().await;
        return Err(err);
    }

    let insert_sql = format!(
        "INSERT INTO {table} (series_key, timestamp_ms, payload) SELECT $1, item.timestamp_ms, item.payload FROM unnest($2::bigint[], $3::bytea[]) AS item(timestamp_ms, payload)"
    );

    let mut insert_err: Option<LmdbError> = None;
    let mut inserted_rows = 0_usize;
    let mut finished_total: Option<usize> = None;
    while let Some(msg) = producer.recv().await {
        match msg {
            SyncStreamMsg::Chunk((timestamps, payloads)) => {
                let payload_refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
                match tx
                    .execute(
                        insert_sql.as_str(),
                        &[&series_key, &timestamps, &payload_refs],
                    )
                    .await
                {
                    Ok(affected) => {
                        let expected = timestamps.len() as u64;
                        if affected != expected {
                            insert_err = Some(LmdbError::Validation(format!(
                                "postgres batch insert affected row mismatch: affected={affected}, expected={expected}"
                            )));
                            break;
                        }
                        inserted_rows = inserted_rows.saturating_add(timestamps.len());
                    }
                    Err(source) => {
                        insert_err = Some(LmdbError::Postgres {
                            context: "postgres batch insert failed".to_string(),
                            source,
                        });
                        break;
                    }
                }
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

    let producer_total = producer.finish().await;
    if let Some(err) = insert_err {
        return Err(err);
    }
    let producer_total = producer_total?;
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
        return Err(LmdbError::Validation(EMPTY_OVERWRITE_ERR.to_string()));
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
/// Only `config.table_name` is validated because this helper fetches the entire
/// result set in one query without chunking. For very large series that exceed
/// available RAM, prefer [`restore_series_from_postgres_streaming`].
pub async fn restore_series_from_postgres(
    store: &LmdbTimeseriesStore,
    client: &tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    validate_series_key(series_key)?;
    let series_key = series_key.to_string();
    let table = quote_table_identifier(config.table_name.as_str())?;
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

/// Streams `series_key` from PostgreSQL into LMDB using `query_raw` row
/// streaming and a single atomic LMDB write transaction so memory usage stays
/// strictly bounded by `chunk_size` and `max_chunk_bytes` regardless of total
/// series size.
///
/// Acquiring LMDB's exclusive writer lock is deferred until the first full
/// batch or end-of-stream sentinel is ready, so query failures before any batch
/// is flushed never block writers or acquire `write_txn()`. Existing local rows
/// for `series_key` are left untouched if any fetch error, decode error, or
/// caller cancellation occurs before the explicit end-of-stream sentinel is
/// received, or if the remote query returns zero rows while
/// [`PostgresTimeseriesConfig::allow_empty_overwrite`] is `false`.
///
/// Once the LMDB write transaction commits and syncs, a transient disconnect
/// while committing the read-only PostgreSQL transaction is ignored so callers
/// do not see a false restore failure. Callers should configure PostgreSQL
/// `statement_timeout` and `lock_timeout` and wrap calls in
/// `tokio::time::timeout` so network stalls cannot pin LMDB write transactions
/// indefinitely.
pub async fn restore_series_from_postgres_streaming(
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
    let allow_empty_overwrite = config.allow_empty_overwrite;

    let tx = client
        .transaction()
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres streaming restore tx begin failed".to_string(),
            source,
        })?;

    let sql = format!(
        "SELECT timestamp_ms, payload FROM {table} WHERE series_key = $1 ORDER BY timestamp_ms ASC"
    );
    let stream = tx
        .query_raw(sql.as_str(), [&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres streaming restore query failed".to_string(),
            source,
        })?;

    let writer_key = series_key.clone();
    let total_rows = stream_rows_to_restore(
        chunk_size,
        max_chunk_bytes,
        stream,
        |source| LmdbError::Postgres {
            context: "postgres streaming restore row fetch failed".to_string(),
            source,
        },
        decode_postgres_row,
        || RestoreWriter::spawn(store, writer_key, allow_empty_overwrite),
    )
    .await?;

    // LMDB has already durably committed and force-synced the restored series;
    // ignore any transient disconnect on the read-only PostgreSQL tx commit.
    let _ = tx.commit().await;
    Ok(total_rows)
}

async fn ensure_writer_and_send<F>(
    writer: &mut Option<RestoreWriter>,
    spawn_writer: &mut Option<F>,
    msg: RestoreStreamMsg,
) -> bool
where
    F: FnOnce() -> RestoreWriter,
{
    let w = match writer {
        Some(w) => w,
        None => match spawn_writer.take() {
            Some(spawn) => writer.insert(spawn()),
            None => return false,
        },
    };
    w.send(msg).await
}

async fn stream_rows_to_restore<S, T, E>(
    chunk_size: usize,
    max_chunk_bytes: usize,
    stream: S,
    map_stream_err: impl Fn(E) -> LmdbError,
    decode: impl Fn(&T) -> Result<(u64, Vec<u8>), LmdbError>,
    spawn_writer: impl FnOnce() -> RestoreWriter,
) -> Result<usize, LmdbError>
where
    S: Stream<Item = Result<T, E>>,
{
    let mut writer: Option<RestoreWriter> = None;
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
            ) {
                let to_send = std::mem::take(&mut batch);
                batch_bytes = 0;
                if !ensure_writer_and_send(
                    &mut writer,
                    &mut spawn_writer,
                    RestoreStreamMsg::Batch(to_send),
                )
                .await
                {
                    writer_closed = true;
                    break;
                }
            }
            batch_bytes = batch_bytes.saturating_add(item_bytes);
            batch.push(item);
        }
    }

    if fetch_err.is_none() && !writer_closed {
        if !batch.is_empty()
            && !ensure_writer_and_send(
                &mut writer,
                &mut spawn_writer,
                RestoreStreamMsg::Batch(batch),
            )
            .await
        {
            writer_closed = true;
        }
        if !writer_closed {
            let _ =
                ensure_writer_and_send(&mut writer, &mut spawn_writer, RestoreStreamMsg::Finish)
                    .await;
        }
    }

    let join_res = match writer {
        Some(w) => Some(w.finish().await),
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
                        let msg = format!("timestamp overflow for postgres i64: {ts}");
                        let _ = chunk_tx.blocking_send(SyncStreamMsg::Preflight(Err(
                            LmdbError::Validation(msg.clone()),
                        )));
                        return Err(LmdbError::Validation(msg));
                    }
                    let _ = chunk_tx.blocking_send(SyncStreamMsg::Preflight(Ok(Some(ts))));
                    Ok(())
                }
                None => {
                    let _ = chunk_tx.blocking_send(SyncStreamMsg::Preflight(Ok(None)));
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
    let store = store.clone();
    BlockingHandle::spawn(
        "spawn_blocking restore_series_from_batches join failed",
        move |cancelled| {
            store.restore_series_from_batches(
                series_key.as_str(),
                allow_empty_overwrite,
                |push_batch| {
                    if cancelled.load(Ordering::Acquire) {
                        return Ok(false);
                    }
                    if !rows.is_empty() {
                        push_batch(rows.as_slice())?;
                    }
                    Ok(!cancelled.load(Ordering::Acquire))
                },
            )
        },
    )
    .finish()
    .await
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
    use std::collections::{BTreeMap, VecDeque};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use std::thread;

    use futures_core::Stream;
    use proptest::prelude::*;
    use tokio::sync::mpsc;

    use super::{
        BlockingHandle, CancelOnDrop, PostgresTimeseriesConfig, RestoreStreamMsg, RestoreWriter,
        SyncStreamMsg, drive_restore_batches, produce_sync_chunks, quote_table_identifier,
        replace_series_rows_nonblocking, row_wire_bytes, should_flush_chunk,
        stream_rows_to_restore, validate_config,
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
        preflight: Option<Result<Option<u64>, LmdbError>>,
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
        let (tx, mut rx) = mpsc::channel(expected_cap.max(4));
        let result = produce_sync_chunks(
            store,
            key,
            chunk_size,
            max_chunk_bytes,
            &tx,
            &AtomicBool::new(false),
        );
        drop(tx);

        let mut preflight = None;
        let mut chunks = Vec::new();
        let mut finished = None;
        while let Some(msg) = rx.blocking_recv() {
            match msg {
                SyncStreamMsg::Preflight(p) => preflight = Some(p),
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
    }

    #[test]
    fn validate_config_rejects_invalid_limits_and_tables() {
        let base = PostgresTimeseriesConfig::new("public.ts_data");
        assert_eq!(
            validate_config(&base).expect("valid"),
            "\"public\".\"ts_data\""
        );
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
                    RestoreWriter { handle, tx }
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
                        RestoreWriter::spawn(&store, key.to_string(), false)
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
            .block_on(replace_series_rows_nonblocking(
                &store,
                key.to_string(),
                Vec::new(),
                false,
            ))
            .expect_err("must refuse empty non-streaming overwrite");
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
        let out = collect_sync_chunks(&store, key, 100, 32, 16);
        assert_eq!(out.result.expect("produce chunks"), 5);
        assert!(matches!(out.preflight, Some(Ok(Some(40)))));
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
        assert!(matches!(out.preflight, Some(Ok(Some(ts))) if ts == i64::MAX as u64));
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
            assert!(matches!(out.preflight, Some(Err(LmdbError::Validation(_)))));
            assert!(out.chunks.is_empty());
            assert!(out.finished.is_none());
        }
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
                let expected_max = expected.last().map(|(ts, _)| *ts);
                prop_assert!(matches!(out.preflight, Some(Ok(m)) if m == expected_max));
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
