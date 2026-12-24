//! Asynchronous PostgreSQL backup and restore helpers for [`LmdbTimeseriesStore`].
//!
//! Synchronizes a single timeseries from a coherent LMDB read snapshot into a
//! PostgreSQL table using bounded streaming chunks, advisory transaction locks,
//! and pre-flight validation so remote rows are never wiped on local errors.

use std::ops::ControlFlow;

use tokio::sync::mpsc;
use tokio::task;

use crate::{DurabilityMode, LmdbError, LmdbTimeseriesStore};

/// Default maximum number of rows sent per PostgreSQL `INSERT` or `FETCH` batch.
pub const DEFAULT_POSTGRES_CHUNK_SIZE: usize = 5_000;
/// Default maximum cumulative payload bytes sent per PostgreSQL `INSERT` chunk (16 MiB).
pub const DEFAULT_POSTGRES_MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024;

const PG_MAX_IDENTIFIER_LEN: usize = 63;
const STREAM_CHANNEL_CAPACITY: usize = 4;

type SyncChunk = (Vec<i64>, Vec<Vec<u8>>);

/// Configuration controlling target table naming, batching, and safety guards
/// for PostgreSQL timeseries synchronization and restore.
#[derive(Debug, Clone)]
pub struct PostgresTimeseriesConfig {
    /// Target PostgreSQL table identifier (`table` or `schema.table`).
    pub table_name: String,
    /// Maximum number of rows per `INSERT` or cursor `FETCH` batch (must be `>= 1`).
    pub chunk_size: usize,
    /// Maximum cumulative payload bytes per `INSERT` chunk (must be `>= 1`).
    ///
    /// A single row whose payload exceeds this limit is still sent in its own
    /// one-row chunk to avoid stalling.
    pub max_chunk_bytes: usize,
    /// When `false` (default), [`sync_series_to_postgres`] refuses to delete an
    /// existing non-empty PostgreSQL series if the local LMDB store is empty.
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

    /// Sets the maximum cumulative payload bytes per `INSERT` chunk.
    pub fn with_max_chunk_bytes(mut self, max_chunk_bytes: usize) -> Self {
        self.max_chunk_bytes = max_chunk_bytes;
        self
    }

    /// Controls whether syncing an empty local series is allowed to delete
    /// existing rows for that series in PostgreSQL.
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
/// Acquires a transaction-scoped advisory lock per `(table, series_key)` so
/// concurrent syncs for the same series serialize cleanly. Returns the number
/// of rows written.
pub async fn sync_series_to_postgres(
    store: &LmdbTimeseriesStore,
    client: &mut tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    let series_key = validate_series_key(series_key)?.to_string();
    let table = validate_config(config)?;
    let chunk_size = config.chunk_size;
    let max_chunk_bytes = config.max_chunk_bytes;

    let max_ts = max_timestamp_nonblocking(store, series_key.clone()).await?;
    if let Some(ts) = max_ts {
        i64::try_from(ts).map_err(|_| {
            LmdbError::Validation(format!("timestamp overflow for postgres i64: {ts}"))
        })?;
    } else if !config.allow_empty_overwrite {
        let exists_sql = format!("SELECT EXISTS(SELECT 1 FROM {table} WHERE series_key = $1)");
        let row = client
            .query_one(exists_sql.as_str(), &[&series_key])
            .await
            .map_err(|source| LmdbError::Postgres {
                context: "postgres check existing series failed".to_string(),
                source,
            })?;
        let exists: bool = row.try_get(0).map_err(|source| LmdbError::Postgres {
            context: "postgres decode exists flag failed".to_string(),
            source,
        })?;
        if exists {
            return Err(LmdbError::Validation(
                "refusing to wipe non-empty postgres series from empty local store without allow_empty_overwrite"
                    .to_string(),
            ));
        }
        return Ok(0);
    }

    let tx = client
        .transaction()
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres tx begin failed".to_string(),
            source,
        })?;

    let lock_key = format!("{table}:{series_key}");
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        &[&lock_key],
    )
    .await
    .map_err(|source| LmdbError::Postgres {
        context: "postgres advisory lock failed".to_string(),
        source,
    })?;

    let delete_sql = format!("DELETE FROM {table} WHERE series_key = $1");
    tx.execute(delete_sql.as_str(), &[&series_key])
        .await
        .map_err(|source| LmdbError::Postgres {
            context: "postgres delete existing rows failed".to_string(),
            source,
        })?;

    if max_ts.is_none() {
        tx.commit().await.map_err(|source| LmdbError::Postgres {
            context: "postgres tx commit failed".to_string(),
            source,
        })?;
        return Ok(0);
    }

    let (chunk_tx, mut chunk_rx) = mpsc::channel::<SyncChunk>(STREAM_CHANNEL_CAPACITY);
    let producer_store = store.clone();
    let producer_key = series_key.clone();
    let producer = task::spawn_blocking(move || -> Result<usize, LmdbError> {
        let mut timestamps = Vec::new();
        let mut payloads = Vec::new();
        let mut chunk_bytes = 0_usize;
        let mut total_rows = 0_usize;
        let mut aborted_early = false;

        producer_store.walk_from(producer_key.as_str(), 0, |ts, raw| {
            let ts_i64 = i64::try_from(ts).map_err(|_| {
                LmdbError::Validation(format!("timestamp overflow for postgres i64: {ts}"))
            })?;
            if !timestamps.is_empty()
                && (timestamps.len() >= chunk_size
                    || chunk_bytes.saturating_add(raw.len()) > max_chunk_bytes)
            {
                let batch = (
                    std::mem::take(&mut timestamps),
                    std::mem::take(&mut payloads),
                );
                chunk_bytes = 0;
                if chunk_tx.blocking_send(batch).is_err() {
                    aborted_early = true;
                    return Ok(ControlFlow::Break(()));
                }
            }
            timestamps.push(ts_i64);
            payloads.push(raw.to_vec());
            chunk_bytes = chunk_bytes.saturating_add(raw.len());
            total_rows = total_rows.saturating_add(1);
            Ok(ControlFlow::Continue(()))
        })?;

        if !aborted_early && !timestamps.is_empty() {
            let _ = chunk_tx.blocking_send((timestamps, payloads));
        }
        Ok(total_rows)
    });

    let insert_sql = format!(
        "INSERT INTO {table} (series_key, timestamp_ms, payload) SELECT $1, item.timestamp_ms, item.payload FROM unnest($2::bigint[], $3::bytea[]) AS item(timestamp_ms, payload)"
    );

    let mut insert_err: Option<LmdbError> = None;
    let mut inserted_rows = 0_usize;
    while let Some((timestamps, payloads)) = chunk_rx.recv().await {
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
    drop(chunk_rx);

    let join_res = producer.await.map_err(|source| LmdbError::Join {
        context: "spawn_blocking sync producer join failed".to_string(),
        source,
    })?;

    if let Some(err) = insert_err {
        return Err(err);
    }
    let _total_rows = join_res?;

    tx.commit().await.map_err(|source| LmdbError::Postgres {
        context: "postgres tx commit failed".to_string(),
        source,
    })?;
    Ok(inserted_rows)
}

/// Restores `series_key` from PostgreSQL into LMDB inside a single atomic
/// write transaction.
///
/// For very large series that exceed available RAM, prefer
/// [`restore_series_from_postgres_streaming`].
pub async fn restore_series_from_postgres(
    store: &LmdbTimeseriesStore,
    client: &tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    let series_key = validate_series_key(series_key)?.to_string();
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
    let total = decoded.len();

    replace_series_rows_nonblocking(store, series_key, decoded).await?;
    Ok(total)
}

/// Streams `series_key` from PostgreSQL into LMDB using a server-side
/// `NO SCROLL CURSOR` so memory usage stays `O(chunk_size)` regardless of
/// total series size.
///
/// Existing local rows for `series_key` are cleared only after the cursor is
/// declared and either the first batch decodes successfully or an empty result
/// completes cleanly.
pub async fn restore_series_from_postgres_streaming(
    store: &LmdbTimeseriesStore,
    client: &mut tokio_postgres::Client,
    series_key: &str,
    config: &PostgresTimeseriesConfig,
) -> Result<usize, LmdbError> {
    let series_key = validate_series_key(series_key)?.to_string();
    let table = validate_config(config)?;
    let batch_len = i64::try_from(config.chunk_size).unwrap_or(i64::MAX);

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

    let (batch_tx, mut batch_rx) = mpsc::channel::<Vec<(u64, Vec<u8>)>>(STREAM_CHANNEL_CAPACITY);
    let writer_store = store.clone();
    let writer_key = series_key.clone();
    let writer = task::spawn_blocking(move || -> Result<usize, LmdbError> {
        let mut cleared = false;
        let mut total_rows = 0_usize;
        while let Some(batch) = batch_rx.blocking_recv() {
            if !cleared {
                writer_store.delete_range(writer_key.as_str(), ..)?;
                cleared = true;
            }
            if !batch.is_empty() {
                let refs: Vec<(u64, &[u8])> = batch
                    .iter()
                    .map(|(timestamp_ms, payload)| (*timestamp_ms, payload.as_slice()))
                    .collect();
                writer_store.upsert_batch_refs(
                    writer_key.as_str(),
                    refs.as_slice(),
                    |_, _, _| Ok(()),
                )?;
                total_rows = total_rows.saturating_add(batch.len());
            }
        }
        if cleared && writer_store.durability() != DurabilityMode::NoSync {
            writer_store.force_sync()?;
        }
        Ok(total_rows)
    });

    let fetch_sql = format!("FETCH {batch_len} FROM shared_lmdb_restore_cur");
    let mut fetch_err: Option<LmdbError> = None;
    let mut fetched_any = false;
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
        fetched_any = true;
        let mut batch = Vec::with_capacity(rows.len());
        for row in rows {
            match decode_postgres_row(&row) {
                Ok(item) => batch.push(item),
                Err(err) => {
                    fetch_err = Some(err);
                    break;
                }
            }
        }
        if fetch_err.is_some() {
            break;
        }
        if batch_tx.send(batch).await.is_err() {
            writer_closed = true;
            break;
        }
    }

    if fetch_err.is_none() && !fetched_any && !writer_closed {
        let _ = batch_tx.send(Vec::new()).await;
    }
    drop(batch_tx);

    let join_res = writer.await.map_err(|source| LmdbError::Join {
        context: "spawn_blocking streaming restore join failed".to_string(),
        source,
    })?;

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

async fn max_timestamp_nonblocking(
    store: &LmdbTimeseriesStore,
    series_key: String,
) -> Result<Option<u64>, LmdbError> {
    let store = store.clone();
    task::spawn_blocking(move || store.max_timestamp(series_key.as_str()))
        .await
        .map_err(|source| LmdbError::Join {
            context: "spawn_blocking max_timestamp join failed".to_string(),
            source,
        })?
}

async fn replace_series_rows_nonblocking(
    store: &LmdbTimeseriesStore,
    series_key: String,
    rows: Vec<(u64, Vec<u8>)>,
) -> Result<(), LmdbError> {
    let store = store.clone();
    task::spawn_blocking(move || {
        let refs = rows
            .iter()
            .map(|(timestamp_ms, payload)| (*timestamp_ms, payload.as_slice()))
            .collect::<Vec<_>>();
        store.replace_history(series_key.as_str(), refs)?;
        if store.durability() != DurabilityMode::NoSync {
            store.force_sync()?;
        }
        Ok(())
    })
    .await
    .map_err(|source| LmdbError::Join {
        context: "spawn_blocking replace_history join failed".to_string(),
        source,
    })?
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

fn validate_series_key(series_key: &str) -> Result<&str, LmdbError> {
    if series_key.is_empty() {
        return Err(LmdbError::Validation("series_key is required".to_string()));
    }
    if series_key.as_bytes().contains(&0) {
        return Err(LmdbError::Validation(
            "series_key must not contain NUL bytes".to_string(),
        ));
    }
    Ok(series_key)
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
    use super::{
        DEFAULT_POSTGRES_CHUNK_SIZE, DEFAULT_POSTGRES_MAX_CHUNK_BYTES, PostgresTimeseriesConfig,
        quote_table_identifier, validate_config, validate_series_key,
    };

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
    fn validate_series_key_preserves_verbatim_and_rejects_invalid() {
        assert_eq!(
            validate_series_key("  padded  ").expect("whitespace preserved"),
            "  padded  "
        );
        assert_eq!(
            validate_series_key("tenant-a:device-42:TempC").expect("hierarchical key"),
            "tenant-a:device-42:TempC"
        );
        assert!(validate_series_key("").is_err());
        assert!(validate_series_key("\0").is_err());
        assert!(validate_series_key("foo\0bar").is_err());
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
}
