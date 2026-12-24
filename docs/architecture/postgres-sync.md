# Postgres Sync

Optional feature: `postgres-sync` (enables `tokio-postgres 0.7` and `tokio 1` with `features = ["rt", "sync"]`). Gated by `#[cfg(feature = "postgres-sync")]`.

PostgreSQL sync transfers logical `(series_key, timestamp_ms, payload)` rows, making it the recommended path for **cross-platform** backup/restore (e.g. between 16 KiB Apple Silicon macOS and 4 KiB Linux hosts where raw LMDB `data.mdb` files are incompatible).

## Configuration

```rust
pub struct PostgresTimeseriesConfig {
    pub table_name: String,
    pub chunk_size: usize,            // row count cap per batch (default: 5_000)
    pub max_chunk_bytes: usize,       // payload byte cap per batch (default: 16 MiB)
    pub allow_empty_overwrite: bool,  // default: false
}
```

- `series_key` is validated and preserved **verbatim** — it is **NOT** trimmed and **NOT** uppercased. Callers must pass the exact key string stored in LMDB and PostgreSQL. (Empty keys are rejected with `LmdbError::Validation`.)
- `table_name` is validated by `quote_table_identifier` (ASCII alphanumeric + `_` segments separated by `.`, double-quoted).
- `max_chunk_bytes` defaults to **16 MiB** to bound memory and parameter buffer sizes during chunked writes and streaming restores.
- `allow_empty_overwrite` defaults to **`false`** so an unexpectedly empty PostgreSQL query cannot silently wipe existing local LMDB history unless explicitly opted in.

## Public API

### `ensure_timeseries_schema(client, config)`

```sql
CREATE TABLE IF NOT EXISTS <table> (
    series_key   TEXT   NOT NULL,
    timestamp_ms BIGINT NOT NULL,
    payload      BYTEA  NOT NULL,
    PRIMARY KEY (series_key, timestamp_ms)
)
```

### `sync_series_to_postgres(store, client, series_key, config) -> Result<usize, LmdbError>`

Replaces a single `series_key` in PostgreSQL from LMDB inside one transaction:

1. Validate `series_key` verbatim (no trim, no uppercase).
2. Begin a PostgreSQL transaction and acquire `pg_advisory_xact_lock` scoped to `(table, series_key)` so concurrent syncs for the same series serialize cleanly.
3. Read rows from LMDB inside `tokio::task::spawn_blocking`.
4. `DELETE FROM <table> WHERE series_key = $1`.
5. Insert rows in chunks bounded by both `chunk_size` and `max_chunk_bytes` using `unnest($2::bigint[], $3::bytea[])`, rejecting timestamps that overflow `i64`.
6. Commit and return total rows inserted.

### `restore_series_from_postgres(store, client, series_key, config) -> Result<usize, LmdbError>`

Loads rows for `series_key` ordered by `timestamp_ms ASC` from PostgreSQL and replaces local LMDB history via `spawn_blocking`:

- Rejects negative `timestamp_ms` values with `LmdbError::Validation`.
- Refuses to wipe an existing non-empty local series when PostgreSQL returns 0 rows unless `allow_empty_overwrite == true`.

### `restore_series_from_postgres_streaming(store, client, series_key, config) -> Result<usize, LmdbError>`

Streaming variant for large series that bounds in-memory buffering by `max_chunk_bytes` (default 16 MiB) / `chunk_size` instead of materializing the entire series in a single `Vec` before writing to LMDB. Respects the same verbatim `series_key` validation and `allow_empty_overwrite` guard.

## Error Variants

Enabling `postgres-sync` adds two variants to `LmdbError`:

- `LmdbError::Postgres { context, source: tokio_postgres::Error }`
- `LmdbError::Join { context, source: tokio::task::JoinError }`
