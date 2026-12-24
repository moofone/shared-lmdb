# Postgres Sync

Optional feature: `postgres-sync` (enables optional `tokio-postgres 0.7` and `tokio 1` with `features = ["rt", "sync"]`). Gated by `#[cfg(feature = "postgres-sync")]`.

PostgreSQL sync transfers logical `(series_key, timestamp_ms, payload)` rows, making it the recommended path for **cross-platform** backup/restore (e.g. between 16 KiB Apple Silicon macOS and 4K/16K/64K Linux hosts where raw LMDB `data.mdb` files are incompatible).

## Configuration

```rust
pub struct PostgresTimeseriesConfig {
    pub table_name: String,
    pub chunk_size: usize,            // row count cap per batch (default: 5_000)
    pub max_chunk_bytes: usize,       // payload + framing byte cap per batch (default: 16 MiB)
    pub allow_empty_overwrite: bool,  // default: false
}
```

- `series_key` is validated by `validate_series_key` and preserved **verbatim** — it is **NOT** trimmed and **NOT** uppercased. Empty keys, interior NUL bytes (`\0`), and keys exceeding **`MAX_SERIES_KEY_BYTES` (`503` bytes)** are rejected with `LmdbError::Validation`.
- `table_name` is validated by `quote_table_identifier` (ASCII alphanumeric + `_` segments separated by `.`, each `<= 63` bytes, double-quoted).
- `max_chunk_bytes` defaults to **16 MiB** (`DEFAULT_POSTGRES_MAX_CHUNK_BYTES`), accounting for **`16` bytes of per-row wire framing overhead** (`ROW_FRAME_OVERHEAD_BYTES = 16`) in addition to payload length.
- `allow_empty_overwrite` defaults to **`false`** and is enforced in **both directions**:
  - **Sync:** refuses to wipe a non-empty PostgreSQL series from an empty local LMDB series unless `allow_empty_overwrite == true`.
  - **Restore:** refuses to wipe a non-empty local LMDB series from an empty PostgreSQL result unless `allow_empty_overwrite == true`.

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

1. Validate `series_key` verbatim and `config`.
2. Begin a PostgreSQL transaction and acquire a **canonical OID-scoped advisory lock**:
   ```sql
   SELECT pg_advisory_xact_lock(
       hashtextextended(COALESCE(to_regclass($1)::oid::text, $1) || ':' || $2, 0)
   )
   ```
   Using `to_regclass($1)::oid` ensures equivalent table spellings (`metrics` vs `public.metrics`) serialize on the exact same lock key.
3. Check whether remote rows already exist (`SELECT EXISTS(SELECT 1 FROM <table> WHERE series_key = $1)`).
4. Inside `tokio::task::spawn_blocking`, open a **single LMDB `RoTxn`** that performs preflight validation (checking emptiness and `i64` timestamp bounds) and streams chunks over a bounded channel (`STREAM_CHANNEL_CAPACITY = 4`) capped by both `chunk_size` and `max_chunk_bytes` (with 16-byte wire framing overhead per row).
5. If local is empty: return `Ok(0)` if remote is also empty; reject with `LmdbError::Validation` if remote is non-empty and `allow_empty_overwrite == false`; otherwise `DELETE` and commit.
6. Otherwise `DELETE FROM <table> WHERE series_key = $1`, insert chunks using `unnest($2::bigint[], $3::bytea[])`, commit, and return total rows inserted. `CancelOnDrop` signals the producer thread to abort cleanly if the future is dropped early.

### `restore_series_from_postgres(store, client, series_key, config) -> Result<usize, LmdbError>`

Loads rows for `series_key` ordered by `timestamp_ms ASC` from PostgreSQL, validates non-negative `timestamp_ms` values, and atomically replaces local LMDB history inside a **single `RwTxn`** (via `store.restore_series_from_batches`):

- Bypasses `max_future_skew_ms` (full historical restore).
- Refuses to wipe an existing non-empty local series when PostgreSQL returns 0 rows unless `allow_empty_overwrite == true`.
- Calls `store.force_sync()?` after commit when `store.durability() != DurabilityMode::Sync`.
- Rolls back cleanly if dropped/cancelled before commit.

### `restore_series_from_postgres_streaming(store, client, series_key, config) -> Result<usize, LmdbError>`

Streams rows from PostgreSQL using a server-side **`NO SCROLL CURSOR`** over a bounded channel (`RestoreStreamMsg::Batch` / `RestoreStreamMsg::Finish`, capacity `4`) into a **single atomic LMDB `RwTxn`** (`store.restore_series_from_batches`):

- In-memory buffering stays bounded by `chunk_size` and `max_chunk_bytes` (with 16-byte per-row framing overhead).
- Local rows remain completely untouched on any fetch error, decode error, missing end-of-stream sentinel, or `CancelOnDrop` cancellation before commit — the uncommitted `RwTxn` simply drops and rolls back.
- Enforces verbatim `series_key` validation and `allow_empty_overwrite` (default `false`).
- Bypasses `max_future_skew_ms` and calls `store.force_sync()?` after commit when `store.durability() != DurabilityMode::Sync`.

## Error Variants

Enabling `postgres-sync` adds two variants to `LmdbError`:

- `LmdbError::Postgres { context, source: tokio_postgres::Error }`
- `LmdbError::Join { context, source: tokio::task::JoinError }`
