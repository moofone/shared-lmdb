# Error Handling

All fallible storage and sync operations return `Result<T, LmdbError>`. Replication operations return `Result<T, ReplicationError>`. Both enums are `#[non_exhaustive]` — always include a wildcard arm when matching.

## `LmdbError`

```rust
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum LmdbError {
    Io { context: String, #[source] source: std::io::Error },
    Heed { context: String, #[source] source: heed::Error },
    Validation(String),
    Conflict(String),
    InvalidKey(String),
    KeyEncodingMismatch { path: PathBuf, on_disk: KeyEncoding, requested: KeyEncoding },
    SchemaEpochTooNew {
        path: PathBuf,
        on_disk_epoch: u32,
        min_reader_epoch: u32,
        supported_epoch: u32,
    },
    #[cfg(feature = "postgres-sync")]
    Postgres { context: String, #[source] source: tokio_postgres::Error },
    #[cfg(feature = "postgres-sync")]
    Join { context: String, #[source] source: tokio::task::JoinError },
}
```

### Variant Semantics

| Variant | When it occurs |
|---|---|
| `Io` | Filesystem errors (dir creation, temp snapshot files, rename, `fsync`) |
| `Heed` | LMDB errors (open, txn begin/commit, read, write, delete, `MDB_MAP_FULL`, etc.) |
| `Validation` | Invalid config/invariants (`max_count == 0`, bad `map_size_bytes` alignment, reserved `__shared_lmdb_` DB name, `max_future_skew_ms` exceeded, snapshot envelope mismatch, `allow_empty_overwrite` rejection) |
| `Conflict` | Application conflict callback rejected an upsert |
| `InvalidKey` | Unknown named DB or malformed/overflowing timestamp key |
| `KeyEncodingMismatch` | On-disk `KeyEncoding` (from `__shared_lmdb_meta` or legacy probe) disagrees with `StoreConfig::key_encoding` |
| `SchemaEpochTooNew` | On-disk `min_reader_epoch` exceeds `StoreConfig::supported_schema_epoch` |
| `Postgres` *(feature `postgres-sync`)* | `tokio_postgres::Error` during schema, sync, or restore |
| `Join` *(feature `postgres-sync`)* | `tokio::task::JoinError` from `spawn_blocking` |

### Predicate Helpers

```rust
impl LmdbError {
    pub fn is_map_full(&self) -> bool;     // MDB_MAP_FULL
    pub fn is_readers_full(&self) -> bool; // MDB_READERS_FULL
    pub fn is_dbs_full(&self) -> bool;     // MDB_DBS_FULL
}
```

Use `err.is_map_full()` to detect map exhaustion cleanly without matching `heed::MdbError` directly (see [docs/operations.md](../operations.md) for resize recovery).

## Context & Log Safety

Every `Io`, `Heed`, `Postgres`, and `Join` variant carries a `context` string containing the store `label` and operation name. Keys and `series_key` values included in error messages pass through `key_for_log` / `sanitize_for_log`, which hex-encode control characters and non-UTF-8 bytes.

`#[source]` preserves the underlying error chain for `std::error::Error::source()`.

## Transaction & Conflict Callback Semantics

All write methods execute inside a single `RwTxn`. Any error — including `Err(...)` returned from an upsert conflict callback or rotation failure — drops the transaction uncommitted, guaranteeing atomic rollback with no partial writes.

- `upsert_sample`: `FnOnce(&[u8]) -> Result<(), LmdbError>` (receives existing value bytes)
- `upsert_batch` / `upsert_batch_refs`: `FnMut(u64, &[u8], &[u8]) -> Result<(), LmdbError>` (receives `(timestamp_ms, existing, incoming)`)
