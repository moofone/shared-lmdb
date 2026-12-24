# Error Handling

All fallible storage and sync operations return `Result<T, LmdbError>`. Replication protocol operations return `Result<T, ReplicationError>`, persisted replication store operations return `Result<T, ReplicationStoreError>`, and migration operations return `Result<T, MigrationError>`. All four enums are `#[non_exhaustive]` — always include a wildcard arm when matching.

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
| `Validation` | Invalid config/invariants (`max_count == 0`, bad `host_page_size()` alignment, reserved `__shared_lmdb_` DB name, invalid `series_key`, missing `sm2:` header on non-empty DB, format/header mismatches in `EnvSchemaMeta`, corrupt `next_db_id`/`ni2:`/`s2i:`/`i2s:`/`sc3:` entries, unfinished sibling `.migration.journal`, `max_future_skew_ms` exceeded, snapshot envelope mismatch, `lock.mdb` overwrite attempt, `allow_empty_overwrite` rejection, cancelled restore) |
| `Conflict` | Application conflict callback rejected an upsert |
| `InvalidKey` | Unknown named DB or malformed non-16-byte / `series_id == 0` / mismatched `series_id` payload key |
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

## Other Crate Error Enums

- **`ReplicationError`** (`src/replication.rs`): covers empty batches, stale watermarks, log index overflow/gaps, invalid leader epochs/durability policies/cluster membership, `UnknownAckReplica`, hash chain mismatches (`PreviousHashMismatch`, `RecordHashMismatch`), `LeaderEpochRegression`, `InvalidCommitProof`, `CommitProofBindingMismatch`, `InvalidReplicaAck`, `AckAuthenticationFailed`, `PreparedRecordMismatch`, `InsufficientDurability`, `PendingStagedProposals`, and fencing/draining errors.
- **`ReplicationStoreError`** (`src/replication_store.rs`): wraps `Lmdb(#[from] LmdbError)`, `Replication(#[from] ReplicationError)`, and `SyncAfterCommit { committed_watermark, source }` (returned when the LMDB write transaction already committed but the subsequent `force_sync()` barrier failed; in-memory state is reconciled with passive readiness downgraded to `Stale`).
- **`MigrationError`** (`src/migrations.rs`, `--features migrations`): covers `Registry(#[from] RegistryError)`, `Locked(PathBuf)` (sibling `.{dir_name}.migration.lock` already held), `Io`, `Heed`, `Codec`, `Auth` (including `LossyConsentVerifier` rejections), and `Validation` (including `close_timeout`, `target_map_size` misalignment, concurrent `last_txn_id` changes, and cutover recovery errors).

## Context & Log Safety

Every `Io`, `Heed`, `Postgres`, and `Join` variant carries a `context` string containing the store `label` and operation name. Keys and `series_key` values included in error messages pass through `key_for_log` / `sanitize_for_log`, which hex-encode control characters and non-UTF-8 bytes.

`#[source]` preserves the underlying error chain for `std::error::Error::source()`.

## Transaction & Atomicity Semantics

- **`LmdbTimeseriesStore` & `LmdbMultiDbStore`:** Every mutating method executes inside a single `RwTxn`. Any error — including `Err(...)` returned from an upsert conflict callback or rotation failure — drops the transaction uncommitted, guaranteeing atomic rollback with no partial writes.
  - `upsert_sample`: `FnOnce(&[u8]) -> Result<(), LmdbError>` (receives existing value bytes)
  - `upsert_batch` / `upsert_batch_refs`: `FnMut(u64, &[u8], &[u8]) -> Result<(), LmdbError>` (receives `(timestamp_ms, existing, incoming)`)
- **PostgreSQL restores (`restore_series_from_postgres` & `restore_series_from_postgres_streaming`):** Execute inside a **single LMDB `RwTxn`** (`restore_series_from_batches`). Any fetch error, decode error, missing end-of-stream sentinel, or `CancelOnDrop` cancellation drops the transaction uncommitted — local rows are never partially replaced.
- **`ReplicatedLmdbStore`:** Executes user domain mutations together with `__shared_lmdb_repl_meta` and `__shared_lmdb_repl_log` updates inside the **same single LMDB `RwTxn`**. Domain errors, panics, or `MDB_MAP_FULL` roll back both domain state and replication state together.
