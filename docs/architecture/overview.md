# Architecture Overview

`shared-lmdb` is a Rust 2024 library (MSRV `1.89`) wrapping LMDB via `heed 0.22.1`. It provides two core storage engines plus replication, a crash-safe persisted replication store, shadow-env migrations, and PostgreSQL sync.

## Layout on Disk

```text
LMDB Environment (heed::Env<heed::WithoutTls>)
  |
  +-- User named DB(s) (heed::Database<Bytes, Bytes>)
  |     - LmdbTimeseriesStore: 1 payload DB with fixed 16-byte keys
  |       [series_id: u64 BE][timestamp_ms: u64 BE]
  |     - LmdbMultiDbStore:   1..N named byte-keyed DBs
  |
  +-- __shared_lmdb_meta (META_DB_NAME, internal)
  |     - "next_db_id": u32 LE monotonic per-env database ID allocator (>= 1)
  |     - "sm2:" || db_name: 20-byte EnvSchemaMeta header
  |       (SLMD magic, format_version = 2, 2B reserved zero, db_id u32 LE, schema_epoch u32 LE, min_reader_epoch u32 LE)
  |     - "ni2:" || db_id_be32 (8 bytes): u64 LE monotonic next_series_id (>= 1)
  |     - "s2i:" || db_id_be32 || series_key (<= 511 bytes): u64 BE series_id
  |     - "i2s:" || db_id_be32 || series_id_be64 (16 bytes): UTF-8 series_key bytes
  |     - "sc3:" || db_id_be32 || series_id_be64 (16 bytes):
  |       u64 LE sample count maintained exclusively for Circular rotation (deleted when count == 0)
  |
  +-- __shared_lmdb_migration_audit (internal, created by migrations feature)
  |     - "manifest_hash": hex BLAKE3 digest of last completed migration manifest
  |     - "checkpoint_v2": resumable batch checkpoint (includes CheckpointPhase::RowsComplete)
  |
  +-- __shared_lmdb_repl_meta (REPL_META_DB_NAME, internal, created by ReplicatedLmdbStore)
  |     - "highest_fenced_epoch" (RLEP frame)
  |     - "watermark"            (RLWM frame)
  |     - "readiness"            (RLRD frame: Normal | Diverged | OperatorRecoveryRequired)
  |     - "min_retained_index"   (RLMR frame)
  |     - "staged:" || index_be  (RLPR frame: staged PreparedRecord proposals)
  |
  +-- __shared_lmdb_repl_log (REPL_LOG_DB_NAME, internal, created by ReplicatedLmdbStore)
        - index_be (8 bytes): RLCR frame (CommittedRecord + CommitProof + trailing BLAKE3)
```

`INTERNAL_RESERVED_DBS` (`4`) is transparently added to `config.max_dbs` to cover `__shared_lmdb_meta`, `__shared_lmdb_migration_audit`, `__shared_lmdb_repl_meta`, and `__shared_lmdb_repl_log` simultaneously, so `max_dbs` always represents user-visible named databases. User DB names must be non-empty, contain no interior NUL bytes, be `<= 511` bytes (`MAX_TIMESERIES_DB_NAME_BYTES = 507` for timeseries DBs to leave 4 bytes for the `sm2:` prefix), and must not start with `__shared_lmdb_`.

Sibling migration coordination files live in the **parent directory** of the live environment:
- `.{dir_name}.migration.lock` — OS advisory lock
- `.{dir_name}.migration.journal` — cutover journal checked on all store `open` entrypoints (`LmdbTimeseriesStore::open` and `LmdbMultiDbStore::open`)

## Core Storage Engines

### `LmdbTimeseriesStore`

Stores binary payloads keyed by fixed 16-byte dictionary-interned binary keys (`[series_id: u64 BE][timestamp_ms: u64 BE]`) with persisted per-DB 20-byte `EnvSchemaMeta` headers (`sm2:{db_name}`, `format_version = 2`), `DurabilityMode`, optional `max_future_skew_ms` guard, and automatic `RotationPolicy` trimming.

| Method | Txn | Behavior |
|---|---|---|
| `open(root, config, label)` | write | Validates limits (`max_count >= 1`, `MAX_TIMESERIES_DB_NAME_BYTES = 507`, `host_page_size()` alignment), checks sibling cutover journal/lock, clears stale readers, checks/inits `sm2:{db_name}` and `db_id`, clears stale `sc3:` counters if non-`Circular` |
| `upsert_sample(series_key, ts, value, validate)` | write | Resolves/allocates `series_id` (cached post-commit in bounded `series_cache`), upserts single 16-byte key row with conflict callback and skew check |
| `upsert_batch` / `upsert_batch_refs` | write | Atomic batch upsert with per-row conflict callback and empty-series adjacent-gap skew check |
| `replace_history(series_key, samples)` | write | Delete series range and insert replacements atomically (bypasses skew check; empty replace on unseen series does not allocate) |
| `load_from(series_key, start_ms)` | read | Load all samples `>= start_ms` in ascending order (unseen series returns empty without allocating) |
| `load_from_with_limit(series_key, start_ms, limit)` | read | Bounded ascending scan allocating `O(limit)` |
| `walk_from(series_key, start_ms, visit)` | read | Streaming cursor walk with `ControlFlow<()>` |
| `max_timestamp(series_key)` | read | `O(log N)` reverse-tail seek for newest timestamp |
| `delete_range(series_key, range)` | write | `O(1)` memory cursor deletion for any `RangeBounds<u64>` (unseen series is a no-op) |
| `delete_timestamps_batch(series_key, timestamps)` | write | Bulk exact-timestamp delete (`O(M log N)`) (unseen series is a no-op) |
| `force_sync()` / `durability()` / `clear_series_cache()` | — | Flush dirty pages (`fsync`), inspect config, or clear bounded `series_cache` (`DEFAULT_SERIES_CACHE_CAPACITY = 65_536`) |
| `env()` / `env_path()` / `prepare_for_closing()` | — | Access underlying `WithoutTls` env or begin clean close |

### `LmdbMultiDbStore`

Manages multiple named `Database<Bytes, Bytes>` instances inside one environment with atomic cross-DB transactions and snapshot helpers.

| Group | Methods |
|---|---|
| Lifecycle | `open`, `from_env`, `open_existing_read_only`, `env`, `env_path`, `durability`, `force_sync`, `prepare_for_closing` |
| Config | `MultiDbStoreConfig::new`, `with_durability`, `with_on_disk_map_size` |
| Convenience | `read`, `scan`, `scan_prefix_with_limit`, `delete_keys_batch` |
| `read_transaction` | `get_borrowed`, `get`, `walk_prefix`, `walk_prefix_while` |
| `write_transaction` | `write_txn_for` *(checks `(dev, ino)` env identity on Unix)*, `get`, `walk_prefix`, `put`, `delete`, `delete_prefix`, `delete_prefix_with_callback`, `delete_prefix_bounded` |
| Snapshots | `install_snapshot_from_db` *(write-txn-first)*, `copy_env_image_fast`, `export_snapshot_envelope`, `verify_and_extract_snapshot_envelope` (`0o600` on Unix, `lock.mdb` overwrite guard) |

## Additional Modules

- **`replication`** (always enabled): Two-phase protocol (`PreparedRecord`, `ReplicaAck`, `AckAuthenticator`, bound `CommitProof` with `BTreeSet<ReplicaId>` / `u16` IDs and writer self-ack exclusion), `ClusterMembership`, RAII `InFlightCommitGuard`, `ActiveReplicatorState` (`begin_commit`, `prepare_payload`, `finalize_prepared`), `PassiveReplicaState` (`validate_prepared`, `apply_batch`, `apply_batch_with_membership`, `apply_prepared`, `apply_prepared_with_membership` downgrading `FreshReadReplica -> Stale`), `validate_committed_batch` / `validate_committed_batch_with_membership`, `compute_record_hash`, `compute_ack_digest`, `FetchOutcome::SnapshotRequired`, `fetch_after_with_byte_limit` (`DEFAULT_MAX_FETCH_BATCH_BYTES = 64 MiB`), `SafeShutdownPlan`, `TrafficDrain`, `InMemoryCommittedLog`, `InMemoryTrafficDrain`.
- **`replication_store`** (always enabled): `ReplicatedLmdbStore` wrapping `LmdbMultiDbStore` with `__shared_lmdb_repl_meta` and `__shared_lmdb_repl_log`, stage-only two-phase flow (`stage_prepared_atomic` -> `confirm_staged_committed_atomic` / `discard_staged_from`), `fence_active` rejecting pending `staged:` proposals (`ReplicationError::PendingStagedProposals`), readiness-gated `read` / `read_transaction`, `restore_passive_state` preserving `OperatorRecoveryRequired`, sticky `PersistedReadiness`, atomic single-`RwTxn` domain + replication writes (borrowing `wtxn` syscall-free via `write_txn_for_env_id`), and automatic `force_sync()` when `durability != DurabilityMode::Sync` (returning `ReplicationStoreError::SyncAfterCommit` on post-commit sync failure).
- **`migrations`** (`--features migrations`): Shadow-env batch runner with sibling `.{dir_name}.migration.lock` and `.{dir_name}.migration.journal`, upfront same-filesystem check, explicit internal-DB allowlist (`__shared_lmdb_meta` and `__shared_lmdb_migration_audit`; fails closed if replication DBs exist), `.in_progress` sentinel version `"3"`, `recover_interrupted_migration`, `MigrationRunner::{run, run_resumable, dry_run, run_closing_store, run_resumable_closing_store}` (closing variants required on Windows), `checkpoint_v2` (`RowsComplete`), pre- and post-`wait_timeout` `last_txn_id` TOCTOU verification, `RunnerPolicies::{target_map_size, close_timeout}`, `verify_migration_artifacts` (verifies `s2i:` / `i2s:` bijection), separated `LossyConsentVerifier`, `compute_source_fingerprint`, and domain-separated 7-arg v2 `compute_lossy_consent_hash`. (`migrations-test` adds `test_harness::run_fixture_corpus`.)
- **`postgres_sync`** (`--features postgres-sync`): Async PostgreSQL sync/restore with verbatim `series_key` validation, canonical table OID `pg_advisory_xact_lock`, single-`RoTxn` sync preflight with 16-byte wire framing overhead, single-`RwTxn` atomic `restore_series_from_postgres` and `restore_series_from_postgres_streaming` (incremental row streaming via `tokio_postgres::Transaction::query_raw` / `RowStream`, row-by-row `max_chunk_bytes` enforcement, deferred LMDB `RwTxn` acquisition until the first batch/completion is ready) with `CancelOnDrop` rollback, `force_sync()` under non-`Sync` durability, and `allow_empty_overwrite` guard (default `false`) enforced in both directions.

## Thread Safety & Concurrency

`LmdbTimeseriesStore`, `LmdbMultiDbStore`, and `ReplicatedLmdbStore` are all **`Clone + Send + Sync`**. Cloning is cheap and shares the underlying `heed::Env<heed::WithoutTls>`.

- **`WithoutTls` reader slots:** Reader slots are bound to transaction handles rather than OS threads, so they are released immediately when a transaction drops — safe for async/work-stealing runtimes like Tokio.
- **Stale reader reclamation:** `open()` and `from_env()` call `env.clear_stale_readers()` automatically.
- **MVCC concurrency:** Multiple concurrent readers run without blocking each other or writers; writes are serialized by LMDB's single-writer lock.
- **Runtime page size:** `host_page_size()` calls `sysconf(_SC_PAGESIZE)` on Unix (supporting 16 KiB Apple Silicon and 4K/16K/64K Linux `aarch64`).
- **macOS locking:** `heed/posix-sem` is enabled automatically on macOS to avoid SysV `ftok` 16-bit inode collisions (see [docs/operations.md](../operations.md) for `SIGKILL` recovery).

## Durability Model

Both `StoreConfig` and `MultiDbStoreConfig` default to `DurabilityMode::NoSync` (`MDB_NOSYNC`):

- `NoSync` *(default)*: committed pages reside in the OS page cache immediately (process-crash safe); call `force_sync()` before external durable acknowledgements.
- `NoMetaSync`: data pages synced on commit, meta page sync skipped (`MDB_NOMETASYNC`).
- `Sync`: full per-commit `fsync` of data and meta pages.

## Dependencies

| Crate | Version | Required | Purpose |
|---|---|---|---|
| `heed` | `0.22.1` | yes | LMDB wrapper (`default-features = false`; `posix-sem` on macOS) |
| `thiserror` | `2` | yes | Error derive macros |
| `blake3` | `1` | yes | Record/ack hashes, snapshot envelopes, migration digests |
| `libc` | `0.2` | Unix only | `sysconf(_SC_PAGESIZE)` and Unix filesystem/env identity checks |
| `tokio-postgres` | `0.7` | `postgres-sync` | Optional PostgreSQL client (`optional = true`) |
| `tokio` | `1` | `postgres-sync` | Optional `rt` + `sync` for `spawn_blocking` / streaming (`optional = true`) |
| `futures-core` | `0.3` | `postgres-sync` | Optional `Stream` trait for `RowStream` polling (`default-features = false`, `optional = true`) |

Optional dependencies live in the plain `[dependencies]` table (never beneath a `[target.*]` header) to avoid silently dropping them on non-matching targets; guarded by `tests/manifest_dependency_layout.rs`.
