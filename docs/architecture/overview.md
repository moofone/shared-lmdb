# Architecture Overview

`shared-lmdb` is a Rust 2024 library (MSRV `1.89`) wrapping LMDB via `heed 0.22.1`. It provides two storage engines plus replication, shadow-env migrations, and PostgreSQL sync.

## Layout on Disk

```text
LMDB Environment (heed::Env<heed::WithoutTls>)
  |
  +-- User named DB(s) (heed::Database<Bytes, Bytes>)
  |     - LmdbTimeseriesStore: 1 payload DB keyed by (series_key, timestamp_ms)
  |     - LmdbMultiDbStore:   1..N named byte-keyed DBs
  |
  +-- __shared_lmdb_meta (META_DB_NAME, internal)
  |     - "schema_meta_v1": 16-byte EnvSchemaMeta header (encoding, schema epochs)
  |     - "sc1:" || blake3(series_key): u64 LE sample count for Circular rotation
  |
  +-- __shared_lmdb_migration_audit (internal, created by migrations feature)
        - "manifest_hash": hex BLAKE3 digest of last completed migration manifest
```

`INTERNAL_RESERVED_DBS` (`2`) is transparently added to `config.max_dbs`, so `max_dbs` always represents user-visible named databases. User DB names must be non-empty, contain no interior NUL bytes, be `<= 511` bytes, and must not start with `__shared_lmdb_`.

## Core Storage Engines

### `LmdbTimeseriesStore`

Stores binary payloads keyed by `(series_key, timestamp_ms)` with persisted `KeyEncoding` validation, `DurabilityMode`, optional `max_future_skew_ms` guard, and automatic `RotationPolicy` trimming.

| Method | Txn | Behavior |
|---|---|---|
| `open(root, config, label)` | write | Validates limits (`max_count >= 1`, alignment), clears stale readers, checks/inits `EnvSchemaMeta` |
| `upsert_sample(series_key, ts, value, validate)` | write | Upsert single row with conflict callback and skew check |
| `upsert_batch` / `upsert_batch_refs` | write | Atomic batch upsert with per-row conflict callback |
| `replace_history(series_key, samples)` | write | Delete series range and insert replacements atomically |
| `load_from(series_key, start_ms)` | read | Load all samples `>= start_ms` in ascending order |
| `load_from_with_limit(series_key, start_ms, limit)` | read | Bounded ascending scan allocating `O(limit)` |
| `walk_from(series_key, start_ms, visit)` | read | Streaming cursor walk with `ControlFlow<()>` |
| `max_timestamp(series_key)` | read | `O(log N)` reverse-tail seek for newest timestamp |
| `delete_range(series_key, range)` | write | `O(1)` memory cursor deletion for any `RangeBounds<u64>` |
| `delete_timestamps_batch(series_key, timestamps)` | write | Bulk exact-timestamp delete (`O(M log N)`) |
| `force_sync()` / `durability()` / `key_encoding()` | — | Flush dirty pages (`fsync`), inspect config |
| `env()` / `env_path()` / `prepare_for_closing()` | — | Access underlying `WithoutTls` env or close cleanly |

### `LmdbMultiDbStore`

Manages multiple named `Database<Bytes, Bytes>` instances inside one environment with atomic cross-DB transactions and snapshot helpers.

| Group | Methods |
|---|---|
| Lifecycle | `open`, `from_env`, `open_existing_read_only`, `env_path`, `durability`, `force_sync` |
| Convenience | `read`, `scan`, `scan_prefix_with_limit`, `delete_keys_batch` |
| `read_transaction` | `get_borrowed`, `get`, `walk_prefix`, `walk_prefix_while` |
| `write_transaction` | `write_txn_for` *(checks `(dev, ino)` env identity on Unix)*, `get`, `walk_prefix`, `put`, `delete`, `delete_prefix`, `delete_prefix_with_callback`, `delete_prefix_bounded` |
| Snapshots | `install_snapshot_from_db` *(write-txn-first)*, `copy_env_image_fast`, `export_snapshot_envelope`, `verify_and_extract_snapshot_envelope` |

## Additional Modules

- **`replication`** (always enabled): `ActiveReplicatorState`, `PassiveReplicaState`, `validate_committed_batch`, `compute_record_hash`, `CommitProof` (`BTreeSet<ReplicaId>` with `u16` IDs and writer self-ack exclusion), `FetchOutcome::SnapshotRequired`, `SafeShutdownPlan`, `TrafficDrain`, `InMemoryCommittedLog`, `InMemoryTrafficDrain`.
- **`migrations`** (`--features migrations`): shadow-env batch runner with advisory `.migration.lock`, `run`, `run_resumable`, `run_closing_store`, `dry_run`, `verify_migration_artifacts`, and `require_admin_signature_for_lossy` with `lossy_consent_tag`. (`migrations-test` adds `test_harness::run_fixture_corpus`.)
- **`postgres_sync`** (`--features postgres-sync`): async PostgreSQL sync/restore with verbatim `series_key` validation, `max_chunk_bytes` streaming (16 MiB default), `allow_empty_overwrite` guard (default `false`), `pg_advisory_xact_lock`, `restore_series_from_postgres`, and `restore_series_from_postgres_streaming`.

## Thread Safety & Concurrency

Both `LmdbTimeseriesStore` and `LmdbMultiDbStore` are **`Clone + Send + Sync`**. Cloning is cheap and shares the underlying `heed::Env<heed::WithoutTls>`.

- **`WithoutTls` reader slots:** Reader slots are bound to transaction handles rather than OS threads, so they are released immediately when a transaction drops — safe for async/work-stealing runtimes like Tokio.
- **Stale reader reclamation:** `open()` and `from_env()` call `env.clear_stale_readers()` automatically.
- **MVCC concurrency:** Multiple concurrent readers run without blocking each other or writers; writes are serialized by LMDB's single-writer lock.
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
| `blake3` | `1` | yes | Record hashes, snapshot envelopes, series counter keys |
| `tokio-postgres` | `0.7` | `postgres-sync` | PostgreSQL client |
| `tokio` | `1` | `postgres-sync` | `rt` + `sync` for `spawn_blocking` / streaming |

Optional dependencies live in the plain `[dependencies]` table (never beneath a `[target.*]` header) to avoid silently dropping them on non-matching targets; guarded by `tests/manifest_dependency_layout.rs`.
