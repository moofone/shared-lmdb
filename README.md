# shared-lmdb

LMDB-backed timeseries and multi-database storage engine built on `heed 0.22.1` (Rust 2024 edition, MSRV 1.89).

Provides two primary storage engines plus replication, persisted replicated storage, schema migrations, and PostgreSQL sync modules:

- **`LmdbTimeseriesStore`** — `(series_key, timestamp_ms)` binary payload store backed by fixed 16-byte dictionary-interned binary keys (`[series_id: u64 BE][timestamp_ms: u64 BE]`), `DurabilityMode`, and automatic `O(log N + excess)` `RotationPolicy` retention.
- **`LmdbMultiDbStore`** — named byte-keyed multi-database store with atomic cross-DB transactions, zero-copy borrowed reads, bounded scans, and checksummed snapshot transfer.
- **`replication`** — hash-chained log validation, fencing, two-phase `PreparedRecord` / `ReplicaAck` / bound `CommitProof` durability proofs (`BTreeSet<ReplicaId>` with self-ack exclusion), `ClusterMembership`, RAII `InFlightCommitGuard`, active/passive state machines, and safe traffic-draining shutdown.
- **`replication_store::ReplicatedLmdbStore`** — crash-safe LMDB-persisted replication adapter storing fencing epochs, watermarks, sticky readiness tags, compaction boundaries, staged proposals, and committed log records in `__shared_lmdb_repl_meta` and `__shared_lmdb_repl_log` atomically alongside user domain writes.
- **`migrations`** *(feature `migrations`)* — shadow-environment batch migration runner with sibling advisory locking, resumable `checkpoint_v2` execution, cutover journaling (`recover_interrupted_migration`), audit manifests, and separated `LossyConsentVerifier` authorization.
- **`postgres_sync`** *(feature `postgres-sync`)* — async PostgreSQL backup/restore bridge with verbatim `series_key` handling, canonical OID advisory transaction locks, single-`RoTxn` sync preflight, single-`RwTxn` atomic streaming restore, and `allow_empty_overwrite` protection in both directions.

`heed` is re-exported at `shared_lmdb::heed` so downstream crates only need to depend on `shared-lmdb`.

## Quick Start

```toml
[dependencies]
shared-lmdb = { git = "https://github.com/moofone/shared-lmdb", tag = "v0.2.0" }
```

### Timeseries Store

```rust
# fn main() -> Result<(), Box<dyn std::error::Error>> {
# let _tmp = tempfile::tempdir()?;
# let data_dir = _tmp.path();
use shared_lmdb::{DurabilityMode, LmdbTimeseriesStore, RotationPolicy, StoreConfig};

let config = StoreConfig::new("metrics", RotationPolicy::Circular { max_count: 1000 })
    .with_durability(DurabilityMode::NoSync); // fast default; see Durability below

let store = LmdbTimeseriesStore::open(data_dir, config, "metrics-store")?;

let series_key = "tenant-a:device-42:temperature-c";
store.upsert_sample(series_key, 1_713_523_200_000, b"21.5", |_existing| Ok(()))?;

let rows = store.load_from_with_limit(series_key, 0, 100)?;
let latest = store.max_timestamp(series_key)?;
# assert_eq!(rows.len(), 1);
# assert_eq!(latest, Some(1_713_523_200_000));

// Flush dirty OS pages explicitly before issuing a durable external ack:
store.force_sync()?;
# Ok(())
# }
```

### Multi-Database Store

```rust
# fn main() -> Result<(), Box<dyn std::error::Error>> {
# let _tmp = tempfile::tempdir()?;
# let multi_dir = _tmp.path();
use shared_lmdb::{DurabilityMode, LmdbMultiDbStore, MultiDbStoreConfig};
use std::ops::ControlFlow;

let config = MultiDbStoreConfig::new(["entities", "index"])
    .with_durability(DurabilityMode::Sync);
let store = LmdbMultiDbStore::open(multi_dir, config, "app-store")?;

store.write_transaction(|tx| {
    tx.put("entities", b"user:1", br#"{"name":"alice"}"#)?;
    tx.put("index", b"name:alice", b"user:1")?;
    Ok(())
})?;

store.read_transaction(|tx| {
    let raw = tx.get_borrowed("entities", b"user:1")?;
    assert!(raw.is_some());
    tx.walk_prefix_while("index", b"name:", b"", |k, v| {
        println!("{:?} -> {:?}", k, v);
        Ok(ControlFlow::Continue(()))
    })
})?;
# Ok(())
# }
```

## Key Encoding

`LmdbTimeseriesStore` exclusively uses **dictionary-interned fixed 16-byte binary keys** (`[series_id: u64 BE][timestamp_ms: u64 BE]`):

- Payload keys are stack-allocated `[u8; 16]` (`series_id.to_be_bytes() || timestamp_ms.to_be_bytes()`), delivering zero per-row heap allocations, `2.5x–4x` higher B+ tree fanout, register-width comparisons, and **zero** child-prefix range overlap regardless of separators (`:`, `|`, `/`) in `series_key`.
- Per-database metadata and the bidirectional series dictionary live in `__shared_lmdb_meta` (`META_DB_NAME`):
  - `next_db_id` -> `u32` LE monotonic per-env database ID allocator (`>= 1`).
  - `sm2:{db_name}` -> 20-byte `EnvSchemaMeta` (`SLMD` magic, `format_version = 2`, 2 zero reserved bytes, `db_id: u32` LE, `schema_epoch: u32` LE, `min_reader_epoch: u32` LE). Opening a non-empty database missing `sm2:{db_name}` fails closed with `LmdbError::Validation`.
  - `ni2:{db_id_be32}` (8 bytes) -> `u64` LE monotonic `next_series_id` (`>= 1`).
  - `s2i:{db_id_be32}{series_key}` (`<= 511` bytes) -> `u64` BE `series_id` (cached in memory **only after `wtxn.commit()` succeeds**; reads, deletes, and empty `replace_history` on unseen series never allocate dictionary entries).
  - `i2s:{db_id_be32}{series_id_be64}` (16 bytes) -> UTF-8 `series_key` bytes.
  - `sc3:{db_id_be32}{series_id_be64}` (16 bytes) -> `u64` LE sample count maintained **exclusively** for `RotationPolicy::Circular` (deleted when `count == 0`; `Forever` and `MaxAgeMs` perform zero `sc3:` reads/writes, and opening non-`Circular` clears any stale `sc3:` entries automatically).
- `series_key` validation enforces non-empty UTF-8 with no interior NUL bytes (`\0`) and maximum length **`MAX_SERIES_KEY_BYTES` (`503` bytes)** so `s2i:{db_id_be32}{series_key}` fits within LMDB's 511-byte key limit.

## Durability Modes

Both `StoreConfig` and `MultiDbStoreConfig` default to `DurabilityMode::NoSync` (`MDB_NOSYNC`):

| Mode | Behavior |
|---|---|
| `DurabilityMode::NoSync` *(default)* | Skips per-commit `fsync`. Committed pages live immediately in the OS page cache (surviving process crashes); a hard OS crash or power loss can lose up to a few seconds of unsynced commits. Call `store.force_sync()` before external durable acknowledgements. |
| `DurabilityMode::NoMetaSync` | Flushes data pages on commit, skips extra meta-page sync (`MDB_NOMETASYNC`). |
| `DurabilityMode::Sync` | Full `fsync` of data and meta pages on every commit. |

## API Surface Summary

### `LmdbTimeseriesStore`

`Clone + Send + Sync` (uses `heed::WithoutTls`; reader slots are released when transactions drop, and stale readers are cleared on open).

- Lifecycle: `open`, `env`, `env_path`, `durability`, `force_sync`, `clear_series_cache`, `prepare_for_closing`
- Config helpers: `StoreConfig::new`, `with_durability`, `with_series_cache_capacity` (default `DEFAULT_SERIES_CACHE_CAPACITY = 65_536`), `with_supported_schema_epoch`, `with_max_future_skew_ms`
- Limits: `MAX_SERIES_KEY_BYTES` (`503` bytes), `MAX_TIMESERIES_DB_NAME_BYTES` (`507` bytes, leaving `4` bytes for the `sm2:` prefix)
- Writes: `upsert_sample`, `upsert_batch`, `upsert_batch_refs`, `replace_history`, `delete_range`, `delete_timestamps_batch`
- Reads: `load_from`, `load_from_with_limit`, `walk_from`, `max_timestamp`
- Retention (`RotationPolicy`):
  - `Forever` — retain all samples (zero `sc3:` reads/writes; stale `sc3:` cleared on `open()`)
  - `Circular { max_count }` — keep newest `max_count` samples per series (`max_count >= 1` enforced at `open()`; `O(log N + excess)` via `sc3:{db_id_be32}{series_id_be64}` counters in `__shared_lmdb_meta`; zero-count entries are deleted and `trim_to_max_count` self-heals on unexpected cursor EOF)
  - `MaxAgeMs { max_age_ms }` — evict samples older than `max_ts - max_age_ms` per series (`O(log N + expired)` reverse-tail seek + range delete; zero `sc3:` reads/writes; pair with `StoreConfig::with_max_future_skew_ms` to reject runaway future timestamps)

### `LmdbMultiDbStore`

`Clone + Send + Sync` (uses `heed::WithoutTls`).

- Lifecycle: `open`, `from_env`, `open_existing_read_only`, `env`, `env_path`, `durability`, `force_sync`, `prepare_for_closing`
- Config helpers: `MultiDbStoreConfig::new`, `with_durability`, `with_on_disk_map_size`
- Convenience ops: `read`, `scan`, `scan_prefix_with_limit`, `delete_keys_batch`
- `read_transaction`: `get_borrowed`, `get`, `walk_prefix`, `walk_prefix_while`
- `write_transaction`: `write_txn_for` (verified by open-file `(dev, ino)` identity on Unix), `get`, `walk_prefix`, `put`, `delete`, `delete_prefix`, `delete_prefix_with_callback`, `delete_prefix_bounded`
- Snapshots: `install_snapshot_from_db`, `copy_env_image_fast`, `export_snapshot_envelope`, `verify_and_extract_snapshot_envelope`

### `replication` & `replication_store::ReplicatedLmdbStore`

- Protocol & types: `ActiveReplicatorState`, `PassiveReplicaState`, `ClusterMembership`, `PreparedRecord`, `ReplicaAck`, `AckAuthenticator`, `CommitProof` (`BTreeSet<ReplicaId>` with `u16` IDs, `(leader_epoch, index, record_hash)` binding, and writer self-ack exclusion via `effective_ack_count_excluding`), `InFlightCommitGuard`, `SafeShutdownPlan`, `TrafficDrain`, `InMemoryTrafficDrain`, `InMemoryCommittedLog`
- Two-phase flow: `ActiveReplicatorState::prepare_payload` -> passive `validate_prepared` / `stage_prepared_atomic` & ack collection -> `ActiveReplicatorState::finalize_prepared` -> `confirm_staged_committed_atomic` (or `discard_staged_from` on abort)
- Catch-up: `FetchOutcome::Batch` and `FetchOutcome::SnapshotRequired` (when older log entries have been compacted away); bounded fetches via `fetch_after_with_byte_limit` (`DEFAULT_MAX_FETCH_BATCH_BYTES = 64 MiB`)
- Persistent adapter (`replication_store::ReplicatedLmdbStore`):
  - Internal DBs: `__shared_lmdb_repl_meta` (`REPL_META_DB_NAME`) and `__shared_lmdb_repl_log` (`REPL_LOG_DB_NAME`)
  - Operations: `open`, `from_store`, `read` / `read_transaction` (readiness-gated), `fence_active` (rejects pending `staged:` proposals with `ReplicationError::PendingStagedProposals`), `prepare_write`, `commit_prepared_atomic`, `execute_active_write`, `stage_prepared_atomic`, `confirm_staged_committed_atomic`, `discard_staged_from`, `apply_committed_batch_atomic`, `fetch_after_with_byte_limit`, `trim_log_before`, `install_snapshot_atomic`, `install_snapshot_from_db_atomic`, `restore_passive_state` (preserves sticky `OperatorRecoveryRequired`), `mark_diverged`, `mark_operator_recovery_required`, `clear_persisted_readiness`
  - Syncs automatically via `force_sync()` under non-`Sync` durability modes before returning fencing handles, passive acks, or commit confirmations (returning `ReplicationStoreError::SyncAfterCommit` if post-commit `force_sync()` fails)

### `migrations` *(feature `migrations`)*

- Shadow-env execution: `MigrationRunner::run`, `run_resumable`, `dry_run`, `run_closing_store`, `run_resumable_closing_store` (with `RunnerPolicies::close_timeout`, `target_map_size`)
- Cutover safety & recovery: sibling `.<dir_name>.migration.lock` and `.<dir_name>.migration.journal`, `recover_interrupted_migration` -> `CutoverRecoveryOutcome::{NoJournal, RolledForward, RolledBack}`
- Lossy consent: separated `LossyConsentVerifier`, `compute_source_fingerprint`, `compute_lossy_consent_hash` (domain-separated 7-arg v2 digest)
- Verification: `verify_migration_artifacts` validates `checkpoint_v2` / manifest / audit hash consistency

### `postgres_sync` *(feature `postgres-sync`)*

- Schema & sync: `ensure_timeseries_schema`, `sync_series_to_postgres` (canonical table OID `pg_advisory_xact_lock`, single-`RoTxn` preflight + streaming chunks)
- Restore: `restore_series_from_postgres` and `restore_series_from_postgres_streaming` (incremental row streaming via `tokio_postgres::Transaction::query_raw` / `RowStream`, row-by-row `max_chunk_bytes` enforcement, deferred LMDB `RwTxn` acquisition until the first batch/completion is ready, `CancelOnDrop` rollback, `force_sync()` under non-`Sync` durability)
- Guardrails: verbatim `series_key` validation, `allow_empty_overwrite` (default `false`) enforced in **both** sync and restore directions

## Feature Flags

| Flag | Default | Description |
|---|---|---|
| *(default)* | yes | Empty default feature set (`LmdbTimeseriesStore`, `LmdbMultiDbStore`, `replication`, `replication_store`) |
| `postgres-sync` | no | Async PostgreSQL sync/restore (`tokio-postgres`, `tokio` `rt`+`sync`, `futures-core`) |
| `migrations` | no | Shadow-env schema migration runner, advisory locking, cutover journal, audit manifests |
| `migrations-test` | no | Enables `migrations` + `migrations::test_harness::run_fixture_corpus` |

Note: `max_dbs` in `StoreConfig` and `MultiDbStoreConfig` specifies **user-visible** named databases; `INTERNAL_RESERVED_DBS` (`4`) is added transparently for `__shared_lmdb_meta`, `__shared_lmdb_migration_audit`, `__shared_lmdb_repl_meta`, and `__shared_lmdb_repl_log`. User DB names cannot start with `__shared_lmdb_`, and all store `open` entrypoints (`LmdbTimeseriesStore` and `LmdbMultiDbStore`) enforce the unfinished `.migration.journal` and active `.migration.lock` guard.

## Documentation

- [CHANGELOG.md](CHANGELOG.md) — `v0.2.0` release notes
- [docs/operations.md](docs/operations.md) — operational runbook (macOS `posix-sem`, runtime `host_page_size()`, `2x` snapshot headroom, `MDB_MAP_FULL`, cutover journal recovery)
- [docs/integration-guide.md](docs/integration-guide.md) — LLM/AI workload patterns (chat history, exact-key embedding cache, token usage, agent memory, composite key delimiter tips)
- Architecture:
  - [docs/architecture/overview.md](docs/architecture/overview.md)
  - [docs/architecture/key-encoding.md](docs/architecture/key-encoding.md)
  - [docs/architecture/error-handling.md](docs/architecture/error-handling.md)
  - [docs/architecture/rotation-policies.md](docs/architecture/rotation-policies.md)
  - [docs/architecture/postgres-sync.md](docs/architecture/postgres-sync.md)
