# shared-lmdb

LMDB-backed timeseries and multi-database storage engine built on `heed 0.22.1` (Rust 2024 edition, MSRV 1.89).

Provides two primary storage engines plus replication, schema migration, and PostgreSQL sync modules:

- **`LmdbTimeseriesStore`** — `(series_key, timestamp_ms)` binary payload store with runtime-configurable `KeyEncoding`, `DurabilityMode`, and automatic `O(log N + excess)` `RotationPolicy` retention.
- **`LmdbMultiDbStore`** — named byte-keyed multi-database store with atomic cross-DB transactions, zero-copy borrowed reads, bounded scans, and checksummed snapshot transfer.
- **`replication`** — hash-chained log validation, fencing, durability proofs (`BTreeSet<ReplicaId>` with self-ack exclusion), active/passive state machines, and safe traffic-draining shutdown.
- **`migrations`** *(feature `migrations`)* — shadow-environment batch migration runner with advisory locking, resumable execution, audit manifests, and lossy-migration consent verification.
- **`postgres_sync`** *(feature `postgres-sync`)* — async PostgreSQL backup/restore bridge with verbatim `series_key` handling, advisory transaction locks, and bounded streaming.

`heed` is re-exported at `shared_lmdb::heed` so downstream crates only need to depend on `shared-lmdb`.

## Quick Start

```toml
[dependencies]
shared-lmdb = { git = "https://github.com/moofone/shared-lmdb", tag = "v0.2.0" }
```

### Timeseries Store

```rust
use shared_lmdb::{
    DurabilityMode, KeyEncoding, LmdbTimeseriesStore, RotationPolicy, StoreConfig,
};
use std::path::Path;

let config = StoreConfig::new("metrics", RotationPolicy::Circular { max_count: 1000 })
    .with_key_encoding(KeyEncoding::BinaryBe64) // or use StoreConfig::new_binary(...)
    .with_durability(DurabilityMode::NoSync);   // fast default; see Durability below

let store = LmdbTimeseriesStore::open(Path::new("./data"), config, "metrics-store")?;

let series_key = "tenant-a:device-42:temperature-c";
store.upsert_sample(series_key, 1_713_523_200_000, b"21.5", |_existing| Ok(()))?;

let rows = store.load_from_with_limit(series_key, 0, 100)?;
let latest = store.max_timestamp(series_key)?;

// Flush dirty OS pages explicitly before issuing a durable external ack:
store.force_sync()?;
```

### Multi-Database Store

```rust
use shared_lmdb::{DurabilityMode, LmdbMultiDbStore, MultiDbStoreConfig};
use std::ops::ControlFlow;
use std::path::Path;

let config = MultiDbStoreConfig::new(["entities", "index"])
    .with_durability(DurabilityMode::Sync);
let store = LmdbMultiDbStore::open(Path::new("./multi"), config, "app-store")?;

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
```

## Key Encoding & `binary-keys` Deprecation

Key encoding is configured **at runtime** (not via Cargo features):

- `StoreConfig::new(...)` defaults to `KeyEncoding::AsciiPadded20` (`{series_key}:{timestamp_ms:020}`).
- `StoreConfig::new_binary(...)` or `.with_key_encoding(KeyEncoding::BinaryBe64)` selects compact binary keys (`{series_key}|{timestamp_ms.to_be_bytes()}`).
- The active encoding is persisted in the internal `__shared_lmdb_meta` (`META_DB_NAME`) database on open. Opening an existing store with the wrong encoding fails closed with `LmdbError::KeyEncodingMismatch`.
- Headerless `v0.1.0` databases are auto-probed on first open (sampling up to 64 keys) before writing the metadata header.

> **Deprecated:** The `binary-keys` Cargo feature is now an **additive no-op** kept only for workspace compatibility. Remove it and configure `KeyEncoding::BinaryBe64` at runtime so Cargo feature unification can never silently change an on-disk key format.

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

- Lifecycle: `open`, `env`, `env_path`, `key_encoding`, `durability`, `force_sync`, `prepare_for_closing`
- Writes: `upsert_sample`, `upsert_batch`, `upsert_batch_refs`, `replace_history`, `delete_range`, `delete_timestamps_batch`
- Reads: `load_from`, `load_from_with_limit`, `walk_from`, `max_timestamp`
- Retention (`RotationPolicy`):
  - `Forever` — retain all samples
  - `Circular { max_count }` — keep newest `max_count` samples per series (`max_count >= 1` enforced at `open()`; `O(log N + excess)` via `__shared_lmdb_meta` counters)
  - `MaxAgeMs { max_age_ms }` — evict samples older than `max_ts - max_age_ms` per series (`O(log N + expired)` reverse-tail seek + range delete); pair with `StoreConfig::with_max_future_skew_ms` to reject runaway future timestamps

### `LmdbMultiDbStore`

`Clone + Send + Sync` (uses `heed::WithoutTls`).

- Lifecycle: `open`, `from_env`, `open_existing_read_only`, `env_path`, `durability`, `force_sync`
- Convenience ops: `read`, `scan`, `scan_prefix_with_limit`, `delete_keys_batch`
- `read_transaction`: `get_borrowed`, `get`, `walk_prefix`, `walk_prefix_while`
- `write_transaction`: `write_txn_for` (verified by open-file `(dev, ino)` identity on Unix), `get`, `walk_prefix`, `put`, `delete`, `delete_prefix`, `delete_prefix_with_callback`, `delete_prefix_bounded`
- Snapshots: `install_snapshot_from_db`, `copy_env_image_fast`, `export_snapshot_envelope`, `verify_and_extract_snapshot_envelope`

### `replication`

- State machines: `ActiveReplicatorState`, `PassiveReplicaState`, `SafeShutdownPlan`, `TrafficDrain`, `InMemoryTrafficDrain`, `InMemoryCommittedLog`
- Validation & hashing: `validate_committed_batch`, `compute_record_hash` (domain-separated BLAKE3)
- Proofs: `CommitProof` uses an authoritative `BTreeSet<ReplicaId>` (`ReplicaId = u16`) and excludes the writer's own ack via `effective_ack_count_excluding`
- Catch-up: `FetchOutcome::Batch` and `FetchOutcome::SnapshotRequired` (when older log entries have been compacted away)

## Feature Flags

| Flag | Default | Description |
|---|---|---|
| `postgres-sync` | no | Async PostgreSQL sync/restore (`tokio-postgres`, `tokio` `rt`+`sync`) |
| `migrations` | no | Shadow-env schema migration runner, advisory locking, audit manifests |
| `migrations-test` | no | Enables `migrations` + `migrations::test_harness::run_fixture_corpus` |
| `binary-keys` | no | **Deprecated no-op.** Use `StoreConfig::with_key_encoding(KeyEncoding::BinaryBe64)` |

Note: `max_dbs` in `StoreConfig` and `MultiDbStoreConfig` specifies **user-visible** named databases; `INTERNAL_RESERVED_DBS` (`2`) is added transparently for internal metadata/audit DBs. User DB names cannot start with `__shared_lmdb_`.

## Documentation

- [CHANGELOG.md](CHANGELOG.md) — `v0.2.0` release notes and `v0.1.0 -> v0.2.0` upgrade guide
- [docs/operations.md](docs/operations.md) — operational runbook (macOS `posix-sem`, page sizes, `2x` snapshot headroom, `MDB_MAP_FULL`, migration recovery)
- [docs/integration-guide.md](docs/integration-guide.md) — LLM/AI workload patterns (chat history, exact-key embedding cache, token usage, agent memory)
- Architecture:
  - [docs/architecture/overview.md](docs/architecture/overview.md)
  - [docs/architecture/key-encoding.md](docs/architecture/key-encoding.md)
  - [docs/architecture/error-handling.md](docs/architecture/error-handling.md)
  - [docs/architecture/rotation-policies.md](docs/architecture/rotation-policies.md)
  - [docs/architecture/postgres-sync.md](docs/architecture/postgres-sync.md)
