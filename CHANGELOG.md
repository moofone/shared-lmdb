# Changelog

All notable changes to `shared-lmdb` are documented in this file.

## [0.2.0]

Production-hardening release migrating to Rust 2024 edition / `heed 0.22.1`, eliminating silent key-encoding corruption, adding explicit durability controls, and completing the multi-DB, replication, migration, and PostgreSQL sync subsystems.

### Breaking Changes

- **Runtime `KeyEncoding` replaces `binary-keys` feature:**
  - `StoreConfig` now selects encoding via `.with_key_encoding(KeyEncoding::BinaryBe64)` or `StoreConfig::new_binary(...)` (default remains `KeyEncoding::AsciiPadded20`).
  - `binary-keys` Cargo feature is now a deprecated additive no-op so workspace feature unification can never silently flip on-disk formats.
- **`LmdbError` and `ReplicationError` are `#[non_exhaustive]`:**
  - Added `LmdbError::KeyEncodingMismatch` and `LmdbError::SchemaEpochTooNew`.
  - Added helper predicates `is_map_full()`, `is_readers_full()`, and `is_dbs_full()`.
- **`KeyEncoding` and `DurabilityMode` are `#[non_exhaustive]`.**
- **`RotationPolicy::Circular { max_count: 0 }` is rejected at `open()`** with `LmdbError::Validation`.
- **Reserved DB name prefix `__shared_lmdb_`:** User DB names starting with `__shared_lmdb_` (including `__shared_lmdb_meta`) are rejected.
- **`postgres-sync` preserves `series_key` verbatim** *(no trimming, no ASCII uppercasing)* and defaults `allow_empty_overwrite` to `false`.
- **`CommitProof` uses `ack_replicas: BTreeSet<ReplicaId>` (`u16`)** as authoritative source of truth; self-acks from `writer_replica_id` are excluded when checking `DurabilityPolicy::RequirePassiveAcks`.
- **`parse_timestamp_from_key_with` returns `Result<Option<u64>, LmdbError>`** so foreign/child keys with non-matching prefixes, lengths, or non-digit suffixes are skipped (`Ok(None)`) instead of aborting scans.
- **MSRV raised to Rust `1.89` (edition `2024`).**

### Added

- **Metadata & Schema Safety (`__shared_lmdb_meta`):**
  - Persisted 16-byte `EnvSchemaMeta` header (`key_encoding`, `schema_epoch`, `min_reader_epoch`).
  - Auto-probing of headerless `v0.1.0` databases on first open (up to 64 keys sampled).
  - `StoreConfig::with_supported_schema_epoch(u32)` and `StoreConfig::with_max_future_skew_ms(u64)`.
  - Per-series counters in `__shared_lmdb_meta` (`sc1:` + BLAKE3 hash) making `Circular` trimming `O(log N + excess)`.
- **Durability Controls:**
  - `DurabilityMode::{NoSync, NoMetaSync, Sync}` (default `NoSync` for high throughput).
  - `force_sync()` and `durability()` on both `LmdbTimeseriesStore` and `LmdbMultiDbStore`.
- **`LmdbTimeseriesStore` additions:**
  - `load_from_with_limit`, `walk_from`, `max_timestamp`, `delete_range`, `delete_timestamps_batch`, `env`, `env_path`, `key_encoding`, `prepare_for_closing`.
- **`LmdbMultiDbStore`:**
  - `open`, `from_env`, `open_existing_read_only`, `read`, `scan`, `scan_prefix_with_limit`, `delete_keys_batch`.
  - `read_transaction` (`get_borrowed`, `get`, `walk_prefix`, `walk_prefix_while`).
  - `write_transaction` (`write_txn_for` with `(dev, ino)` env identity check, `get`, `walk_prefix`, `put`, `delete`, `delete_prefix`, `delete_prefix_with_callback`, `delete_prefix_bounded`).
  - `install_snapshot_from_db`, `copy_env_image_fast`, `export_snapshot_envelope`, `verify_and_extract_snapshot_envelope` (`SLMBSNP1`, BLAKE3 + endianness + pointer width + page size verification).
- **Replication (`src/replication.rs`):**
  - `FetchOutcome::SnapshotRequired` for compacted logs.
  - Full `u16` `ReplicaId` ack set with `effective_ack_count_excluding`.
  - `InMemoryCommittedLog::trim_before` and `fetch_outcome_after`.
- **Migrations (`--features migrations`):**
  - Shadow-env batch runner with advisory `.migration.lock`, `run_resumable`, `run_closing_store`, `verify_migration_artifacts`, and `require_admin_signature_for_lossy` with `lossy_consent_tag`.
- **PostgreSQL Sync (`--features postgres-sync`):**
  - Verbatim `series_key` validation, `max_chunk_bytes` streaming (16 MiB default), `allow_empty_overwrite` guard (default `false`), `pg_advisory_xact_lock`, and `restore_series_from_postgres_streaming`.
- **Platform Reliability:**
  - `heed 0.22.1` with `WithoutTls` reader slots and `clear_stale_readers()` on open.
  - macOS `posix-sem` feature enabled automatically under `[target.'cfg(target_os = "macos")'.dependencies]` to avoid SysV `ftok` 16-bit inode collisions.
  - `INTERNAL_RESERVED_DBS` (`2`) added transparently to `max_dbs`.
  - Log-injection sanitization (`key_for_log` / `sanitize_for_log`) hex-encoding control characters.

### Changed

- Upgraded `heed` from `0.20` to `0.22.1` (`default-features = false`).
- `MaxAgeMs` rotation now seeks the series tail in `O(log N)` and deletes expired keys with a bounded forward cursor (`O(log N + expired)`).
- `series_bounds_with` seeks directly within `[encode_key(0)..=encode_key(u64::MAX)]`.

### Fixed

- Optional dependencies (`tokio-postgres`, `tokio`) kept in the plain `[dependencies]` table so Linux builds are not silently stripped by `[target.*]` TOML scoping (guarded by `tests/manifest_dependency_layout.rs`).
- `install_snapshot_from_db` acquires its write transaction **before** capturing the source read snapshot, eliminating lost-update windows.
- `copy_env_image_fast` and `export_snapshot_envelope` reject symlinks, directories, and live `data.mdb` self-overwrites, and write via sibling `O_EXCL` temp files + `sync_all` + atomic rename + directory `fsync`.

---

## Upgrade Guide: `v0.1.0` -> `v0.2.0`

1. **Toolchain & dependency:** Ensure Rust `>= 1.89` and update `Cargo.toml` to `v0.2.0`.
2. **Replace `binary-keys` feature:**
   - Remove `"binary-keys"` from `features = [...]`.
   - For databases previously written with `binary-keys`, switch constructors to:
     ```rust
     let config = StoreConfig::new_binary("my_db", rotation_policy);
     // or: StoreConfig::new("my_db", rotation_policy).with_key_encoding(KeyEncoding::BinaryBe64)
     ```
   - For databases written with default ASCII keys, `StoreConfig::new(...)` continues to work.
   - On first open of a headerless `v0.1.0` DB, `shared-lmdb` auto-probes up to 64 keys and writes `__shared_lmdb_meta`; if your requested encoding disagrees with existing keys, `open()` returns `LmdbError::KeyEncodingMismatch`.
3. **Review durability expectations:**
   - Both stores default to `DurabilityMode::NoSync` (`MDB_NOSYNC`). If your application requires per-commit `fsync` (e.g., before acknowledging writes to external clients without calling `force_sync()`), add `.with_durability(DurabilityMode::Sync)`.
4. **Update exhaustive matches:**
   - Add wildcard `_ => ...` arms on matches against `LmdbError`, `ReplicationError`, `KeyEncoding`, and `DurabilityMode`.
5. **Check `Circular` rotation config:**
   - Replace any `RotationPolicy::Circular { max_count: 0 }` with `max_count >= 1` or `RotationPolicy::Forever`.
6. **Check `postgres-sync` callers:**
   - Because `series_key` is no longer trimmed or uppercased, verify callers pass canonical keys matching the exact strings stored in LMDB and PostgreSQL.
   - Set `allow_empty_overwrite = true` explicitly only when an empty PostgreSQL result is genuinely intended to wipe local LMDB history.
7. **Check replication callers:**
   - Populate `CommitProof::from_ack_replicas(...)` (or `from_ack_bitmap(...)`) and verify that `writer_replica_id` is **not** relied upon to satisfy `RequirePassiveAcks`.
   - Handle `FetchOutcome::SnapshotRequired` in replica catch-up loops by triggering snapshot restore.
8. **Check DB names:**
   - Ensure no user-supplied DB name starts with `__shared_lmdb_`.
