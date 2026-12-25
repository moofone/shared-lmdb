# Changelog

All notable changes to `shared-lmdb` are documented in this file.

## [0.2.0]

Clean Rust 2024 / `heed 0.22.1` release (MSRV `1.89`) introducing fixed 16-byte dictionary-interned binary timeseries keys, 20-byte per-database schema metadata (`format_version = 2`), explicit durability controls, `ReplicatedLmdbStore`, two-phase bound replication proofs, journaled shadow-env schema migrations, and single-`RwTxn` atomic PostgreSQL streaming restore.

### Breaking Changes / Removed Legacy Support

- **Replaced variable-width key encodings with fixed 16-byte dictionary-interned binary keys:** Removed `KeyEncoding`, `AsciiPadded20`, `BinaryBe64`, `StoreConfig::new_binary`, `StoreConfig::with_key_encoding`, `LmdbTimeseriesStore::key_encoding`, `LmdbError::KeyEncodingMismatch`, and the `binary-keys` Cargo feature. `LmdbTimeseriesStore` now exclusively stores stack-allocated `[series_id: u64 BE][timestamp_ms: u64 BE]` (`[u8; 16]`) keys backed by a per-DB bidirectional dictionary in `__shared_lmdb_meta`.
- **Removed headerless database auto-probing:** Non-empty timeseries databases missing their per-DB `sm2:{db_name}` metadata header fail closed with `LmdbError::Validation` instead of heuristic-probing raw keys.
- **Per-database metadata v2 and dictionary-ID rotation counters:** Replaced 16-byte `format_version = 1` headers and hash-based counters with 20-byte `sm2:{db_name}` headers (`format_version = 2`, `db_id: u32` LE), `next_db_id`, `ni2:{db_id_be32}`, `s2i:{db_id_be32}{series_key}`, `i2s:{db_id_be32}{series_id_be64}`, and `sc3:{db_id_be32}{series_id_be64}` counters.
- **Updated migration consent & policy API:** Removed `RunnerPolicies::target_key_encoding`; `compute_lossy_consent_hash` now takes 7 arguments `(source_epoch, target_epoch, database_name, series_keys, source_fingerprint, codec_in_fingerprint, codec_out_fingerprint)`.
- **Removed single-step commit & bitmap proof helpers:** Two-phase replication uses `PreparedRecord`, `ReplicaAck`, `CommitProof::from_ack_replicas` / `from_acks` / `from_verified_acks` (`ack_replicas: BTreeSet<ReplicaId>` with `u16` IDs, `(leader_epoch, index, record_hash)` binding, and writer self-ack exclusion).
- **Removed uncounted migration manifests & legacy checkpoints:** Migration manifests record explicit counts and `checkpoint_v2` tracks `CheckpointPhase::RowsComplete`; `LossyConsentVerifier` is separated from `ManifestAuthenticator`.
- **`LmdbError`, `ReplicationError`, `ReplicationStoreError`, `MigrationError`, and `DurabilityMode` are `#[non_exhaustive]`.**
- **`RotationPolicy::Circular { max_count: 0 }` is rejected at `open()`** with `LmdbError::Validation`.
- **Reserved DB name prefix `__shared_lmdb_`:** User DB names starting with `__shared_lmdb_` are rejected.
- **`series_key` validation (`MAX_SERIES_KEY_BYTES = 503`):** Rejects empty keys, interior NUL bytes (`\0`), and keys exceeding `503` UTF-8 bytes across both `LmdbTimeseriesStore` and `postgres_sync`.
- **`postgres-sync` preserves `series_key` verbatim** *(no trimming, no ASCII uppercasing)* and enforces `allow_empty_overwrite` (default `false`) in **both** sync and restore directions.
- **Malformed non-16-byte payload keys return `LmdbError::InvalidKey`:** `decode_sample_key` / `decode_sample_key_for_series` validate exact 16-byte length, `series_id != 0`, and expected `series_id` (eliminating prefix-collision ambiguity completely).
- **MSRV raised to Rust `1.89` (edition `2024`).**

### Added

- **Per-DB Metadata v2 & Dictionary Interning (`__shared_lmdb_meta`):**
  - `next_db_id` -> `u32` LE monotonic per-env database ID allocator (`>= 1`).
  - Persisted 20-byte `EnvSchemaMeta` header (`SLMD` magic, `format_version = 2`, 2 zero reserved bytes, `db_id: u32` LE, `schema_epoch: u32` LE, `min_reader_epoch: u32` LE) keyed by `sm2:{db_name}`.
  - Bidirectional per-DB series dictionary: `ni2:{db_id_be32}` (`u64` LE next ID `>= 1`), `s2i:{db_id_be32}{series_key}` (`<= 511` bytes -> `u64` BE `series_id`), and `i2s:{db_id_be32}{series_id_be64}` (16 bytes -> UTF-8 `series_key`).
  - Post-commit bounded in-memory `series_cache` (`DEFAULT_SERIES_CACHE_CAPACITY = 65_536`, `StoreConfig::with_series_cache_capacity`, `LmdbTimeseriesStore::clear_series_cache`) populated strictly after `wtxn.commit()` succeeds; reads, deletes, and empty `replace_history` on unseen series never allocate dictionary entries.
  - Fixed 16-byte stack-allocated payload keys (`[series_id: u64 BE][timestamp_ms: u64 BE]`) giving zero per-row heap allocations, `2.5x–4x` higher B+ tree fanout, register-width comparisons, and zero child-prefix range overlap regardless of separators.
  - `StoreConfig::with_supported_schema_epoch(u32)`, `StoreConfig::with_max_future_skew_ms(u64)`, `StoreConfig::with_series_cache_capacity(usize)`, and `MAX_TIMESERIES_DB_NAME_BYTES` (`507` bytes for `sm2:` prefix headroom).
  - DB- and series-ID-scoped counters in `__shared_lmdb_meta` (`sc3:{db_id_be32}{series_id_be64}`) maintained **exclusively** for `RotationPolicy::Circular` (`O(log N + excess)`); zero-count entries are deleted automatically, `trim_to_max_count` self-heals on unexpected cursor EOF, `Forever` and `MaxAgeMs` perform zero `sc3:` reads/writes, and non-`Circular` `open()` clears stale `sc3:` counters automatically.
- **Durability Controls:**
  - `DurabilityMode::{NoSync, NoMetaSync, Sync}` (default `NoSync` for high throughput).
  - `force_sync()` and `durability()` on both `LmdbTimeseriesStore` and `LmdbMultiDbStore`.
- **`LmdbTimeseriesStore`:**
  - `load_from_with_limit`, `walk_from`, `max_timestamp`, `delete_range`, `delete_timestamps_batch`, `env`, `env_path`, `prepare_for_closing`.
  - Empty-series sorted-adjacent-gap check for `max_future_skew_ms` on batch writes; full restores (`replace_history`, Postgres restore) bypass skew checks.
- **`LmdbMultiDbStore`:**
  - `open`, `from_env`, `open_existing_read_only`, `env`, `env_path`, `durability`, `force_sync`, `prepare_for_closing`, `MultiDbStoreConfig::with_on_disk_map_size`.
  - `read`, `scan`, `scan_prefix_with_limit`, `delete_keys_batch`.
  - `read_transaction` (`get_borrowed`, `get`, `walk_prefix`, `walk_prefix_while`).
  - `write_transaction` (`write_txn_for` with `(dev, ino)` env identity check on Unix, `get`, `walk_prefix`, `put`, `delete`, `delete_prefix`, `delete_prefix_with_callback`, `delete_prefix_bounded`).
  - `install_snapshot_from_db` *(write-txn-first)*, `copy_env_image_fast`, `export_snapshot_envelope`, `verify_and_extract_snapshot_envelope` (`SLMBSNP1`, BLAKE3 + endianness + pointer width + page size verification, `0o600` file mode on Unix, `lock.mdb` overwrite protection).
- **Replication (`src/replication.rs`):**
  - Two-phase protocol: `PreparedRecord`, `ReplicaAck`, `AckAuthenticator`, bound `CommitProof`, `ActiveReplicatorState::prepare_payload` / `finalize_prepared`.
  - `ClusterMembership` validation and `validate_committed_batch_with_membership` / `apply_batch_with_membership`.
  - RAII `InFlightCommitGuard` returned by `ActiveReplicatorState::begin_commit`.
  - `FetchOutcome::SnapshotRequired`, `InMemoryCommittedLog::trim_before`, `SafeShutdownPlan`, `TrafficDrain`.
- **Persisted Replication Store (`src/replication_store.rs`):**
  - `ReplicatedLmdbStore` wrapping `LmdbMultiDbStore` with reserved internal DBs `__shared_lmdb_repl_meta` and `__shared_lmdb_repl_log`.
  - Stage-only two-phase flow (`stage_prepared_atomic` with promised-epoch durability -> `confirm_staged_committed_atomic` / `discard_staged_from`), `fence_active` rejecting pending `staged:` proposals (`ReplicationError::PendingStagedProposals`), `PassiveReplicaState::validate_prepared` and `apply_prepared_with_membership` (downgrading `FreshReadReplica -> Stale`), `fetch_after_with_byte_limit` (`DEFAULT_MAX_FETCH_BATCH_BYTES = 64 MiB`), readiness-gated `read` / `read_as_passive` / `read_transaction`, `commit_prepared_with_guard_atomic`, `restore_passive_state` preserving `OperatorRecoveryRequired`, `ReplicationStoreError::SyncAfterCommit`, atomic single-`RwTxn` domain + replication metadata/log writes, sticky `PersistedReadiness`, and automatic `force_sync()` under non-`Sync` durability modes.
- **Migrations (`--features migrations`):**
  - Sibling `.<dir_name>.migration.lock` advisory lock and `.<dir_name>.migration.journal` cutover journal.
  - `recover_interrupted_migration` returning `CutoverRecoveryOutcome::{NoJournal, RolledForward, RolledBack}`.
  - Separated `LossyConsentVerifier`, `compute_source_fingerprint`, and domain-separated 7-arg v2 `compute_lossy_consent_hash`.
  - `checkpoint_v2` with `CheckpointPhase::RowsComplete`, `env.info().last_txn_id` concurrent-write guard, `RunnerPolicies::target_map_size`, and `RunnerPolicies::close_timeout`.
  - Explicit internal-DB allowlist (`__shared_lmdb_meta` and `__shared_lmdb_migration_audit`; fails closed if replication DBs exist), upfront same-filesystem check, post-`wait_timeout` `last_txn_id` TOCTOU verification in `run_closing_store` / `run_resumable_closing_store`, and `.in_progress` sentinel version `"3"`.
  - `run_resumable_closing_store` and `run_closing_store` for safe live-handle close before atomic promotion (required on Windows).
- **PostgreSQL Sync (`--features postgres-sync`):**
  - Canonical table OID `pg_advisory_xact_lock` (`COALESCE(to_regclass($1)::oid::text, $1) || ':' || $2`).
  - Single-`RoTxn` `sync_series_to_postgres` preflight + streaming chunks with 16-byte wire framing overhead accounting.
  - Single-`RwTxn` atomic `restore_series_from_postgres` and `restore_series_from_postgres_streaming` (incremental row streaming via `tokio_postgres::Client::query_raw` / `RowStream`, row-by-row `max_chunk_bytes` enforcement capped by `MAX_POSTGRES_CHUNK_BYTES = 256 MiB`, deferred LMDB `RwTxn` acquisition until the first batch/completion is ready) with `CancelOnDrop` rollback and `force_sync()` when `durability != Sync`.
  - `allow_empty_overwrite` guard enforced in both sync and restore directions.
- **Platform & Packaging Reliability:**
  - `heed 0.22.1` with `WithoutTls` reader slots and `clear_stale_readers()` on open.
  - Runtime `host_page_size()` via `sysconf(_SC_PAGESIZE)` on Unix (supports 16 KiB Apple Silicon and 16K/64K Linux `aarch64`).
  - macOS `posix-sem` feature enabled automatically under `[target.'cfg(target_os = "macos")'.dependencies]`.
  - `INTERNAL_RESERVED_DBS` (`4`) added transparently to `max_dbs` to cover `__shared_lmdb_meta`, `__shared_lmdb_migration_audit`, `__shared_lmdb_repl_meta`, and `__shared_lmdb_repl_log` simultaneously.
  - Log-injection sanitization (`key_for_log` / `sanitize_for_log`).
  - Executable `README.md` doctests via `#[cfg(doctest)] mod readme_doctests`.
  - CI hardened with `permissions: contents: read`, MSRV `1.89` check, `windows-latest` check, per-feature `clippy` & `rustdoc`, and `SHARED_LMDB_REQUIRE_POSTGRES=1`.

### Fixed

- **Replication fencing & watermark monotonicity:** `ReplicatedLmdbStore` now monotonically advances `highest_fenced_epoch` across active commits, passive staged confirmations, committed batch applies, and snapshot installs while comparing against `max(highest_fenced_epoch, watermark.leader_epoch)` in all write and snapshot checks, preventing stale-epoch snapshot regression and deposed-writer fencing bypasses.
- **Genesis fenced watermark invariants & passive stage-discard safety:** `ActiveReplicatorState::fenced` / `fenced_with_membership` now validate watermark invariants and preserve `watermark` unmodified until a commit lands in the new epoch (keeping genesis shutdown watermarks valid), while `ReplicatedLmdbStore::discard_staged_from` records per-index `(leader_epoch, record_hash)` tombstones blocking passive same-epoch equivocation.
- **Replication log integrity & compaction boundaries:** `ReplicatedLmdbStore::fetch_after_with_byte_limit` fails closed on wiped logs, missing tail records, and orphan records exceeding `committed_index`, and handles `LogIndex::MAX` snapshot/compaction boundaries cleanly.
- **Migration recovery, live-env & filesystem hardening:** `recover_interrupted_migration` probes `__shared_lmdb_migration_audit` before falling into rollback branches, validates `prev_dir` placement/non-overlap, `fsync`s canonical parent directories across symlinks, guards in-process open `shadow_dir`/`backup_dir` handles via `OpenEnvRegistry`, bounds long basenames below `NAME_MAX`, loops `.migration.manifest.history` tail trimming under `MAX_CONTROL_FILE_BYTES`, rejects non-regular control files, and propagates non-`NotFound` metadata I/O errors across all journal and sentinel gates.
- **Core LMDB & PostgreSQL sync hardening:** Deduplicated `OpenEnvRegistry` retired handles across `from_env` cycles, added `SeriesCache` generation guarding + `Arc<str>` key sharing across both read (pre-`RoTxn`) and post-commit write paths, rejected missing `ni2:` sequences on non-empty verified dictionaries, retried `LmdbMultiDbStore::open_existing_read_only` on `MDB_READERS_FULL` after stale-reader reclamation, skipped no-op empty restores before opening `write_txn()` when pre-cancelled, enforced `MAX_POSTGRES_CHUNK_BYTES` prior to copying restored `bytea` payloads with immediate flush of oversized single rows, validated non-empty sync chunks before issuing `DELETE`, awaited explicit PostgreSQL `ROLLBACK` on non-commit sync exits, and sanitized invalid table identifiers in error messages.
- **Consensus store & migration path hardening:** Preserved `discarded:` tombstones across same-epoch snapshot installs (`finalize_snapshot_meta_rw`) and enforced staged/discarded conflict & epoch-regression checks on `apply_committed_batch_atomic` and `commit_prepared_with_guard_atomic`, unified readiness-gated reads into single-`RoTxn` snapshots, verified tail record hash/epoch and genesis key-0/floor bounds on `fetch_after_with_byte_limit`, normalized `CutoverJournal` paths while rejecting leaf symlinks on `shadow_dir`/`backup_dir` and supporting dangling `source_dir` symlink mid-cutover recovery, enforced `MAX_CONTROL_FILE_BYTES` pre-write on manifests/sentinels with bounded `O_NOFOLLOW | O_NONBLOCK` reads and O(N) history trimming, and hardened Windows verbatim/UNC/device case-insensitive path comparisons.
- Optional dependencies (`tokio-postgres`, `tokio`, `futures-core`) stay `optional = true` in the plain `[dependencies]` table, `binary-keys` stays removed, and Unix target deps stay scoped to `libc` (guarded by `tests/manifest_dependency_layout.rs`).
- `install_snapshot_from_db` acquires its write transaction before capturing the source read snapshot, eliminating lost-update windows.
- `copy_env_image_fast` and `export_snapshot_envelope` reject symlinks, directories, and live `data.mdb` / `lock.mdb` self-overwrites, writing via sibling `O_EXCL` temp files (`0o600` on Unix) + `sync_all` + atomic rename + directory `fsync`.
- `examples/lmdb_batch_bench.rs` handles `-h`/`--help`, rejects invalid counts with exit code 1, and prints `durability={:?}`.
