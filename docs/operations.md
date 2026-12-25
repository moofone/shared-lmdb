# Operations Runbook (`v0.2.0`)

Practical operational guidance for running, backing up, migrating, and recovering `shared-lmdb` deployments.

## 1. Platform & Filesystem Requirements

### macOS `posix-sem` Locking Behavior

On macOS, `Cargo.toml` automatically enables `heed/posix-sem` to avoid Darwin's SysV semaphore `ftok(lock.mdb)` 16-bit inode collision bug (which otherwise caused `EINVAL` on concurrent environments).

**Operational caveat:** POSIX named semaphores do not automatically release on `SIGKILL` the way kernel `flock`/`fcntl` locks do.

- If a writer process is terminated with `SIGKILL` (or crashes while holding the write lock) while **other peer processes** keep the same environment open, the POSIX semaphore can remain locked.
- **Recovery:** Stop and restart **all** processes that have that LMDB environment open. When no process holds the environment open, reopening clears stale reader slots (`clear_stale_readers()` runs automatically inside `open` / `from_env`).
- Prefer `SIGTERM` and call `prepare_for_closing()` so writers commit/abort cleanly before exit.

### File Permissions & Same-UID Requirement

- LMDB `data.mdb` and `lock.mdb` must reside on a **local POSIX filesystem** (never NFS/SMB/overlayfs without coherent `mmap` + locking).
- `lock.mdb` requires read/write access by the process UID even when opening with `LmdbMultiDbStore::open_existing_read_only` (unless mounted strictly read-only as `EROFS`).
- Keep environment directories mode `0o700` and database files mode `0o600` owned by a single service UID. Do not mix root and non-root access to the same env directory.
- Snapshot exports (`copy_env_image_fast` and `export_snapshot_envelope`) create sibling `O_EXCL` temp files with mode **`0o600`** on Unix, `sync_all()` them, atomically rename into place, and `fsync` the parent directory. They reject symlinks, directories, and targets matching the live environment's `data.mdb` or `lock.mdb` (via open-file `(dev, ino)` checks on Unix).

### Never Open the Same Environment Twice in One Process

`heed` tracks canonicalized open paths in-process to prevent POSIX `fcntl` lock release on double-open. Share a single cloned `LmdbTimeseriesStore` / `LmdbMultiDbStore` / `ReplicatedLmdbStore` handle (all are `Clone + Send + Sync`) across threads and async tasks.

### Clean Shutdown (`prepare_for_closing`)

`prepare_for_closing(self)` consumes the store handle and returns a `heed::EnvClosingEvent` that waits until **every clone** of that environment (including clones held on worker threads or inside `Arc`/closures) has been dropped.

- Before calling `prepare_for_closing()` (or `MigrationRunner::run_closing_store` / `run_resumable_closing_store`), drop all cloned store handles and drain in-flight tasks.
- `RunnerPolicies::close_timeout` (default **30 seconds**) bounds how long migration runners wait on `wait_timeout(close_timeout)`. If any clone remains alive past the timeout, promotion aborts with `MigrationError::Validation` while leaving the live directory intact.

## 2. Cross-Platform Page Size Incompatibility

Raw LMDB `data.mdb` files embed the host OS page size, endianness, and pointer width.

At runtime, `shared-lmdb` queries `host_page_size()` via `sysconf(_SC_PAGESIZE)` on Unix (cached across calls) and falls back to `MIN_PAGE_ALIGNMENT` (`16 KiB` on `aarch64-apple-darwin`, `4 KiB` elsewhere):

| Platform | Typical `host_page_size()` |
|---|---|
| Apple Silicon macOS (`aarch64-apple-darwin`) | **16 KiB** (`16_384` bytes) |
| Linux `aarch64` (4K / 16K / 64K kernels) | **4 KiB**, **16 KiB**, or **64 KiB** (detected dynamically) |
| Linux `x86_64` & Intel macOS | **4 KiB** (`4_096` bytes) |

- **Never** copy raw `data.mdb` files (or `copy_env_image_fast` output) between hosts with different page sizes, endianness, or pointer widths — LMDB will reject them or fail to map them.
- **Recommended cross-host transfer:**
  1. Use **PostgreSQL sync** (`postgres-sync` feature) when moving timeseries data across OS/architecture boundaries (it transfers logical `(series_key, timestamp_ms, payload)` rows).
  2. For same-architecture/same-page-size hosts, use **snapshot envelopes** (`export_snapshot_envelope` + `verify_and_extract_snapshot_envelope`), which verify magic (`SLMBSNP1`), endianness, pointer width, page size, declared byte length, and BLAKE3 checksum before atomically renaming `data.mdb` into place with mode `0o600`.

Note that `map_size_bytes` (and `RunnerPolicies::target_map_size`) must be non-zero and an exact multiple of `host_page_size()`.

## 3. Map Size & Snapshot Headroom

### Self-Replacing `install_snapshot_from_db`

When `LmdbMultiDbStore::install_snapshot_from_db` (or `ReplicatedLmdbStore::install_snapshot_from_db_atomic`) includes `source_db_name` inside `destination_db_names`, LMDB pins the pre-clear pages via the source read snapshot until the copy loop completes and `rtxn` is dropped.

- **Size requirement:** Provision at least **`2x` the largest working set** in `map_size_bytes` for self-replacing snapshot installs, plus headroom for concurrent readers and freelist growth.
- When `source_db_name` is distinct from `destination_db_names`, only the new destination pages plus any pinned old reader pages require headroom.

### Handling `MDB_MAP_FULL`

Check `err.is_map_full()` on write failures (also available: `err.is_readers_full()` and `err.is_dbs_full()`).

LMDB cannot grow `map_size_bytes` inside an open write transaction that already hit `MDB_MAP_FULL`. To recover:

1. Drain/stop writers and drop cloned handles, calling `prepare_for_closing()` before renaming or reopening.
2. Reopen the environment with a larger page-aligned `map_size_bytes` (commonly `2x` previous size). Existing data is preserved untouched. For read-only/existing-size reopens, use `.with_on_disk_map_size()`.
3. Alert when used map space (`env.info()` / `env.stat()`) exceeds ~75% of `map_size_bytes` so resizing happens during planned maintenance.

### Handling `MDB_READERS_FULL`

`DEFAULT_LMDB_MAX_READERS` is `256`. Because `shared-lmdb` uses `heed::WithoutTls`, reader slots are released immediately when a transaction drops (not pinned per thread).

- Avoid holding `read_transaction` or `walk_from` closures across `.await` points or slow network I/O — long-lived readers both consume slots and pin freelist pages, inflating `data.mdb`.
- On restart after a crash, `open()` / `from_env()` automatically calls `clear_stale_readers()`.

## 4. Durability & Crash Recovery

Default durability is `DurabilityMode::NoSync` (`MDB_NOSYNC`):

- **Process crash (`SIGKILL`, panic):** Committed transactions reside in the OS page cache and survive intact.
- **Host power loss / kernel panic:** Up to a few seconds of recently committed transactions that were not yet flushed by OS writeback may be lost. LMDB's copy-on-write B+ tree remains structurally consistent (rolling back to the last synced meta page).
- **Before external durable acks:** Call `store.force_sync()?`, or open the store with `DurabilityMode::Sync`. (`ReplicatedLmdbStore` and Postgres restores automatically call `force_sync()` when `durability != DurabilityMode::Sync`.)

## 5. Format Version, Headerless DBs & Schema Epochs

- `LmdbTimeseriesStore` exclusively uses fixed 16-byte dictionary-interned binary keys (`[series_id: u64 BE][timestamp_ms: u64 BE]`) with 20-byte `sm2:{db_name}` headers (`format_version = 2`, `db_id: u32` LE).
- If startup fails with `LmdbError::Validation` reporting an unrecognized header, unsupported `format_version`, non-zero reserved bytes, or corrupt dictionary/allocator entries (`next_db_id`, `ni2:`, `s2i:`, `i2s:`, `sc3:`), **do not delete or reinitialize** the directory blindly. Verify the binary version matches the on-disk format version (`2`) and inspect backup/migration artifacts.
- If startup fails with `LmdbError::Validation` reporting a missing `sm2:` schema metadata header on a non-empty database, the database lacks its required per-DB header and is rejected fail-closed (no heuristic key probing is performed).
- If startup fails with `LmdbError::SchemaEpochTooNew`, the on-disk `min_reader_epoch` exceeds `StoreConfig::supported_schema_epoch`. Roll forward to a binary that understands that schema epoch, or roll back via the pre-upgrade backup directory.

## 6. Migration Lock, Cutover Journal & Recovery (`--features migrations`)

Migrations write into a sibling shadow environment and only replace the live directory after full verification and `fsync`:

- **Sibling lock & cutover journal (in the *parent* directory of the live dir, NOT inside it):**
  - `.{dir_name}.migration.lock` — advisory OS lock file (created with mode `0o600` on Unix; non-regular files and symlinks are rejected fail-closed) preventing concurrent commit migrations or recovery runs against the same directory. `MigrationRunner::dry_run` acquires a shared lock so concurrent store opens are not blocked, whereas commit migrations and recovery acquire an exclusive lock.
  - `.{dir_name}.migration.journal` — cutover journal (version `1`) written before promoting `shadow_dir` over the live directory. If a crash interrupts cutover, all store `open` entrypoints (`LmdbTimeseriesStore::open` and `LmdbMultiDbStore::open`) detect the unfinished `.migration.journal` or active `.migration.lock` and fail closed until recovery runs.
- **Artifacts inside the shadow / live directory:**
  - `.in_progress` — sentinel (version `"3"`) written in the shadow directory while a migration is running; `verify_migration_artifacts` rejects any environment where this file is still present.
  - `.migration.manifest` — signed/authenticated metadata of the most recent completed migration (including explicit record counts and series keys). Both `.migration.manifest` and `.migration.manifest.history` are bounded to `16 MiB` (`MAX_CONTROL_FILE_BYTES`), so a migration's combined input `series_keys` + distinct `output_series_keys` serialized manifest size must fit within this `16 MiB` control-file budget (checked incrementally during shadow build to fail fast).
  - `.migration.manifest.history` — append-only history of completed migration manifests.
  - `__shared_lmdb_migration_audit` — internal LMDB database storing `manifest_hash` (must match `.migration.manifest`) and resumable `checkpoint_v2` progress (including `CheckpointPhase::RowsComplete`).
- **Pre-upgrade backup & filesystem checks:** `backup_dir` receives the previous live environment directory via atomic rename during promotion. An upfront same-filesystem check rejects `backup_dir` or `shadow_dir` placed on a different mount before work begins (avoiding late `EXDEV` rename failures). Migrations use an explicit internal-DB allowlist (`__shared_lmdb_meta` and `__shared_lmdb_migration_audit`) and fail closed if replication DBs (`__shared_lmdb_repl_meta` / `__shared_lmdb_repl_log`) are present in the source environment.
- **Resuming & handling concurrent writes:**
  - Prefer `MigrationRunner::run_resumable_closing_store` (or `run_closing_store`) when you own an `LmdbTimeseriesStore`: it checks `env.info().last_txn_id` to detect concurrent writes, waits up to `RunnerPolicies::close_timeout` (default 30s) for all clones to drop via `prepare_for_closing()`, performs a post-`wait_timeout` `last_txn_id` TOCTOU verification before promoting, and then atomically promotes `shadow_dir`. On **Windows**, `run_closing_store` / `run_resumable_closing_store` are required because renaming directories containing open memory-mapped files fails (`run` and `run_resumable` return `MigrationError::Validation`).
  - If the runner dies **before** cutover begins (no `.{dir_name}.migration.journal` exists), the live directory is untouched; re-run with `run_resumable()` / `run_resumable_closing_store()`.
- **Interrupted cutover recovery:**
  - If `LmdbTimeseriesStore::open` reports an unfinished `.{dir_name}.migration.journal`, call:
    ```rust
    let outcome = shared_lmdb::migrations::recover_interrupted_migration(
        source_dir,
        shadow_dir,
        backup_dir,
        codec_out,
        manifest_auth,
    )?;
    ```
  - `CutoverRecoveryOutcome::RolledForward` means `shadow_dir` was verified against the journal's `manifest_hash` and promoted to `source_dir`.
  - `CutoverRecoveryOutcome::RolledBack` means `backup_dir` was restored (or the untouched source was kept).
  - `CutoverRecoveryOutcome::NoJournal` means no recovery was needed.
  - Do not blindly delete `.{dir_name}.migration.lock` while another process may hold the advisory OS lock — OS advisory locks release automatically when the holding process exits.
- **Post-promotion rollback:**
  1. Stop all processes using the live directory.
  2. Move the failed live directory aside (e.g. `live.failed`).
  3. Rename `backup_dir` back to the live path and `fsync` the parent directory.
  4. Restart with the previous binary version.
- **Lossy migrations (separated verifier):**
  - When `require_admin_signature_for_lossy` is enabled (default `true`), provide both `MigrationRunner::lossy_consent_verifier: Some(&dyn LossyConsentVerifier)` (separate from `manifest_auth: &dyn ManifestAuthenticator`) and `RunnerPolicies::lossy_consent_tag: Some(tag)`.
  - Sign the domain-separated 7-argument v2 digest produced by `compute_lossy_consent_hash(source_epoch, target_epoch, database_name, series_keys, source_fingerprint, codec_in_fingerprint, codec_out_fingerprint)` using `compute_source_fingerprint(env)` so consent is bound to the exact source payload, codecs, epochs, and series keys.

## 7. Quick Pre-Deploy Checklist

- [ ] `map_size_bytes` (and `target_map_size`) is aligned to runtime `host_page_size()` and `>= 2x` working set if using self-replacing `install_snapshot_from_db`.
- [ ] `max_dbs` accounts for user-visible DBs (`INTERNAL_RESERVED_DBS = 4` is added automatically for `__shared_lmdb_meta`, `__shared_lmdb_migration_audit`, `__shared_lmdb_repl_meta`, and `__shared_lmdb_repl_log`).
- [ ] Existing on-disk `sm2:{db_name}` headers match `format_version = 2` (fixed 16-byte dictionary-interned format) and `supported_schema_epoch`.
- [ ] `DurabilityMode` chosen intentionally (`Sync` or explicit `force_sync()` where durable acks are required).
- [ ] `shadow_dir`, `backup_dir`, and live dir share the same local POSIX mount.
- [ ] Cross-platform restores use PostgreSQL sync, never raw `data.mdb`.
- [ ] Recovery runbook references `recover_interrupted_migration` for sibling `.{dir_name}.migration.journal` files.
