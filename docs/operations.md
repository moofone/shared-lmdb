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

### Never Open the Same Environment Twice in One Process

`heed` tracks canonicalized open paths in-process to prevent POSIX `fcntl` lock release on double-open. Share a single cloned `LmdbTimeseriesStore` / `LmdbMultiDbStore` handle (both are `Clone + Send + Sync`) across threads and async tasks.

## 2. Cross-Platform Page Size Incompatibility

Raw LMDB `data.mdb` files embed the host OS page size, endianness, and pointer width:

| Platform | Default `MIN_PAGE_ALIGNMENT` / LMDB page size |
|---|---|
| Apple Silicon macOS (`aarch64-apple-darwin`) | **16 KiB** (`16_384` bytes) |
| Linux (`x86_64` / `aarch64`) & Intel macOS | **4 KiB** (`4_096` bytes) |

- **Never** copy raw `data.mdb` files (or `copy_env_image_fast` output) between Apple Silicon macOS and 4 KiB Linux hosts — LMDB will reject them or fail to map them.
- **Recommended cross-host transfer:**
  1. Use **PostgreSQL sync** (`postgres-sync` feature) when moving timeseries data across OS/architecture boundaries (it transfers logical `(series_key, timestamp_ms, payload)` rows).
  2. For same-architecture/same-page-size hosts, use **snapshot envelopes** (`export_snapshot_envelope` + `verify_and_extract_snapshot_envelope`), which verify magic (`SLMBSNP1`), endianness, pointer width, page size, declared byte length, and BLAKE3 checksum before atomically renaming `data.mdb` into place.

Note that `map_size_bytes` must be non-zero and an exact multiple of `MIN_PAGE_ALIGNMENT` (16 KiB on Apple Silicon macOS, 4 KiB elsewhere).

## 3. Map Size & Snapshot Headroom

### Self-Replacing `install_snapshot_from_db`

When `LmdbMultiDbStore::install_snapshot_from_db` includes `source_db_name` inside `destination_db_names`, LMDB pins the pre-clear pages via the source read snapshot until the copy loop completes and `rtxn` is dropped.

- **Size requirement:** Provision at least **`2x` the largest working set** in `map_size_bytes` for self-replacing snapshot installs, plus headroom for concurrent readers and freelist growth.
- When `source_db_name` is distinct from `destination_db_names`, only the new destination pages plus any pinned old reader pages require headroom.

### Handling `MDB_MAP_FULL`

Check `err.is_map_full()` on write failures (also available: `err.is_readers_full()` and `err.is_dbs_full()`).

LMDB cannot grow `map_size_bytes` inside an open write transaction that already hit `MDB_MAP_FULL`. To recover:

1. Drain/stop writers (and close open handles cleanly via `prepare_for_closing()`).
2. Reopen the environment with a larger page-aligned `map_size_bytes` (commonly `2x` previous size). Existing data is preserved untouched.
3. Alert when used map space (`env.info()` / `env.stat()`) exceeds ~75% of `map_size_bytes` so resizing happens during planned maintenance.

### Handling `MDB_READERS_FULL`

`DEFAULT_LMDB_MAX_READERS` is `256`. Because `shared-lmdb` uses `heed::WithoutTls`, reader slots are released immediately when a transaction drops (not pinned per thread).

- Avoid holding `read_transaction` or `walk_from` closures across `.await` points or slow network I/O — long-lived readers both consume slots and pin freelist pages, inflating `data.mdb`.
- On restart after a crash, `open()` / `from_env()` automatically calls `clear_stale_readers()`.

## 4. Durability & Crash Recovery

Default durability is `DurabilityMode::NoSync` (`MDB_NOSYNC`):

- **Process crash (`SIGKILL`, panic):** Committed transactions reside in the OS page cache and survive intact.
- **Host power loss / kernel panic:** Up to a few seconds of recently committed transactions that were not yet flushed by OS writeback may be lost. LMDB's copy-on-write B+ tree remains structurally consistent (rolling back to the last synced meta page).
- **Before external durable acks:** Call `store.force_sync()?`, or open the store with `DurabilityMode::Sync`.

## 5. Key Encoding Mismatches & Schema Epochs

- If startup fails with `LmdbError::KeyEncodingMismatch`, **do not delete or reinitialize** the directory blindly. Verify whether the store was written with `AsciiPadded20` (`StoreConfig::new`) or `BinaryBe64` (`StoreConfig::new_binary`) and match the configuration.
- If startup fails with `LmdbError::SchemaEpochTooNew`, the on-disk `min_reader_epoch` exceeds `StoreConfig::supported_schema_epoch`. Roll forward to a binary that understands that schema epoch, or roll back via the pre-upgrade backup directory.

## 6. Migration Lock & Backup Recovery (`--features migrations`)

Migrations write into a sibling shadow environment and only replace the live directory after full verification and `fsync`:

- **Artifacts in the live directory:**
  - `.migration.lock` — advisory lock file preventing concurrent migration runs against the same directory.
  - `.in_progress` — sentinel written in the shadow directory while a migration is running; `verify_migration_artifacts` rejects any environment where this file is still present.
  - `.migration.manifest` — signed/authenticated metadata of the most recent completed migration.
  - `.migration.manifest.history` — append-only history of completed migration manifests.
  - `__shared_lmdb_migration_audit` — internal LMDB database storing the manifest hash (must match `.migration.manifest`).
- **Pre-upgrade backup:** `backup_dir` receives the previous live environment directory via atomic rename during promotion. Do not place `backup_dir` or `shadow_dir` on a different filesystem mount (cross-device `rename` fails with `EXDEV`).
- **Interrupted migration:**
  - If the runner dies before promotion, the live directory is **untouched**. Re-run with `run_resumable()` (after confirming no other migration process is active) or `run_closing_store()` if the caller holds an open `LmdbTimeseriesStore`.
  - If `.migration.lock` remains after a crash, wait for / confirm no active runner PID holds the advisory OS lock before retrying — OS advisory locks are released automatically when the holding process exits, so do not blindly delete the lock file while another process may be running.
- **Post-promotion rollback:**
  1. Stop all processes using the live directory.
  2. Move the failed live directory aside (e.g. `live.failed`).
  3. Rename `backup_dir` back to the live path and `fsync` the parent directory.
  4. Restart with the previous binary version.
- **Lossy migrations:** When `require_admin_signature_for_lossy` is enabled (default), supply a valid `lossy_consent_tag` authenticated for the migration manifest; otherwise the runner refuses to execute lossy steps.

## 7. Quick Pre-Deploy Checklist

- [ ] `map_size_bytes` is page-aligned (`16 KiB` on Apple Silicon, `4 KiB` on Linux) and `>= 2x` working set if using self-replacing `install_snapshot_from_db`.
- [ ] `max_dbs` accounts for user-visible DBs (internal reserved DBs `+2` are added automatically).
- [ ] Explicit `KeyEncoding` matches existing on-disk data (`binary-keys` feature removed).
- [ ] `DurabilityMode` chosen intentionally (`Sync` or explicit `force_sync()` where durable acks are required).
- [ ] `shadow_dir`, `backup_dir`, and live dir share the same local POSIX mount.
- [ ] Cross-platform restores use PostgreSQL sync, never raw `data.mdb`.
