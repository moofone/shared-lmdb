//! LMDB-backed multi-database and timeseries storage primitives.
//!
//! This crate exposes two primary storage engines built on [`heed`]:
//! - [`LmdbMultiDbStore`] for atomic transactions, borrowed prefix walks,
//!   bounded prefix scans, and snapshot installation across named byte-keyed
//!   databases.
//! - [`LmdbTimeseriesStore`] for `(series_key, timestamp_ms)` binary payload
//!   series backed by fixed 16-byte dictionary-interned keys
//!   (`[series_id_be64][timestamp_be64]`), configurable [`DurabilityMode`], and
//!   automatic [`RotationPolicy`] retention.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
#[cfg(unix)]
use std::sync::{LazyLock, Mutex};

use heed::types::{Bytes, DecodeIgnore};
use thiserror::Error;

/// Re-export so downstream crates depend on `shared-lmdb` only, not `heed`.
pub use heed;

#[cfg(feature = "migrations")]
pub mod migrations;
#[cfg(feature = "postgres-sync")]
pub mod postgres_sync;
pub mod replication;
pub mod replication_store;

/// Default virtual memory map size for an LMDB environment (2 GiB).
pub const DEFAULT_LMDB_MAP_SIZE_BYTES: usize = 2 * 1024 * 1024 * 1024;
/// Default user-visible named database limit per environment.
pub const DEFAULT_LMDB_MAX_DBS: u32 = 8;
/// Default concurrent reader slot limit per environment.
pub const DEFAULT_LMDB_MAX_READERS: u32 = 256;
/// Reserved internal database storing schema metadata and series counters.
pub const META_DB_NAME: &str = "__shared_lmdb_meta";
/// Number of internal metadata/audit databases transparently added to `max_dbs`.
pub const INTERNAL_RESERVED_DBS: u32 = 4;
/// Magic bytes identifying a self-describing LMDB snapshot envelope.
pub const SNAPSHOT_ENVELOPE_MAGIC: [u8; 8] = *b"SLMBSNP1";
/// Default maximum number of cached `(series_key -> series_id)` entries per
/// [`LmdbTimeseriesStore`].
pub const DEFAULT_SERIES_CACHE_CAPACITY: usize = 65_536;

const SNAPSHOT_ENVELOPE_HEADER_LEN: usize = 64;
const META_MAGIC: [u8; 4] = *b"SLMD";
const SCHEMA_FORMAT_VERSION: u16 = 2;
const NEXT_DB_ID_KEY: &[u8] = b"next_db_id";
const LMDB_MAX_KEY_BYTES: usize = 511;
/// Maximum allowed UTF-8 byte length of a timeseries database name.
///
/// Leaves 4 bytes for the `b"sm2:"` schema-metadata prefix inside LMDB's
/// 511-byte key limit.
pub const MAX_TIMESERIES_DB_NAME_BYTES: usize = LMDB_MAX_KEY_BYTES - 4;
/// Maximum allowed UTF-8 byte length of a timeseries `series_key`.
///
/// Leaves 8 bytes for the `b"s2i:" || db_id_be32` forward-dictionary prefix
/// inside LMDB's 511-byte key limit.
pub const MAX_SERIES_KEY_BYTES: usize = LMDB_MAX_KEY_BYTES - 8;
pub(crate) const MIGRATION_JOURNAL_SUFFIX: &str = "migration.journal";
const MIGRATION_LOCK_SUFFIX: &str = "migration.lock";
const MAX_LOG_KEY_HEX_BYTES: usize = 64;

static TEMP_NONCE: AtomicU64 = AtomicU64::new(1);

#[cfg(unix)]
#[derive(Default)]
struct OpenEnvRegistry {
    data_inodes: HashMap<(u64, u64), (PathBuf, usize)>,
    lock_inodes: HashMap<(u64, u64), (PathBuf, usize)>,
}

#[cfg(unix)]
impl OpenEnvRegistry {
    fn check_conflict(
        map: &HashMap<(u64, u64), (PathBuf, usize)>,
        kind: &str,
        key: (u64, u64),
        canon_root: &Path,
    ) -> Result<(), LmdbError> {
        if let Some((existing_path, _)) = map.get(&key)
            && existing_path != canon_root
        {
            return Err(LmdbError::Validation(format!(
                "LMDB environment {kind} (dev={}, ino={}) is already open at {}; refusing to reopen via different path {}",
                key.0,
                key.1,
                existing_path.display(),
                canon_root.display()
            )));
        }
        Ok(())
    }

    fn insert_ref(
        map: &mut HashMap<(u64, u64), (PathBuf, usize)>,
        key: (u64, u64),
        canon_root: &Path,
    ) {
        match map.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.get_mut().1 += 1;
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((canon_root.to_path_buf(), 1));
            }
        }
    }

    fn remove_ref(map: &mut HashMap<(u64, u64), (PathBuf, usize)>, key: (u64, u64)) {
        if let std::collections::hash_map::Entry::Occupied(mut entry) = map.entry(key) {
            if entry.get().1 <= 1 {
                entry.remove();
            } else {
                entry.get_mut().1 -= 1;
            }
        }
    }
}

#[cfg(unix)]
static OPEN_ENV_PATHS: LazyLock<Mutex<OpenEnvRegistry>> =
    LazyLock::new(|| Mutex::new(OpenEnvRegistry::default()));

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
const MIN_PAGE_ALIGNMENT: usize = 16 * 1024;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
const MIN_PAGE_ALIGNMENT: usize = 4 * 1024;

/// Returns the host OS memory page size, cached across calls.
pub(crate) fn host_page_size() -> usize {
    static PAGE_SIZE: OnceLock<usize> = OnceLock::new();
    *PAGE_SIZE.get_or_init(|| {
        #[cfg(unix)]
        {
            // SAFETY: `sysconf(_SC_PAGESIZE)` has no preconditions or side effects.
            let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            if raw > 0
                && let Ok(size) = usize::try_from(raw)
                && size.is_power_of_two()
            {
                return size;
            }
        }
        MIN_PAGE_ALIGNMENT
    })
}

fn canonicalize_dir_for_sibling_meta(source_dir: &Path) -> Option<(PathBuf, String)> {
    let resolved = if let Ok(canon) = source_dir.canonicalize() {
        canon
    } else {
        let file_name = source_dir.file_name()?;
        let parent = match source_dir.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let canon_parent = parent
            .canonicalize()
            .unwrap_or_else(|_| parent.to_path_buf());
        canon_parent.join(file_name)
    };
    let file_name = resolved.file_name()?.to_str()?.to_string();
    let parent = match resolved.parent() {
        Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
        _ => PathBuf::from("."),
    };
    Some((parent, file_name))
}

/// Returns the sibling cutover journal path `<parent>/.<dir_name>.migration.journal`
/// used to detect interrupted schema migration cutovers.
pub(crate) fn migration_cutover_journal_path(source_dir: &Path) -> Option<PathBuf> {
    let (parent, file_name) = canonicalize_dir_for_sibling_meta(source_dir)?;
    Some(parent.join(format!(".{file_name}.{MIGRATION_JOURNAL_SUFFIX}")))
}

fn migration_lock_path(source_dir: &Path) -> Option<PathBuf> {
    let (parent, file_name) = canonicalize_dir_for_sibling_meta(source_dir)?;
    Some(parent.join(format!(".{file_name}.{MIGRATION_LOCK_SUFFIX}")))
}

fn check_no_unfinished_migration_journal(root: &Path) -> Result<(), LmdbError> {
    if let Some(journal) = migration_cutover_journal_path(root)
        && fs::symlink_metadata(&journal).is_ok()
    {
        return Err(LmdbError::Validation(format!(
            "unfinished migration cutover journal exists at {}; run migrations::recover_interrupted_migration before opening {}",
            journal.display(),
            root.display()
        )));
    }
    Ok(())
}

/// Acquires a non-blocking shared lock on `.<dir_name>.migration.lock` when the
/// lock file already exists so store opens cannot race with an active migration
/// cutover. Never creates stray lock files in read-only or missing directories.
fn acquire_optional_migration_shared_lock(root: &Path) -> Result<Option<File>, LmdbError> {
    let Some(lock_path) = migration_lock_path(root) else {
        return Ok(None);
    };
    let file = match OpenOptions::new().read(true).open(&lock_path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(LmdbError::Io {
                context: format!("failed to open migration lock {}", lock_path.display()),
                source,
            });
        }
    };
    file.try_lock_shared().map_err(|err| match err {
        std::fs::TryLockError::WouldBlock => LmdbError::Validation(format!(
            "migration lock is currently held at {}; retry opening {} after migration finishes",
            lock_path.display(),
            root.display()
        )),
        std::fs::TryLockError::Error(source) => LmdbError::Io {
            context: format!(
                "failed to acquire shared migration lock {}",
                lock_path.display()
            ),
            source,
        },
    })?;
    Ok(Some(file))
}

/// Errors returned by [`LmdbMultiDbStore`], [`LmdbTimeseriesStore`], and sync helpers.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum LmdbError {
    /// Filesystem I/O failure with operation context.
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
    /// Underlying LMDB / `heed` failure with operation context.
    #[error("{context}: {source}")]
    Heed {
        context: String,
        #[source]
        source: heed::Error,
    },
    /// Invalid configuration, range, or caller-supplied invariant failure.
    #[error("{0}")]
    Validation(String),
    /// Application-level conflict rejected by an upsert or transaction callback.
    #[error("{0}")]
    Conflict(String),
    /// Unknown named database or malformed key encountered on disk.
    #[error("{0}")]
    InvalidKey(String),
    /// On-disk schema requires a newer reader epoch than [`StoreConfig::supported_schema_epoch`].
    #[error(
        "schema epoch too new for {}: on-disk epoch {on_disk_epoch} requires reader >= {min_reader_epoch}, supported {supported_epoch}",
        path.display()
    )]
    SchemaEpochTooNew {
        path: PathBuf,
        on_disk_epoch: u32,
        min_reader_epoch: u32,
        supported_epoch: u32,
    },
    /// PostgreSQL driver error during timeseries sync or restore.
    #[cfg(feature = "postgres-sync")]
    #[error("{context}: {source}")]
    Postgres {
        context: String,
        #[source]
        source: tokio_postgres::Error,
    },
    /// Tokio blocking task join failure during timeseries sync or restore.
    #[cfg(feature = "postgres-sync")]
    #[error("{context}: {source}")]
    Join {
        context: String,
        #[source]
        source: tokio::task::JoinError,
    },
}

impl LmdbError {
    /// Returns `true` when the underlying LMDB error is `MDB_MAP_FULL`.
    pub fn is_map_full(&self) -> bool {
        matches!(
            self,
            Self::Heed {
                source: heed::Error::Mdb(heed::MdbError::MapFull),
                ..
            }
        )
    }

    /// Returns `true` when the underlying LMDB error is `MDB_READERS_FULL`.
    pub fn is_readers_full(&self) -> bool {
        matches!(
            self,
            Self::Heed {
                source: heed::Error::Mdb(heed::MdbError::ReadersFull),
                ..
            }
        )
    }

    /// Returns `true` when the underlying LMDB error is `MDB_DBS_FULL`.
    pub fn is_dbs_full(&self) -> bool {
        matches!(
            self,
            Self::Heed {
                source: heed::Error::Mdb(heed::MdbError::DbsFull),
                ..
            }
        )
    }
}

/// Commit durability policy for LMDB write transactions.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DurabilityMode {
    /// High-throughput mode (`MDB_NOSYNC`): skips per-commit `fsync`.
    ///
    /// Committed pages live in the OS kernel page cache immediately (surviving
    /// application crashes), while OS writeback flushes dirty pages within a
    /// few seconds. A hard OS crash or power loss may lose the most recent few
    /// seconds of unsynced commits unless `force_sync()` is called.
    #[default]
    NoSync,
    /// Full crash durability: flushes data and meta pages to stable storage on every commit.
    Sync,
    /// Flushes data pages on commit while skipping the extra meta-page sync (`MDB_NOMETASYNC`).
    NoMetaSync,
}

impl DurabilityMode {
    fn env_flags(self) -> heed::EnvFlags {
        match self {
            Self::NoSync => heed::EnvFlags::NO_SYNC,
            Self::Sync => heed::EnvFlags::empty(),
            Self::NoMetaSync => heed::EnvFlags::NO_META_SYNC,
        }
    }
}

/// Persisted 20-byte per-database schema header stored in [`META_DB_NAME`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvSchemaMeta {
    pub format_version: u16,
    pub db_id: u32,
    pub schema_epoch: u32,
    pub min_reader_epoch: u32,
}

impl EnvSchemaMeta {
    pub(crate) fn encode(self) -> [u8; 20] {
        let mut out = [0_u8; 20];
        out[0..4].copy_from_slice(&META_MAGIC);
        out[4..6].copy_from_slice(&self.format_version.to_le_bytes());
        out[6..8].copy_from_slice(&[0_u8; 2]);
        out[8..12].copy_from_slice(&self.db_id.to_le_bytes());
        out[12..16].copy_from_slice(&self.schema_epoch.to_le_bytes());
        out[16..20].copy_from_slice(&self.min_reader_epoch.to_le_bytes());
        out
    }

    fn validate(&self) -> Result<(), LmdbError> {
        if self.format_version != SCHEMA_FORMAT_VERSION {
            return Err(LmdbError::Validation(format!(
                "unsupported LMDB schema metadata format version {}; expected {SCHEMA_FORMAT_VERSION}",
                self.format_version
            )));
        }
        if self.db_id == 0 {
            return Err(LmdbError::Validation(
                "invalid LMDB schema metadata: db_id must be >= 1".to_string(),
            ));
        }
        if self.min_reader_epoch > self.schema_epoch {
            return Err(LmdbError::Validation(format!(
                "invalid LMDB schema metadata: min_reader_epoch ({}) > schema_epoch ({})",
                self.min_reader_epoch, self.schema_epoch
            )));
        }
        Ok(())
    }

    pub(crate) fn decode(raw: &[u8]) -> Result<Self, LmdbError> {
        if raw.len() != 20 || raw[0..4] != META_MAGIC {
            return Err(LmdbError::Validation(
                "corrupt or unrecognized LMDB schema metadata header".to_string(),
            ));
        }
        if raw[6] != 0 || raw[7] != 0 {
            return Err(LmdbError::Validation(format!(
                "non-zero reserved bytes [{}, {}] in LMDB schema metadata header",
                raw[6], raw[7]
            )));
        }
        let meta = Self {
            format_version: u16::from_le_bytes([raw[4], raw[5]]),
            db_id: u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]),
            schema_epoch: u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]),
            min_reader_epoch: u32::from_le_bytes([raw[16], raw[17], raw[18], raw[19]]),
        };
        meta.validate()?;
        Ok(meta)
    }
}

/// Self-describing header prepended by [`LmdbMultiDbStore::export_snapshot_envelope`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEnvelopeHeader {
    pub format_version: u16,
    pub endianness: u8,
    pub pointer_width: u8,
    pub page_size: u32,
    pub map_size: u64,
    pub payload_len: u64,
    pub blake3_hash: [u8; 32],
}

impl SnapshotEnvelopeHeader {
    const fn host_endianness() -> u8 {
        if cfg!(target_endian = "little") { 1 } else { 2 }
    }

    const fn host_pointer_width() -> u8 {
        std::mem::size_of::<usize>() as u8
    }

    fn encode(&self) -> [u8; SNAPSHOT_ENVELOPE_HEADER_LEN] {
        let mut out = [0_u8; SNAPSHOT_ENVELOPE_HEADER_LEN];
        out[0..8].copy_from_slice(&SNAPSHOT_ENVELOPE_MAGIC);
        out[8..10].copy_from_slice(&self.format_version.to_le_bytes());
        out[10] = self.endianness;
        out[11] = self.pointer_width;
        out[12..16].copy_from_slice(&self.page_size.to_le_bytes());
        out[16..24].copy_from_slice(&self.map_size.to_le_bytes());
        out[24..32].copy_from_slice(&self.payload_len.to_le_bytes());
        out[32..64].copy_from_slice(&self.blake3_hash);
        out
    }

    fn decode(raw: &[u8; SNAPSHOT_ENVELOPE_HEADER_LEN]) -> Result<Self, LmdbError> {
        if raw[0..8] != SNAPSHOT_ENVELOPE_MAGIC {
            return Err(LmdbError::Validation(
                "invalid snapshot envelope magic".to_string(),
            ));
        }
        let format_version = u16::from_le_bytes([raw[8], raw[9]]);
        if format_version != 1 {
            return Err(LmdbError::Validation(format!(
                "unsupported snapshot envelope version {format_version}"
            )));
        }
        let header = Self {
            format_version,
            endianness: raw[10],
            pointer_width: raw[11],
            page_size: u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]),
            map_size: u64::from_le_bytes(raw[16..24].try_into().unwrap()),
            payload_len: u64::from_le_bytes(raw[24..32].try_into().unwrap()),
            blake3_hash: raw[32..64].try_into().unwrap(),
        };
        header.validate_structure()?;
        Ok(header)
    }

    fn validate_structure(&self) -> Result<(), LmdbError> {
        if !matches!(self.endianness, 1 | 2) {
            return Err(LmdbError::Validation(format!(
                "invalid snapshot envelope endianness {}",
                self.endianness
            )));
        }
        if !matches!(self.pointer_width, 4 | 8) {
            return Err(LmdbError::Validation(format!(
                "invalid snapshot envelope pointer width {}",
                self.pointer_width
            )));
        }
        if self.page_size < 512 || !self.page_size.is_power_of_two() {
            return Err(LmdbError::Validation(format!(
                "invalid snapshot envelope page size {}",
                self.page_size
            )));
        }
        let page = u64::from(self.page_size);
        let min_payload = page.saturating_mul(2);
        if self.payload_len < min_payload || !self.payload_len.is_multiple_of(page) {
            return Err(LmdbError::Validation(format!(
                "invalid snapshot envelope payload_len {} for page_size {}",
                self.payload_len, self.page_size
            )));
        }
        if self.map_size < self.payload_len || !self.map_size.is_multiple_of(page) {
            return Err(LmdbError::Validation(format!(
                "invalid snapshot envelope map_size {} for payload_len {} and page_size {}",
                self.map_size, self.payload_len, self.page_size
            )));
        }
        Ok(())
    }
}

/// Verifies a snapshot envelope's architecture, LMDB page size, and BLAKE3
/// digest before atomically writing the extracted `data.mdb` image.
pub fn verify_and_extract_snapshot_envelope(
    envelope_path: &Path,
    output_data_mdb_path: &Path,
    expected_page_size: Option<u32>,
) -> Result<SnapshotEnvelopeHeader, LmdbError> {
    reject_symlink_or_dir_target(output_data_mdb_path)?;
    #[cfg(unix)]
    reject_open_env_snapshot_target(output_data_mdb_path)?;

    let mut reader = File::open(envelope_path).map_err(|source| LmdbError::Io {
        context: format!(
            "failed to open snapshot envelope {}",
            envelope_path.display()
        ),
        source,
    })?;
    let reader_meta = reader.metadata().map_err(|source| LmdbError::Io {
        context: format!(
            "failed to stat snapshot envelope {}",
            envelope_path.display()
        ),
        source,
    })?;
    if !reader_meta.is_file() {
        return Err(LmdbError::Validation(format!(
            "snapshot envelope {} must be a regular file",
            envelope_path.display()
        )));
    }
    let file_len = reader_meta.len();
    if file_len < SNAPSHOT_ENVELOPE_HEADER_LEN as u64 {
        return Err(LmdbError::Validation(format!(
            "snapshot envelope {} is truncated ({file_len} bytes < {SNAPSHOT_ENVELOPE_HEADER_LEN})",
            envelope_path.display()
        )));
    }

    let mut raw_header = [0_u8; SNAPSHOT_ENVELOPE_HEADER_LEN];
    reader
        .read_exact(&mut raw_header)
        .map_err(|source| LmdbError::Io {
            context: format!(
                "failed to read snapshot envelope header {}",
                envelope_path.display()
            ),
            source,
        })?;
    let header = SnapshotEnvelopeHeader::decode(&raw_header)?;

    if header.endianness != SnapshotEnvelopeHeader::host_endianness() {
        return Err(LmdbError::Validation(format!(
            "snapshot endianness {} is incompatible with host endianness {}",
            header.endianness,
            SnapshotEnvelopeHeader::host_endianness()
        )));
    }
    if header.pointer_width != SnapshotEnvelopeHeader::host_pointer_width() {
        return Err(LmdbError::Validation(format!(
            "snapshot pointer width {} is incompatible with host pointer width {}",
            header.pointer_width,
            SnapshotEnvelopeHeader::host_pointer_width()
        )));
    }
    let host_required_page = expected_page_size.unwrap_or(host_page_size() as u32);
    if header.page_size != host_required_page {
        return Err(LmdbError::Validation(format!(
            "snapshot LMDB page size {} does not match expected host page size {}",
            header.page_size, host_required_page
        )));
    }
    let expected_len = (SNAPSHOT_ENVELOPE_HEADER_LEN as u64)
        .checked_add(header.payload_len)
        .ok_or_else(|| {
            LmdbError::Validation("snapshot envelope declared length overflows u64".to_string())
        })?;
    if file_len != expected_len {
        return Err(LmdbError::Validation(format!(
            "snapshot envelope size mismatch: file is {file_len} bytes, header declares {expected_len}"
        )));
    }

    write_file_atomically(
        output_data_mdb_path,
        "extracted snapshot",
        |tmp_path, tmp_file| {
            let mut hasher = blake3::Hasher::new();
            let mut buf = [0_u8; 64 * 1024];
            let mut total_read = 0_u64;
            loop {
                let n = reader.read(&mut buf).map_err(|source| LmdbError::Io {
                    context: format!(
                        "failed reading snapshot envelope payload {}",
                        envelope_path.display()
                    ),
                    source,
                })?;
                if n == 0 {
                    break;
                }
                total_read = total_read.saturating_add(n as u64);
                if total_read > header.payload_len {
                    return Err(LmdbError::Validation(format!(
                        "snapshot payload length exceeded declared {} bytes",
                        header.payload_len
                    )));
                }
                hasher.update(&buf[..n]);
                tmp_file
                    .write_all(&buf[..n])
                    .map_err(|source| LmdbError::Io {
                        context: format!(
                            "failed writing extracted snapshot temp {}",
                            tmp_path.display()
                        ),
                        source,
                    })?;
            }
            if total_read != header.payload_len {
                return Err(LmdbError::Validation(format!(
                    "snapshot payload truncated: expected {} bytes, got {total_read}",
                    header.payload_len
                )));
            }
            if *hasher.finalize().as_bytes() != header.blake3_hash {
                return Err(LmdbError::Validation(
                    "snapshot envelope BLAKE3 checksum mismatch".to_string(),
                ));
            }
            Ok(header)
        },
    )
}

/// Retention policy applied automatically after writes to [`LmdbTimeseriesStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RotationPolicy {
    /// Retain all samples indefinitely.
    Forever,
    /// Keep only the newest `max_count` samples per `series_key` (`max_count >= 1`).
    Circular { max_count: usize },
    /// Evict samples older than `newest_timestamp_ms.saturating_sub(max_age_ms)` per `series_key`.
    MaxAgeMs { max_age_ms: u64 },
}

/// Configuration for opening an [`LmdbTimeseriesStore`].
#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub db_name: String,
    pub map_size_bytes: usize,
    pub max_dbs: u32,
    pub max_readers: u32,
    pub rotation_policy: RotationPolicy,
    pub durability: DurabilityMode,
    pub supported_schema_epoch: Option<u32>,
    pub max_future_skew_ms: Option<u64>,
    pub series_cache_capacity: usize,
}

impl StoreConfig {
    /// Creates a store configuration using [`DurabilityMode::NoSync`].
    pub fn new(db_name: impl Into<String>, rotation_policy: RotationPolicy) -> Self {
        Self {
            db_name: db_name.into(),
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_dbs: DEFAULT_LMDB_MAX_DBS,
            max_readers: DEFAULT_LMDB_MAX_READERS,
            rotation_policy,
            durability: DurabilityMode::NoSync,
            supported_schema_epoch: None,
            max_future_skew_ms: None,
            series_cache_capacity: DEFAULT_SERIES_CACHE_CAPACITY,
        }
    }

    /// Sets the LMDB transaction commit durability mode.
    pub fn with_durability(mut self, durability: DurabilityMode) -> Self {
        self.durability = durability;
        self
    }

    /// Configures [`LmdbMultiDbStore::open_existing_read_only`] to adopt the
    /// on-disk `mm_mapsize` instead of forcing a caller-supplied map size.
    ///
    /// Read-write [`LmdbMultiDbStore::open`] still requires an explicit,
    /// non-zero page-aligned `map_size_bytes`.
    #[deprecated(
        note = "LmdbTimeseriesStore::open requires a non-zero page-aligned map_size_bytes; use MultiDbStoreConfig::with_on_disk_map_size with LmdbMultiDbStore::open_existing_read_only"
    )]
    pub fn with_on_disk_map_size(mut self) -> Self {
        self.map_size_bytes = 0;
        self
    }

    /// Enforces that on-disk `min_reader_epoch` does not exceed `epoch`.
    pub fn with_supported_schema_epoch(mut self, epoch: u32) -> Self {
        self.supported_schema_epoch = Some(epoch);
        self
    }

    /// Rejects incremental samples advancing more than `max_skew_ms` ahead of
    /// the persisted series maximum timestamp (or adjacent sorted timestamp gaps
    /// when bootstrapping an empty series via [`LmdbTimeseriesStore::upsert_batch`]
    /// / [`LmdbTimeseriesStore::upsert_batch_refs`]), protecting
    /// [`RotationPolicy::MaxAgeMs`] from wiping history on a corrupt future
    /// timestamp.
    ///
    /// [`LmdbTimeseriesStore::replace_history`] does not enforce this guard so
    /// full historical backfills and migrations remain unrestricted.
    pub fn with_max_future_skew_ms(mut self, max_skew_ms: u64) -> Self {
        self.max_future_skew_ms = Some(max_skew_ms);
        self
    }

    /// Bounds the in-memory `series_key -> series_id` cache size (`0` disables caching).
    pub fn with_series_cache_capacity(mut self, capacity: usize) -> Self {
        self.series_cache_capacity = capacity;
        self
    }
}

/// Configuration for opening an [`LmdbMultiDbStore`].
#[derive(Debug, Clone)]
pub struct MultiDbStoreConfig {
    pub db_names: Vec<String>,
    pub map_size_bytes: usize,
    pub max_dbs: u32,
    pub max_readers: u32,
    pub durability: DurabilityMode,
}

impl MultiDbStoreConfig {
    /// Creates a multi-database configuration using [`DurabilityMode::NoSync`].
    pub fn new(db_names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            db_names: db_names.into_iter().map(Into::into).collect(),
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_dbs: DEFAULT_LMDB_MAX_DBS,
            max_readers: DEFAULT_LMDB_MAX_READERS,
            durability: DurabilityMode::NoSync,
        }
    }

    /// Sets the LMDB transaction commit durability mode.
    pub fn with_durability(mut self, durability: DurabilityMode) -> Self {
        self.durability = durability;
        self
    }

    /// Configures [`LmdbMultiDbStore::open_existing_read_only`] to adopt the
    /// on-disk `mm_mapsize` instead of forcing a caller-supplied map size.
    ///
    /// Read-write [`LmdbMultiDbStore::open`] still requires an explicit,
    /// non-zero page-aligned `map_size_bytes`.
    pub fn with_on_disk_map_size(mut self) -> Self {
        self.map_size_bytes = 0;
        self
    }
}

/// Owned `(key, value)` byte pair returned by [`LmdbMultiDbStore::scan`] and
/// [`LmdbMultiDbStore::scan_prefix_with_limit`].
pub type MultiDbRow = (Vec<u8>, Vec<u8>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct EnvIdentity {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(not(unix))]
    path_hash: [u8; 32],
}

impl EnvIdentity {
    fn from_env<T>(env: &heed::Env<T>) -> Result<Self, LmdbError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let file = env
                .try_clone_inner_file()
                .map_err(|source| LmdbError::Heed {
                    context: "failed to clone LMDB data.mdb file handle for identity".to_string(),
                    source,
                })?;
            let meta = file.metadata().map_err(|source| LmdbError::Io {
                context: "failed to stat LMDB data.mdb file handle".to_string(),
                source,
            })?;
            Ok(Self {
                dev: meta.dev(),
                ino: meta.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            let canon = env
                .path()
                .canonicalize()
                .unwrap_or_else(|_| env.path().to_path_buf());
            Ok(Self {
                path_hash: *blake3::hash(canon.as_os_str().as_encoded_bytes()).as_bytes(),
            })
        }
    }

    #[cfg(unix)]
    fn matches_metadata(&self, meta: &fs::Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;
        self.dev == meta.dev() && self.ino == meta.ino()
    }
}

#[cfg(unix)]
type OpenEnvHandle = Arc<OpenEnvGuard>;
#[cfg(not(unix))]
type OpenEnvHandle = ();

#[cfg(unix)]
struct OpenEnvGuard {
    data_key: (u64, u64),
    lock_key: Option<(u64, u64)>,
}

#[cfg(unix)]
impl Drop for OpenEnvGuard {
    fn drop(&mut self) {
        let mut registry = OPEN_ENV_PATHS.lock().unwrap_or_else(|e| e.into_inner());
        OpenEnvRegistry::remove_ref(&mut registry.data_inodes, self.data_key);
        if let Some(lock_key) = self.lock_key {
            OpenEnvRegistry::remove_ref(&mut registry.lock_inodes, lock_key);
        }
    }
}

#[cfg(unix)]
fn inode_key_for_path(path: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(path).ok().map(|meta| (meta.dev(), meta.ino()))
}

#[cfg(unix)]
fn lock_inode_key(canon_root: &Path) -> Option<(u64, u64)> {
    let lock_path = if canon_root.is_dir() {
        canon_root.join("lock.mdb")
    } else {
        no_subdir_lock_path(canon_root)
    };
    inode_key_for_path(&lock_path)
}

#[cfg(unix)]
fn reject_open_env_snapshot_target(target: &Path) -> Result<(), LmdbError> {
    use std::os::unix::fs::MetadataExt;
    let registry = OPEN_ENV_PATHS.lock().unwrap_or_else(|e| e.into_inner());
    if let Ok(meta) = fs::symlink_metadata(target) {
        let key = (meta.dev(), meta.ino());
        if let Some((existing, _)) = registry
            .data_inodes
            .get(&key)
            .or_else(|| registry.lock_inodes.get(&key))
        {
            return Err(LmdbError::Validation(format!(
                "refusing to extract snapshot over live LMDB environment file (open at {}): {}",
                existing.display(),
                target.display()
            )));
        }
    }
    let parent = parent_dir_or_dot(target)?;
    if let (Ok(canon_parent), Some(file_name)) = (parent.canonicalize(), target.file_name()) {
        let resolved = canon_parent.join(file_name);
        for (env_root, _) in registry.data_inodes.values() {
            if resolved == *env_root
                || resolved == env_root.join("data.mdb")
                || resolved == env_root.join("lock.mdb")
                || resolved == no_subdir_lock_path(env_root)
            {
                return Err(LmdbError::Validation(format!(
                    "refusing to extract snapshot over live LMDB environment path (open at {}): {}",
                    env_root.display(),
                    target.display()
                )));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn open_env_with_identity_guard(
    root: &Path,
    open_fn: impl FnOnce() -> Result<heed::Env<heed::WithoutTls>, LmdbError>,
) -> Result<(heed::Env<heed::WithoutTls>, EnvIdentity, Arc<OpenEnvGuard>), LmdbError> {
    let canon_root = root.canonicalize().map_err(|source| LmdbError::Io {
        context: format!("failed to canonicalize LMDB directory {}", root.display()),
        source,
    })?;
    let mut registry = OPEN_ENV_PATHS.lock().unwrap_or_else(|e| e.into_inner());
    let data_path = canon_root.join("data.mdb");
    if let Some(key) = inode_key_for_path(&data_path) {
        OpenEnvRegistry::check_conflict(&registry.data_inodes, "data.mdb", key, &canon_root)?;
    }
    if let Some(key) = lock_inode_key(&canon_root) {
        OpenEnvRegistry::check_conflict(&registry.lock_inodes, "lock file", key, &canon_root)?;
    }

    let env = open_fn()?;
    let env_id = EnvIdentity::from_env(&env)?;
    let data_key = (env_id.dev, env_id.ino);
    let lock_key = lock_inode_key(&canon_root);

    let conflict =
        OpenEnvRegistry::check_conflict(&registry.data_inodes, "data.mdb", data_key, &canon_root)
            .and_then(|()| {
                if let Some(lk) = lock_key {
                    OpenEnvRegistry::check_conflict(
                        &registry.lock_inodes,
                        "lock file",
                        lk,
                        &canon_root,
                    )
                } else {
                    Ok(())
                }
            });
    if let Err(err) = conflict {
        // An external concurrent rename/hardlink swapped an already-open inode
        // into `canon_root` between pre-check and `open_fn()`. Dropping `env`
        // would invoke `mdb_env_close`, releasing POSIX `fcntl` locks held by
        // the live handle on the same inode. Leak this handle instead so the
        // live environment stays locked and consistent.
        std::mem::forget(env);
        return Err(err);
    }

    OpenEnvRegistry::insert_ref(&mut registry.data_inodes, data_key, &canon_root);
    if let Some(lk) = lock_key {
        OpenEnvRegistry::insert_ref(&mut registry.lock_inodes, lk, &canon_root);
    }
    Ok((env, env_id, Arc::new(OpenEnvGuard { data_key, lock_key })))
}

#[cfg(unix)]
fn register_existing_env_guard(
    env: &heed::Env<heed::WithoutTls>,
) -> Result<(EnvIdentity, Arc<OpenEnvGuard>), LmdbError> {
    let canon_root = env.path().canonicalize().map_err(|source| LmdbError::Io {
        context: format!(
            "failed to canonicalize LMDB directory {}",
            env.path().display()
        ),
        source,
    })?;
    let env_id = EnvIdentity::from_env(env)?;
    let data_key = (env_id.dev, env_id.ino);
    let lock_key = lock_inode_key(&canon_root);
    let mut registry = OPEN_ENV_PATHS.lock().unwrap_or_else(|e| e.into_inner());
    OpenEnvRegistry::check_conflict(&registry.data_inodes, "data.mdb", data_key, &canon_root)?;
    if let Some(lk) = lock_key {
        OpenEnvRegistry::check_conflict(&registry.lock_inodes, "lock file", lk, &canon_root)?;
    }
    OpenEnvRegistry::insert_ref(&mut registry.data_inodes, data_key, &canon_root);
    if let Some(lk) = lock_key {
        OpenEnvRegistry::insert_ref(&mut registry.lock_inodes, lk, &canon_root);
    }
    Ok((env_id, Arc::new(OpenEnvGuard { data_key, lock_key })))
}

fn open_env_guarded(
    root: &Path,
    label: &str,
    map_size_bytes: usize,
    max_dbs: u32,
    max_readers: u32,
    flags: heed::EnvFlags,
) -> Result<(heed::Env<heed::WithoutTls>, EnvIdentity, OpenEnvHandle), LmdbError> {
    let effective_max_dbs = max_dbs.saturating_add(INTERNAL_RESERVED_DBS);
    let open_env = || {
        // SAFETY: `heed` tracks canonicalized open paths in-process, our Unix
        // guard additionally rejects different-path `data.mdb`/`lock.mdb`
        // `(dev, ino)` double-opens (preventing POSIX `fcntl` lock release),
        // `WithoutTls` binds reader slots to transactions rather than OS
        // threads, and limits are validated prior to open.
        unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            if map_size_bytes != 0 {
                opts.map_size(map_size_bytes);
            }
            opts.max_dbs(effective_max_dbs).max_readers(max_readers);
            if !flags.is_empty() {
                opts.flags(flags);
            }
            opts.open(root)
        }
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} env {}", root.display()),
            source,
        })
    };
    #[cfg(unix)]
    {
        open_env_with_identity_guard(root, open_env)
    }
    #[cfg(not(unix))]
    {
        let env = open_env()?;
        let env_id = EnvIdentity::from_env(&env)?;
        Ok((env, env_id, ()))
    }
}

fn write_file_atomically<T, F>(target: &Path, label: &str, write_fn: F) -> Result<T, LmdbError>
where
    F: FnOnce(&Path, &mut File) -> Result<T, LmdbError>,
{
    let parent = parent_dir_or_dot(target)?;
    let (tmp_path, mut tmp_file) = create_unique_temp_file(target)?;

    let result = (|| -> Result<T, LmdbError> {
        let out = write_fn(&tmp_path, &mut tmp_file)?;
        tmp_file.sync_all().map_err(|source| LmdbError::Io {
            context: format!("failed to fsync {label} temp {}", tmp_path.display()),
            source,
        })?;
        drop(tmp_file);
        fs::rename(&tmp_path, target).map_err(|source| LmdbError::Io {
            context: format!(
                "failed to atomically rename {label} {} to {}",
                tmp_path.display(),
                target.display()
            ),
            source,
        })?;
        fsync_dir_io(parent).map_err(|source| LmdbError::Io {
            context: format!("failed to fsync {label} parent {}", parent.display()),
            source,
        })?;
        Ok(out)
    })();

    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

fn paths_equal_target(a: &Path, b: &Path) -> bool {
    #[cfg(windows)]
    {
        a.to_string_lossy()
            .eq_ignore_ascii_case(&b.to_string_lossy())
    }
    #[cfg(not(windows))]
    {
        a == b
    }
}

fn no_subdir_lock_path(env_path: &Path) -> PathBuf {
    let mut raw = env_path.as_os_str().to_os_string();
    raw.push("-lock");
    PathBuf::from(raw)
}

fn lookup_db(
    dbs: &HashMap<String, heed::Database<Bytes, Bytes>>,
    label: &str,
    db_name: &str,
) -> Result<heed::Database<Bytes, Bytes>, LmdbError> {
    dbs.get(db_name).copied().ok_or_else(|| {
        LmdbError::InvalidKey(format!("unknown {label} db {}", sanitize_for_log(db_name)))
    })
}

fn walk_prefix_while_in_txn<F>(
    db: heed::Database<Bytes, Bytes>,
    rtxn: &heed::RoTxn<'_>,
    label: &str,
    db_name: &str,
    prefix: &[u8],
    start_key: &[u8],
    mut visit: F,
) -> Result<(), LmdbError>
where
    F: FnMut(&[u8], &[u8]) -> Result<std::ops::ControlFlow<()>, LmdbError>,
{
    let range = prefix_range(prefix, start_key);
    let iter = db.range(rtxn, &range).map_err(|source| LmdbError::Heed {
        context: format!(
            "failed to range-iterate {label} db={} start={}",
            sanitize_for_log(db_name),
            key_for_log(start_key.max(prefix))
        ),
        source,
    })?;
    for row in iter {
        let (key, value) = row.map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reading {label} prefix-scan row db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?;
        if !key.starts_with(prefix) || visit(key, value)?.is_break() {
            break;
        }
    }
    Ok(())
}

fn delete_prefix_in_db<F>(
    db: heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
    db_name: &str,
    prefix: &[u8],
    max_delete: Option<usize>,
    mut on_delete: F,
) -> Result<usize, LmdbError>
where
    F: FnMut(&[u8]) -> Result<(), LmdbError>,
{
    if max_delete == Some(0) {
        return Ok(0);
    }
    let range = prefix_range(prefix, prefix);
    let mut iter = db
        .remap_data_type::<DecodeIgnore>()
        .range_mut(wtxn, &range)
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed opening {label} prefix-delete cursor db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?;
    let mut deleted = 0usize;
    while max_delete.is_none_or(|limit| deleted < limit) {
        let Some(row) = iter.next() else {
            break;
        };
        let (key, ()) = row.map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reading {label} prefix-delete row db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?;
        if !key.starts_with(prefix) {
            break;
        }
        on_delete(key)?;
        // SAFETY: `on_delete` borrows `key` with a higher-ranked lifetime
        // scoped strictly to the call above, and `key` is never referenced
        // again after `del_current`.
        let removed = unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
            context: format!(
                "failed deleting {label} prefix row db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?;
        if removed {
            deleted += 1;
        }
    }
    Ok(deleted)
}

/// Multi-database LMDB store supporting atomic cross-DB read/write transactions
/// and streaming snapshot installation.
#[derive(Clone)]
pub struct LmdbMultiDbStore {
    env: heed::Env<heed::WithoutTls>,
    env_id: EnvIdentity,
    dbs: HashMap<String, heed::Database<Bytes, Bytes>>,
    label: String,
    durability: DurabilityMode,
    #[cfg(unix)]
    _open_guard: Option<Arc<OpenEnvGuard>>,
}

impl std::fmt::Debug for LmdbMultiDbStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut db_names = self.dbs.keys().collect::<Vec<_>>();
        db_names.sort();
        f.debug_struct("LmdbMultiDbStore")
            .field("label", &self.label)
            .field("db_names", &db_names)
            .field("durability", &self.durability)
            .finish()
    }
}

impl LmdbMultiDbStore {
    /// Forces every committed LMDB page to stable storage.
    ///
    /// When configured with [`DurabilityMode::NoSync`] (the default), ordinary
    /// commits skip `fsync`. Callers issuing a durable external acknowledgement
    /// must call this after the transaction commits and before acknowledging it.
    pub fn force_sync(&self) -> Result<(), LmdbError> {
        self.env.force_sync().map_err(|source| LmdbError::Heed {
            context: format!("failed to force-sync {}", self.label),
            source,
        })
    }

    /// Returns the configured commit durability mode.
    pub fn durability(&self) -> DurabilityMode {
        self.durability
    }

    /// Returns a shared reference to the underlying LMDB environment.
    pub fn env(&self) -> &heed::Env<heed::WithoutTls> {
        &self.env
    }

    /// Canonical directory this environment was opened at (holding `data.mdb`
    /// and `lock.mdb`). Callers handed an already-open store use it to verify
    /// which on-disk image backs the handle.
    pub fn env_path(&self) -> &Path {
        self.env.path()
    }

    /// Cached open-file identity for this LMDB environment.
    pub(crate) fn env_identity(&self) -> EnvIdentity {
        self.env_id
    }

    /// Begins closing the underlying environment, returning an event that can
    /// be awaited before renaming or unlinking the environment directory.
    pub fn prepare_for_closing(self) -> heed::EnvClosingEvent {
        self.env.prepare_for_closing()
    }

    /// Copies the LMDB environment to `data_mdb_path` atomically and durably
    /// using LMDB's native non-compacting copy path.
    ///
    /// Writes to a sibling `O_EXCL` temporary file, flushes it via `sync_all()`,
    /// atomically renames it into place, and syncs the parent directory. Rejects
    /// symlinks and self-overwrites of the live environment's own `data.mdb`.
    ///
    /// Note: raw LMDB `data.mdb` files are tied to the host OS page size and
    /// architecture. For cross-host snapshot transfer, prefer
    /// [`Self::export_snapshot_envelope`] and [`verify_and_extract_snapshot_envelope`].
    pub fn copy_env_image_fast(&self, data_mdb_path: &Path) -> Result<(), LmdbError> {
        self.reject_invalid_snapshot_target(data_mdb_path)?;
        let op_label = format!("{} snapshot", self.label);
        write_file_atomically(data_mdb_path, &op_label, |tmp_path, tmp_file| {
            self.env
                .copy_to_file(tmp_file, heed::CompactionOption::Disabled)
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed to fast-copy {} env to {}",
                        self.label,
                        tmp_path.display()
                    ),
                    source,
                })
        })
    }

    /// Exports a durable, checksummed snapshot envelope carrying host endianness,
    /// pointer width, LMDB page size, byte length, and BLAKE3 digest.
    pub fn export_snapshot_envelope(
        &self,
        envelope_path: &Path,
    ) -> Result<SnapshotEnvelopeHeader, LmdbError> {
        self.reject_invalid_snapshot_target(envelope_path)?;
        let op_label = format!("{} snapshot envelope", self.label);
        write_file_atomically(envelope_path, &op_label, |_tmp_path, env_tmp_file| {
            env_tmp_file
                .write_all(&[0_u8; SNAPSHOT_ENVELOPE_HEADER_LEN])
                .and_then(|()| env_tmp_file.flush())
                .map_err(|source| LmdbError::Io {
                    context: "failed writing placeholder snapshot envelope header".to_string(),
                    source,
                })?;

            self.env
                .copy_to_file(env_tmp_file, heed::CompactionOption::Disabled)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed to copy {} env for snapshot envelope", self.label),
                    source,
                })?;

            env_tmp_file
                .seek(SeekFrom::Start(SNAPSHOT_ENVELOPE_HEADER_LEN as u64))
                .map_err(|source| LmdbError::Io {
                    context: "failed seeking snapshot envelope payload".to_string(),
                    source,
                })?;

            let mut hasher = blake3::Hasher::new();
            let mut payload_len = 0_u64;
            let mut buf = [0_u8; 64 * 1024];
            loop {
                let n = env_tmp_file
                    .read(&mut buf)
                    .map_err(|source| LmdbError::Io {
                        context: "failed reading snapshot envelope payload for hashing".to_string(),
                        source,
                    })?;
                if n == 0 {
                    break;
                }
                payload_len = payload_len.saturating_add(n as u64);
                hasher.update(&buf[..n]);
            }

            let header = SnapshotEnvelopeHeader {
                format_version: 1,
                endianness: SnapshotEnvelopeHeader::host_endianness(),
                pointer_width: SnapshotEnvelopeHeader::host_pointer_width(),
                page_size: self.env.stat().page_size,
                map_size: self.env.info().map_size as u64,
                payload_len,
                blake3_hash: *hasher.finalize().as_bytes(),
            };
            env_tmp_file
                .seek(SeekFrom::Start(0))
                .and_then(|_| env_tmp_file.write_all(&header.encode()))
                .map_err(|source| LmdbError::Io {
                    context: "failed finalizing snapshot envelope header".to_string(),
                    source,
                })?;
            Ok(header)
        })
    }

    fn reject_invalid_snapshot_target(&self, target: &Path) -> Result<(), LmdbError> {
        reject_symlink_or_dir_target(target)?;
        let env_path = self.env.path();
        let live_data = env_path.join("data.mdb");
        let live_lock = env_path.join("lock.mdb");
        let live_nosubdir_lock = no_subdir_lock_path(env_path);

        match fs::symlink_metadata(target) {
            Ok(meta) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::MetadataExt;
                    if self.env_id.matches_metadata(&meta) {
                        return Err(LmdbError::Validation(format!(
                            "refusing to overwrite live {} data.mdb at {}",
                            self.label,
                            target.display()
                        )));
                    }
                    for lock_path in [&live_lock, &live_nosubdir_lock] {
                        if let Ok(lock_meta) = fs::metadata(lock_path)
                            && meta.dev() == lock_meta.dev()
                            && meta.ino() == lock_meta.ino()
                        {
                            return Err(LmdbError::Validation(format!(
                                "refusing to overwrite live {} lock file at {}",
                                self.label,
                                target.display()
                            )));
                        }
                    }
                }
                #[cfg(not(unix))]
                let _ = meta;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(LmdbError::Io {
                    context: format!("failed to inspect snapshot target {}", target.display()),
                    source,
                });
            }
        }
        let parent = parent_dir_or_dot(target)?;
        if let (Ok(canon_parent), Some(file_name)) = (parent.canonicalize(), target.file_name()) {
            let resolved = canon_parent.join(file_name);
            if paths_equal_target(&resolved, env_path)
                || paths_equal_target(&resolved, &live_data)
                || paths_equal_target(&resolved, &live_lock)
                || paths_equal_target(&resolved, &live_nosubdir_lock)
            {
                return Err(LmdbError::Validation(format!(
                    "refusing to overwrite live {} environment file at {}",
                    self.label,
                    target.display()
                )));
            }
        }
        Ok(())
    }

    /// Creates (if needed) and opens a multi-database LMDB environment.
    pub fn open(
        root: &Path,
        config: MultiDbStoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        validate_multi_db_names(&config.db_names, &label)?;
        validate_env_limits(
            config.map_size_bytes,
            config.max_dbs,
            config.max_readers,
            config.db_names.len(),
            &label,
        )?;
        let _migration_lock = acquire_optional_migration_shared_lock(root)?;
        check_no_unfinished_migration_journal(root)?;

        fs::create_dir_all(root).map_err(|source| LmdbError::Io {
            context: format!("failed to create {label} dir {}", root.display()),
            source,
        })?;

        let (env, env_id, open_guard) = open_env_guarded(
            root,
            &label,
            config.map_size_bytes,
            config.max_dbs,
            config.max_readers,
            config.durability.env_flags(),
        )?;

        let mut store = Self::from_env_with_guard(env, env_id, open_guard, config.db_names, label)?;
        store.durability = config.durability;
        Ok(store)
    }

    /// Opens named databases in a caller-owned environment. The caller sets
    /// capacity and durability flags before opening the environment and must
    /// release any outstanding write transaction before calling this method.
    pub fn from_env(
        env: heed::Env<heed::WithoutTls>,
        names: impl IntoIterator<Item = impl Into<String>>,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        let collected_names = names.into_iter().map(Into::into).collect::<Vec<String>>();
        validate_multi_db_names(&collected_names, &label)?;
        #[cfg(unix)]
        let (env_id, open_guard) = register_existing_env_guard(&env)?;
        #[cfg(not(unix))]
        let (env_id, open_guard) = (EnvIdentity::from_env(&env)?, ());
        Self::from_env_with_guard(env, env_id, open_guard, collected_names, label)
    }

    fn from_env_with_guard(
        env: heed::Env<heed::WithoutTls>,
        env_id: EnvIdentity,
        open_guard: OpenEnvHandle,
        collected_names: Vec<String>,
        label: String,
    ) -> Result<Self, LmdbError> {
        let root = env.path();
        env.clear_stale_readers()
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to reclaim stale {label} readers in {}",
                    root.display()
                ),
                source,
            })?;

        let durability = infer_durability_from_env(&env);

        let mut wtxn = env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} db-init write txn"),
            source,
        })?;
        let mut dbs = HashMap::with_capacity(collected_names.len());
        for db_name in collected_names {
            let db = env
                .create_database::<Bytes, Bytes>(&mut wtxn, Some(db_name.as_str()))
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed to create {label} db {}", sanitize_for_log(&db_name)),
                    source,
                })?;
            dbs.insert(db_name, db);
        }
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {label} db init"),
            source,
        })?;

        #[cfg(not(unix))]
        let () = open_guard;
        Ok(Self {
            env,
            env_id,
            dbs,
            label,
            durability,
            #[cfg(unix)]
            _open_guard: Some(open_guard),
        })
    }

    /// Opens an existing multi-database environment without permitting mutation.
    ///
    /// The environment directory and every configured named database must
    /// already exist. Note that on writable filesystems LMDB still opens or
    /// creates `lock.mdb` to register reader slots (requiring directory/lockfile
    /// permissions matching the environment owner unless mounted `EROFS`).
    ///
    /// Call [`MultiDbStoreConfig::with_on_disk_map_size`] to adopt the on-disk
    /// `mm_mapsize` instead of forcing an explicit map size.
    pub fn open_existing_read_only(
        root: &Path,
        config: MultiDbStoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        validate_multi_db_names(&config.db_names, &label)?;
        if config.map_size_bytes == 0 {
            validate_env_counts(
                config.max_dbs,
                config.max_readers,
                config.db_names.len(),
                &label,
            )?;
        } else {
            validate_env_limits(
                config.map_size_bytes,
                config.max_dbs,
                config.max_readers,
                config.db_names.len(),
                &label,
            )?;
        }
        let _migration_lock = acquire_optional_migration_shared_lock(root)?;
        check_no_unfinished_migration_journal(root)?;

        let (env, env_id, open_guard) = open_env_guarded(
            root,
            &label,
            config.map_size_bytes,
            config.max_dbs,
            config.max_readers,
            heed::EnvFlags::READ_ONLY,
        )?;
        let dbs = {
            let rtxn = env.read_txn().map_err(|source| LmdbError::Heed {
                context: format!("failed to open {label} database-discovery read txn"),
                source,
            })?;
            let mut dbs = HashMap::with_capacity(config.db_names.len());
            for db_name in config.db_names {
                let db = env
                    .open_database::<Bytes, Bytes>(&rtxn, Some(db_name.as_str()))
                    .map_err(|source| LmdbError::Heed {
                        context: format!(
                            "failed to open existing read-only {label} db {}",
                            sanitize_for_log(&db_name)
                        ),
                        source,
                    })?
                    .ok_or_else(|| {
                        LmdbError::Validation(format!(
                            "required existing {label} db {} does not exist",
                            sanitize_for_log(&db_name)
                        ))
                    })?;
                dbs.insert(db_name, db);
            }
            rtxn.commit().map_err(|source| LmdbError::Heed {
                context: format!("failed to commit {label} database-discovery read txn"),
                source,
            })?;
            dbs
        };

        #[cfg(not(unix))]
        let () = open_guard;
        Ok(Self {
            env,
            env_id,
            dbs,
            label,
            durability: config.durability,
            #[cfg(unix)]
            _open_guard: Some(open_guard),
        })
    }

    /// Reads an owned copy of `key` from `db_name`.
    pub fn read(&self, db_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} read txn", self.label),
            source,
        })?;
        db.get(&rtxn, key)
            .map(|value| value.map(ToOwned::to_owned))
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={} key={}",
                    self.label,
                    sanitize_for_log(db_name),
                    key_for_log(key)
                ),
                source,
            })
    }

    /// Scans all rows of `db_name` in ascending lexicographic key order.
    pub fn scan(&self, db_name: &str) -> Result<Vec<MultiDbRow>, LmdbError> {
        let db = self.db(db_name)?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} scan read txn", self.label),
            source,
        })?;
        let iter = db.iter(&rtxn).map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to scan {} db={}",
                self.label,
                sanitize_for_log(db_name)
            ),
            source,
        })?;
        let mut out = Vec::new();
        for row in iter {
            let (key, value) = row.map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} scan row db={}",
                    self.label,
                    sanitize_for_log(db_name)
                ),
                source,
            })?;
            out.push((key.to_vec(), value.to_vec()));
        }
        Ok(out)
    }

    /// Bounded prefix scan: returns up to `limit` rows whose key starts with
    /// `prefix` AND is `>= start_key` (lexicographic). Allocates O(limit).
    /// Supports empty `prefix = b""` and `start_key = b""` for full-DB pagination.
    pub fn scan_prefix_with_limit(
        &self,
        db_name: &str,
        prefix: &[u8],
        start_key: &[u8],
        limit: usize,
    ) -> Result<Vec<MultiDbRow>, LmdbError> {
        let db = self.db(db_name)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} prefix-scan read txn", self.label),
            source,
        })?;
        let mut out = Vec::with_capacity(limit.min(1024));
        walk_prefix_while_in_txn(
            db,
            &rtxn,
            &self.label,
            db_name,
            prefix,
            start_key,
            |key, value| {
                out.push((key.to_vec(), value.to_vec()));
                if out.len() >= limit {
                    Ok(std::ops::ControlFlow::Break(()))
                } else {
                    Ok(std::ops::ControlFlow::Continue(()))
                }
            },
        )?;
        Ok(out)
    }

    /// Bulk delete by exact keys inside one write txn (`O(M log N)` for `M` keys).
    /// Returns the count of keys actually removed.
    pub fn delete_keys_batch(&self, db_name: &str, keys: &[Vec<u8>]) -> Result<usize, LmdbError> {
        let db = self.db(db_name)?;
        if keys.is_empty() {
            return Ok(0);
        }
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} bulk-delete write txn", self.label),
            source,
        })?;
        let mut deleted = 0usize;
        for key in keys {
            let removed =
                db.delete(&mut wtxn, key.as_slice())
                    .map_err(|source| LmdbError::Heed {
                        context: format!(
                            "failed deleting {} db={} key={}",
                            self.label,
                            sanitize_for_log(db_name),
                            key_for_log(key.as_slice())
                        ),
                        source,
                    })?;
            if removed {
                deleted += 1;
            }
        }
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} bulk-delete db={}",
                self.label,
                sanitize_for_log(db_name)
            ),
            source,
        })?;
        Ok(deleted)
    }

    /// Runs `f` inside one read-only transaction: a single coherent MVCC
    /// snapshot for `get` and borrowed `walk_prefix` calls without taking the
    /// LMDB writer lock.
    pub fn read_transaction<T, F>(&self, f: F) -> Result<T, LmdbError>
    where
        F: FnOnce(&LmdbMultiDbReadTxn<'_>) -> Result<T, LmdbError>,
    {
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} read txn", self.label),
            source,
        })?;
        let txn = LmdbMultiDbReadTxn {
            label: &self.label,
            dbs: &self.dbs,
            rtxn,
        };
        f(&txn)
    }

    /// Runs `f` inside one atomic write transaction across all configured named
    /// databases, rolling back automatically on error.
    pub fn write_transaction<T, F>(&self, f: F) -> Result<T, LmdbError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>) -> Result<T, LmdbError>,
    {
        let wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} multi-db write txn", self.label),
            source,
        })?;
        let mut txn = LmdbMultiDbWriteTxn {
            env_id: self.env_id,
            env_path: self.env.path(),
            label: self.label.as_str(),
            dbs: &self.dbs,
            wtxn,
        };
        let out = f(&mut txn)?;
        txn.wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {} multi-db write txn", self.label),
            source,
        })?;
        Ok(out)
    }

    /// Atomically replaces explicitly named databases from a stable source snapshot.
    ///
    /// Acquires the write transaction **before** opening the source read
    /// snapshot so concurrent writers cannot commit a lost update in between.
    /// Note: when `source_db_name` is also in `destination_db_names`, the pinned
    /// read snapshot keeps pre-clear pages allocated until the read cursor drops,
    /// requiring roughly `2x` working-set headroom in `map_size_bytes`.
    pub fn install_snapshot_from_db<T, ApplyRow, Finalize>(
        &self,
        source_db_name: &str,
        destination_db_names: &[&str],
        mut apply_row: ApplyRow,
        finalize: Finalize,
    ) -> Result<T, LmdbError>
    where
        ApplyRow: FnMut(&mut LmdbMultiDbWriteTxn<'_>, &[u8], &[u8]) -> Result<(), LmdbError>,
        Finalize: FnOnce(&mut LmdbMultiDbWriteTxn<'_>) -> Result<T, LmdbError>,
    {
        if destination_db_names.is_empty() {
            return Err(LmdbError::Validation(
                "snapshot install needs at least one destination DB".to_string(),
            ));
        }

        let source_db = self.db(source_db_name)?;
        let mut seen_dest = HashSet::with_capacity(destination_db_names.len());
        for destination_db_name in destination_db_names {
            self.db(destination_db_name)?;
            if !seen_dest.insert(*destination_db_name) {
                return Err(LmdbError::Validation(format!(
                    "duplicate snapshot destination DB {}",
                    sanitize_for_log(destination_db_name)
                )));
            }
        }

        // Acquire the writer lock FIRST so no concurrent commit can land between
        // capturing `rtxn` and clearing/repopulating `destination_db_names`.
        let wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} snapshot-install write txn", self.label),
            source,
        })?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to open {} snapshot-source read txn db={}",
                self.label,
                sanitize_for_log(source_db_name)
            ),
            source,
        })?;
        let mut txn = LmdbMultiDbWriteTxn {
            env_id: self.env_id,
            env_path: self.env.path(),
            label: self.label.as_str(),
            dbs: &self.dbs,
            wtxn,
        };

        for destination_db_name in destination_db_names {
            let destination_db = txn.db(destination_db_name)?;
            destination_db
                .clear(&mut txn.wtxn)
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed clearing {} snapshot destination db={}",
                        self.label,
                        sanitize_for_log(destination_db_name)
                    ),
                    source,
                })?;
        }

        {
            let source_rows = source_db.iter(&rtxn).map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to iterate {} snapshot source db={}",
                    self.label,
                    sanitize_for_log(source_db_name)
                ),
                source,
            })?;
            for row in source_rows {
                let (key, value) = row.map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed reading {} snapshot source row db={}",
                        self.label,
                        sanitize_for_log(source_db_name)
                    ),
                    source,
                })?;
                apply_row(&mut txn, key, value)?;
            }
        }
        // Release the read snapshot before finalize & commit so its reader slot
        // and pinned pages are freed immediately.
        drop(rtxn);

        let out = finalize(&mut txn)?;
        txn.wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {} snapshot install", self.label),
            source,
        })?;
        Ok(out)
    }

    fn db(&self, db_name: &str) -> Result<heed::Database<Bytes, Bytes>, LmdbError> {
        lookup_db(&self.dbs, &self.label, db_name)
    }
}

/// Read-only transaction handed to [`LmdbMultiDbStore::read_transaction`].
pub struct LmdbMultiDbReadTxn<'a> {
    label: &'a str,
    dbs: &'a HashMap<String, heed::Database<Bytes, Bytes>>,
    rtxn: heed::RoTxn<'a, heed::WithoutTls>,
}

impl LmdbMultiDbReadTxn<'_> {
    /// Returns bytes borrowed directly from this MVCC snapshot without copying.
    pub fn get_borrowed(&self, db_name: &str, key: &[u8]) -> Result<Option<&[u8]>, LmdbError> {
        self.db(db_name)?
            .get(&self.rtxn, key)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={} key={}",
                    self.label,
                    sanitize_for_log(db_name),
                    key_for_log(key)
                ),
                source,
            })
    }

    /// Walks a prefix in key order from inclusive `start_key` (clamped to `prefix`).
    /// Supports `prefix = b""` and `start_key = b""`.
    pub fn walk_prefix_while<F>(
        &self,
        db_name: &str,
        prefix: &[u8],
        start_key: &[u8],
        visit: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(&[u8], &[u8]) -> Result<std::ops::ControlFlow<()>, LmdbError>,
    {
        let db = self.db(db_name)?;
        walk_prefix_while_in_txn(
            db, &self.rtxn, self.label, db_name, prefix, start_key, visit,
        )
    }

    /// Returns an owned copy of `key` from `db_name` within this snapshot.
    pub fn get(&self, db_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        db.get(&self.rtxn, key)
            .map(|value| value.map(ToOwned::to_owned))
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={} key={}",
                    self.label,
                    sanitize_for_log(db_name),
                    key_for_log(key)
                ),
                source,
            })
    }

    /// Visits rows in lexicographic key order starting at inclusive `start_key`
    /// while restricting the walk to `prefix`. Supports `prefix = b""`.
    pub fn walk_prefix<F>(
        &self,
        db_name: &str,
        prefix: &[u8],
        start_key: &[u8],
        mut visit: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(&[u8], &[u8]) -> Result<(), LmdbError>,
    {
        self.walk_prefix_while(db_name, prefix, start_key, |key, value| {
            visit(key, value)?;
            Ok(std::ops::ControlFlow::Continue(()))
        })
    }

    fn db(&self, db_name: &str) -> Result<heed::Database<Bytes, Bytes>, LmdbError> {
        lookup_db(self.dbs, self.label, db_name)
    }
}

/// Read-write transaction handed to [`LmdbMultiDbStore::write_transaction`].
pub struct LmdbMultiDbWriteTxn<'a> {
    env_id: EnvIdentity,
    env_path: &'a Path,
    label: &'a str,
    dbs: &'a HashMap<String, heed::Database<Bytes, Bytes>>,
    wtxn: heed::RwTxn<'a>,
}

impl<'env> LmdbMultiDbWriteTxn<'env> {
    /// Returns `true` when this write transaction belongs to the exact same
    /// open LMDB environment as `env` (short-circuiting on path mismatch before
    /// verifying open-file `(dev, ino)` identity).
    pub fn belongs_to_env(&self, env: &heed::Env<heed::WithoutTls>) -> bool {
        if self.env_path != env.path() {
            return false;
        }
        EnvIdentity::from_env(env).is_ok_and(|other_id| self.env_id == other_id)
    }

    /// Borrows the current write transaction for domain code sharing the exact
    /// same open LMDB environment (verified by open file `(dev, ino)` identity
    /// and canonical environment path).
    ///
    /// Note: `shared-lmdb` does not automatically log mutations made directly
    /// through [`heed::RwTxn`]; callers maintaining a replication log must record
    /// corresponding changelog/tombstone entries within the same closure.
    pub fn write_txn_for(
        &mut self,
        env: &heed::Env<heed::WithoutTls>,
    ) -> Option<&mut heed::RwTxn<'env>> {
        self.belongs_to_env(env).then_some(&mut self.wtxn)
    }

    /// Syscall-free variant of [`Self::write_txn_for`] for callers that cache
    /// [`LmdbMultiDbStore::env_identity`] at construction time.
    pub(crate) fn write_txn_for_env_id(
        &mut self,
        env_id: EnvIdentity,
        env_path: &Path,
    ) -> Option<&mut heed::RwTxn<'env>> {
        (self.env_id == env_id && self.env_path == env_path).then_some(&mut self.wtxn)
    }

    /// Reads an owned value from `db_name`, observing uncommitted writes in this transaction.
    pub fn get(&self, db_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        db.get(&self.wtxn, key)
            .map(|value| value.map(ToOwned::to_owned))
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={} key={}",
                    self.label,
                    sanitize_for_log(db_name),
                    key_for_log(key)
                ),
                source,
            })
    }

    /// Visits rows in lexicographic key order starting at inclusive `start_key`
    /// while restricting the walk to `prefix`. Supports `prefix = b""`.
    pub fn walk_prefix<F>(
        &self,
        db_name: &str,
        prefix: &[u8],
        start_key: &[u8],
        mut visit: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(&[u8], &[u8]) -> Result<(), LmdbError>,
    {
        let db = self.db(db_name)?;
        walk_prefix_while_in_txn(
            db,
            &self.wtxn,
            self.label,
            db_name,
            prefix,
            start_key,
            |key, value| {
                visit(key, value)?;
                Ok(std::ops::ControlFlow::Continue(()))
            },
        )
    }

    /// Deletes every row whose key starts with `prefix` in `O(1)` auxiliary memory.
    /// Supports `prefix = b""` to delete all rows in `db_name`.
    pub fn delete_prefix(&mut self, db_name: &str, prefix: &[u8]) -> Result<usize, LmdbError> {
        self.delete_prefix_with_callback(db_name, prefix, |_| Ok(()))
    }

    /// Deletes every row whose key starts with `prefix` using cursor deletion
    /// (`O(1)` heap memory), invoking `on_delete(key)` before each key is removed
    /// so replication callers can record per-key tombstones without pre-scanning.
    pub fn delete_prefix_with_callback<F>(
        &mut self,
        db_name: &str,
        prefix: &[u8],
        on_delete: F,
    ) -> Result<usize, LmdbError>
    where
        F: FnMut(&[u8]) -> Result<(), LmdbError>,
    {
        let db = self.db(db_name)?;
        delete_prefix_in_db(
            db,
            &mut self.wtxn,
            self.label,
            db_name,
            prefix,
            None,
            on_delete,
        )
    }

    /// Deletes at most `max_delete` keys starting with `prefix`, returning the
    /// deleted keys so replication layers can emit bounded tombstone batches.
    pub fn delete_prefix_bounded(
        &mut self,
        db_name: &str,
        prefix: &[u8],
        max_delete: usize,
    ) -> Result<Vec<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        let mut removed_keys = Vec::with_capacity(max_delete.min(1024));
        delete_prefix_in_db(
            db,
            &mut self.wtxn,
            self.label,
            db_name,
            prefix,
            Some(max_delete),
            |key| {
                removed_keys.push(key.to_vec());
                Ok(())
            },
        )?;
        Ok(removed_keys)
    }

    /// Inserts or overwrites `(key, value)` in `db_name`.
    pub fn put(&mut self, db_name: &str, key: &[u8], value: &[u8]) -> Result<(), LmdbError> {
        let db = self.db(db_name)?;
        db.put(&mut self.wtxn, key, value)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed writing {} db={} key={}",
                    self.label,
                    sanitize_for_log(db_name),
                    key_for_log(key)
                ),
                source,
            })
    }

    /// Deletes `key` from `db_name` if present.
    pub fn delete(&mut self, db_name: &str, key: &[u8]) -> Result<(), LmdbError> {
        let db = self.db(db_name)?;
        db.delete(&mut self.wtxn, key)
            .map(|_| ())
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed deleting {} db={} key={}",
                    self.label,
                    sanitize_for_log(db_name),
                    key_for_log(key)
                ),
                source,
            })
    }

    fn db(&self, db_name: &str) -> Result<heed::Database<Bytes, Bytes>, LmdbError> {
        lookup_db(self.dbs, self.label, db_name)
    }
}

/// LMDB-backed timeseries store keyed by fixed 16-byte dictionary-interned keys
/// (`[series_id_be64][timestamp_be64]`) with `O(log N + excess)` retention trimming.
#[derive(Clone)]
pub struct LmdbTimeseriesStore {
    env: heed::Env<heed::WithoutTls>,
    db: heed::Database<Bytes, Bytes>,
    meta_db: heed::Database<Bytes, Bytes>,
    db_name: String,
    db_id: u32,
    series_cache: Arc<RwLock<HashMap<String, u64>>>,
    series_cache_capacity: usize,
    label: String,
    rotation_policy: RotationPolicy,
    durability: DurabilityMode,
    max_future_skew_ms: Option<u64>,
    #[cfg(unix)]
    _open_guard: Option<Arc<OpenEnvGuard>>,
}

impl std::fmt::Debug for LmdbTimeseriesStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LmdbTimeseriesStore")
            .field("db_name", &self.db_name)
            .field("db_id", &self.db_id)
            .field("label", &self.label)
            .field("rotation_policy", &self.rotation_policy)
            .field("durability", &self.durability)
            .finish()
    }
}

impl LmdbTimeseriesStore {
    /// Returns the underlying `WithoutTls` LMDB environment handle.
    ///
    /// Warning: mutating the `s2i:`/`i2s:`/`ni2:` dictionary tables directly
    /// through this handle can stale the in-memory series-ID cache. Drop and
    /// reopen the store or call [`Self::clear_series_cache`] after any direct
    /// dictionary mutation.
    pub fn env(&self) -> &heed::Env<heed::WithoutTls> {
        &self.env
    }

    /// Evicts all entries from the in-memory `series_key -> series_id` cache.
    ///
    /// Call this after mutating dictionary metadata directly through
    /// [`Self::env`], or drop and reopen the store handle.
    pub fn clear_series_cache(&self) {
        self.series_cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    /// Canonical directory this environment was opened at.
    pub fn env_path(&self) -> &Path {
        self.env.path()
    }

    /// Active commit durability policy for this store.
    pub fn durability(&self) -> DurabilityMode {
        self.durability
    }

    /// Forces all committed LMDB pages to stable storage (`fsync`).
    pub fn force_sync(&self) -> Result<(), LmdbError> {
        self.env.force_sync().map_err(|source| LmdbError::Heed {
            context: format!("failed to force-sync {}", self.label),
            source,
        })
    }

    /// Begins closing the underlying environment, returning an event that can
    /// be awaited before renaming or unlinking the environment directory.
    pub fn prepare_for_closing(self) -> heed::EnvClosingEvent {
        self.env.prepare_for_closing()
    }

    /// Creates (if needed) and opens a timeseries LMDB store, verifying on-disk
    /// format metadata, `db_id` allocation, and reader schema epoch.
    pub fn open(
        root: &Path,
        config: StoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        validate_timeseries_db_name(&config.db_name, &label)?;
        validate_env_limits(
            config.map_size_bytes,
            config.max_dbs,
            config.max_readers,
            1,
            &label,
        )?;
        if matches!(
            config.rotation_policy,
            RotationPolicy::Circular { max_count: 0 }
        ) {
            return Err(LmdbError::Validation(format!(
                "{label} RotationPolicy::Circular max_count must be >= 1"
            )));
        }
        let _migration_lock = acquire_optional_migration_shared_lock(root)?;
        check_no_unfinished_migration_journal(root)?;

        fs::create_dir_all(root).map_err(|source| LmdbError::Io {
            context: format!("failed to create {label} dir {}", root.display()),
            source,
        })?;

        let (env, _env_id, open_guard) = open_env_guarded(
            root,
            &label,
            config.map_size_bytes,
            config.max_dbs,
            config.max_readers,
            config.durability.env_flags(),
        )?;

        env.clear_stale_readers()
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to reclaim stale {label} readers in {}",
                    env.path().display()
                ),
                source,
            })?;

        let mut wtxn = env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} write txn"),
            source,
        })?;
        let db = env
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(config.db_name.as_str()))
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to create {label} db {}",
                    sanitize_for_log(&config.db_name)
                ),
                source,
            })?;
        let meta_db = env
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB_NAME))
            .map_err(|source| LmdbError::Heed {
                context: format!("failed to create {label} meta db"),
                source,
            })?;

        let db_id = verify_or_init_schema_meta(
            &env,
            &mut wtxn,
            config.db_name.as_str(),
            db,
            meta_db,
            config.supported_schema_epoch,
        )?;
        // Invariant: `sc3:{db_id_be32}*` entries exist on disk iff the active
        // rotation policy is `RotationPolicy::Circular { .. }`. Clearing on
        // open guarantees transitioning out of and back into `Circular` can
        // never inherit a stale counter.
        if !matches!(config.rotation_policy, RotationPolicy::Circular { .. }) {
            delete_series_counts_for_db(meta_db, &mut wtxn, db_id, &label)?;
        }

        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {label} db init"),
            source,
        })?;

        #[cfg(not(unix))]
        let () = open_guard;
        Ok(Self {
            env,
            db,
            meta_db,
            db_name: config.db_name,
            db_id,
            series_cache: Arc::new(RwLock::new(HashMap::new())),
            series_cache_capacity: config.series_cache_capacity,
            label,
            rotation_policy: config.rotation_policy,
            durability: config.durability,
            max_future_skew_ms: config.max_future_skew_ms,
            #[cfg(unix)]
            _open_guard: Some(open_guard),
        })
    }

    /// Returns the newest timestamp stored for `series_key` in `O(log N)` time.
    pub fn max_timestamp(&self, series_key: &str) -> Result<Option<u64>, LmdbError> {
        validate_series_key(series_key)?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} max-ts read txn", self.label),
            source,
        })?;
        let Some(series_id) = self.resolve_existing_series_id(&rtxn, series_key)? else {
            return Ok(None);
        };
        latest_series_timestamp(&self.db, &rtxn, series_id, &self.label)
    }

    /// Streams samples for `series_key` with `timestamp_ms >= start_ms` in
    /// ascending order from a single coherent read transaction without buffering
    /// the entire series in memory.
    pub fn walk_from<F>(
        &self,
        series_key: &str,
        start_ms: u64,
        mut visit: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(u64, &[u8]) -> Result<std::ops::ControlFlow<()>, LmdbError>,
    {
        validate_series_key(series_key)?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} walk read txn", self.label),
            source,
        })?;
        let Some(series_id) = self.resolve_existing_series_id(&rtxn, series_key)? else {
            return Ok(());
        };
        self.walk_from_in_txn(&rtxn, series_id, series_key, start_ms, &mut visit)
    }

    /// Reads the series maximum timestamp and streams samples with
    /// `timestamp_ms >= start_ms` inside one coherent read transaction.
    #[cfg(feature = "postgres-sync")]
    pub(crate) fn walk_from_with_max_ts<F>(
        &self,
        series_key: &str,
        start_ms: u64,
        on_max_ts: impl FnOnce(Option<u64>) -> Result<(), LmdbError>,
        mut visit: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(u64, &[u8]) -> Result<std::ops::ControlFlow<()>, LmdbError>,
    {
        validate_series_key(series_key)?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} walk read txn", self.label),
            source,
        })?;
        let Some(series_id) = self.resolve_existing_series_id(&rtxn, series_key)? else {
            on_max_ts(None)?;
            return Ok(());
        };
        let max_ts = latest_series_timestamp(&self.db, &rtxn, series_id, &self.label)?;
        on_max_ts(max_ts)?;
        self.walk_from_in_txn(&rtxn, series_id, series_key, start_ms, &mut visit)
    }

    fn walk_from_in_txn<F>(
        &self,
        rtxn: &heed::RoTxn<'_>,
        series_id: u64,
        series_key: &str,
        start_ms: u64,
        visit: &mut F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(u64, &[u8]) -> Result<std::ops::ControlFlow<()>, LmdbError>,
    {
        let (min_key, max_key) = series_id_bounds(series_id, start_ms, u64::MAX);
        let range = (
            Bound::Included(min_key.as_slice()),
            Bound::Included(max_key.as_slice()),
        );
        let iter = self
            .db
            .range(rtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to iterate {} rows for series_key={}",
                    self.label,
                    sanitize_for_log(series_key)
                ),
                source,
            })?;
        for row in iter {
            let (key, raw) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} row", self.label),
                source,
            })?;
            let ts = decode_sample_key_for_series(key, series_id)?;
            if visit(ts, raw)?.is_break() {
                break;
            }
        }
        Ok(())
    }

    /// Atomically replaces `series_key` from streamed batches inside a single
    /// write transaction, aborting cleanly if `feed` returns `Err` or `Ok(false)`.
    #[cfg(feature = "postgres-sync")]
    pub(crate) fn restore_series_from_batches<F>(
        &self,
        series_key: &str,
        allow_empty_overwrite: bool,
        feed: F,
    ) -> Result<usize, LmdbError>
    where
        F: FnOnce(
            &mut dyn FnMut(&[(u64, Vec<u8>)]) -> Result<(), LmdbError>,
        ) -> Result<bool, LmdbError>,
    {
        self.replace_series_from_batches_inner(
            series_key,
            allow_empty_overwrite,
            true,
            |push_iter| {
                let mut push_slice = |batch: &[(u64, Vec<u8>)]| -> Result<(), LmdbError> {
                    let mut iter = batch.iter().map(|(ts, value)| (*ts, value.as_slice()));
                    push_iter(&mut iter)
                };
                feed(&mut push_slice)
            },
        )
    }

    fn replace_series_from_batches_inner<F>(
        &self,
        series_key: &str,
        allow_empty_overwrite: bool,
        sync_after_commit: bool,
        feed: F,
    ) -> Result<usize, LmdbError>
    where
        F: FnOnce(
            &mut dyn FnMut(&mut dyn Iterator<Item = (u64, &[u8])>) -> Result<(), LmdbError>,
        ) -> Result<bool, LmdbError>,
    {
        validate_series_key(series_key)?;
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} replace write txn", self.label),
            source,
        })?;

        let mut resolved_series: Option<(u64, bool)> = None;
        let mut distinct_inserted = 0_u64;
        let mut total_input_rows = 0_usize;
        let mut last_ts: Option<u64> = None;
        let mut strictly_ascending = true;
        let mut push_batch =
            |batch: &mut dyn Iterator<Item = (u64, &[u8])>| -> Result<(), LmdbError> {
                for (ts, value) in batch {
                    let series_id = match resolved_series {
                        Some((id, _)) => id,
                        None => {
                            let pair = self.resolve_series_id_for_write(
                                &mut wtxn,
                                series_key,
                                |_, _, _| Ok(()),
                            )?;
                            let _ = delete_series_range_mut(
                                &self.db,
                                &mut wtxn,
                                pair.0,
                                series_key,
                                0,
                                u64::MAX,
                                &self.label,
                            )?;
                            resolved_series = Some(pair);
                            pair.0
                        }
                    };
                    let key = encode_sample_key(series_id, ts);
                    let existed = if strictly_ascending {
                        match last_ts {
                            None => {
                                last_ts = Some(ts);
                                false
                            }
                            Some(prev) if ts > prev => {
                                last_ts = Some(ts);
                                false
                            }
                            Some(_) => {
                                strictly_ascending = false;
                                self.db
                                    .get(&wtxn, key.as_slice())
                                    .map_err(|source| LmdbError::Heed {
                                        context: format!(
                                            "failed reading {} key {}",
                                            self.label,
                                            key_for_log(key.as_slice())
                                        ),
                                        source,
                                    })?
                                    .is_some()
                            }
                        }
                    } else {
                        self.db
                            .get(&wtxn, key.as_slice())
                            .map_err(|source| LmdbError::Heed {
                                context: format!(
                                    "failed reading {} key {}",
                                    self.label,
                                    key_for_log(key.as_slice())
                                ),
                                source,
                            })?
                            .is_some()
                    };
                    self.db
                        .put(&mut wtxn, key.as_slice(), value)
                        .map_err(|source| LmdbError::Heed {
                            context: format!(
                                "failed writing {} key {}",
                                self.label,
                                key_for_log(key.as_slice())
                            ),
                            source,
                        })?;
                    if !existed {
                        distinct_inserted = distinct_inserted.saturating_add(1);
                    }
                    total_input_rows = total_input_rows.saturating_add(1);
                }
                Ok(())
            };

        let completed = feed(&mut push_batch)?;
        if !completed {
            // Dropping `wtxn` rolls back every partial batch and dictionary allocation atomically.
            drop(wtxn);
            return Err(LmdbError::Validation(format!(
                "restore cancelled for series_key={}",
                sanitize_for_log(series_key)
            )));
        }

        let (series_id, should_cache) = match resolved_series {
            None => {
                let Some(existing_id) = self.resolve_existing_series_id(&wtxn, series_key)? else {
                    // Empty stream for a non-existent local series: do not allocate a series_id.
                    return Ok(0);
                };
                let has_local_rows =
                    latest_series_timestamp(&self.db, &wtxn, existing_id, &self.label)?.is_some();
                if has_local_rows && !allow_empty_overwrite {
                    drop(wtxn);
                    return Err(LmdbError::Validation(format!(
                        "refusing to overwrite non-empty local series {} with empty remote stream",
                        sanitize_for_log(series_key)
                    )));
                }
                if has_local_rows {
                    let _ = delete_series_range_mut(
                        &self.db,
                        &mut wtxn,
                        existing_id,
                        series_key,
                        0,
                        u64::MAX,
                        &self.label,
                    )?;
                }
                (existing_id, false)
            }
            Some(pair) => pair,
        };

        let known_count = if matches!(self.rotation_policy, RotationPolicy::Circular { .. }) {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                self.db_id,
                series_id,
                distinct_inserted,
                &self.label,
            )?;
            Some(distinct_inserted)
        } else {
            None
        };

        let trim_ctx = self.trim_ctx(series_id, series_key);
        apply_rotation_policy(&trim_ctx, self.rotation_policy, known_count, &mut wtxn)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} replace for series_key={}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        if should_cache {
            self.cache_series_id(series_key, series_id);
        }
        if sync_after_commit && self.durability != DurabilityMode::Sync {
            self.force_sync()?;
        }
        Ok(total_input_rows)
    }

    /// Atomically replaces all samples for `series_key` and applies the configured
    /// [`RotationPolicy`].
    ///
    /// Does not enforce [`StoreConfig::max_future_skew_ms`] so full historical
    /// backfills and migrations remain unrestricted.
    pub fn replace_history<'a, I>(&self, series_key: &str, samples: I) -> Result<(), LmdbError>
    where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        self.replace_series_from_batches_inner(series_key, true, false, |push| {
            let mut iter = samples.into_iter();
            push(&mut iter)?;
            Ok(true)
        })
        .map(|_| ())
    }

    /// Upserts a single `(series_key, timestamp_ms)` sample, running
    /// `validate_existing` if a sample already exists at `timestamp_ms`.
    pub fn upsert_sample<F>(
        &self,
        series_key: &str,
        timestamp_ms: u64,
        value: &[u8],
        validate_existing: F,
    ) -> Result<(), LmdbError>
    where
        F: FnOnce(&[u8]) -> Result<(), LmdbError>,
    {
        validate_series_key(series_key)?;
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        let (series_id, should_cache) =
            self.resolve_series_id_for_write(&mut wtxn, series_key, |this, txn, existing_id| {
                if let Some(id) = existing_id {
                    this.check_future_skew(txn, id, timestamp_ms)?;
                }
                Ok(())
            })?;
        let key = encode_sample_key(series_id, timestamp_ms);

        let existing = self
            .db
            .get(&wtxn, key.as_slice())
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} key {}",
                    self.label,
                    key_for_log(key.as_slice())
                ),
                source,
            })?;
        let is_new = existing.is_none();
        if let Some(existing_bytes) = existing {
            validate_existing(existing_bytes)?;
        }

        let track_count = matches!(self.rotation_policy, RotationPolicy::Circular { .. });
        let base_count = if track_count && is_new {
            Some(get_or_init_series_count(
                &self.db,
                &self.meta_db,
                &wtxn,
                self.db_id,
                series_id,
                &self.label,
            )?)
        } else {
            None
        };

        self.db
            .put(&mut wtxn, key.as_slice(), value)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed writing {} key {}",
                    self.label,
                    key_for_log(key.as_slice())
                ),
                source,
            })?;

        let known_count = if let Some(prev) = base_count {
            let next = prev.saturating_add(1);
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                self.db_id,
                series_id,
                next,
                &self.label,
            )?;
            Some(next)
        } else {
            None
        };

        let trim_ctx = self.trim_ctx(series_id, series_key);
        apply_rotation_policy(&trim_ctx, self.rotation_policy, known_count, &mut wtxn)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} upsert for series_key={} ts={timestamp_ms}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        if should_cache {
            self.cache_series_id(series_key, series_id);
        }
        Ok(())
    }

    /// Upserts a batch of owned `(timestamp_ms, payload)` samples in one transaction.
    pub fn upsert_batch<F>(
        &self,
        series_key: &str,
        samples: &[(u64, Vec<u8>)],
        validate_existing: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(u64, &[u8], &[u8]) -> Result<(), LmdbError>,
    {
        let refs = samples
            .iter()
            .map(|(ts, value)| (*ts, value.as_slice()))
            .collect::<Vec<_>>();
        self.upsert_batch_refs(series_key, refs.as_slice(), validate_existing)
    }

    /// Upserts a batch of borrowed `(timestamp_ms, payload)` samples in one transaction.
    pub fn upsert_batch_refs<F>(
        &self,
        series_key: &str,
        samples: &[(u64, &[u8])],
        mut validate_existing: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(u64, &[u8], &[u8]) -> Result<(), LmdbError>,
    {
        validate_series_key(series_key)?;
        if samples.is_empty() {
            return Ok(());
        }
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        let (series_id, should_cache) =
            self.resolve_series_id_for_write(&mut wtxn, series_key, |this, txn, existing_id| {
                this.check_batch_future_skew(txn, existing_id, samples)
            })?;

        let track_count = matches!(self.rotation_policy, RotationPolicy::Circular { .. });
        let mut count = if track_count {
            Some(get_or_init_series_count(
                &self.db,
                &self.meta_db,
                &wtxn,
                self.db_id,
                series_id,
                &self.label,
            )?)
        } else {
            None
        };

        for (timestamp_ms, value) in samples {
            let key = encode_sample_key(series_id, *timestamp_ms);
            let existing =
                self.db
                    .get(&wtxn, key.as_slice())
                    .map_err(|source| LmdbError::Heed {
                        context: format!(
                            "failed reading {} key {}",
                            self.label,
                            key_for_log(key.as_slice())
                        ),
                        source,
                    })?;
            let is_new = existing.is_none();
            if let Some(existing_bytes) = existing {
                validate_existing(*timestamp_ms, existing_bytes, value)?;
            }
            self.db
                .put(&mut wtxn, key.as_slice(), value)
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed writing {} key {}",
                        self.label,
                        key_for_log(key.as_slice())
                    ),
                    source,
                })?;
            if is_new && let Some(c) = count.as_mut() {
                *c = c.saturating_add(1);
            }
        }

        if let Some(final_count) = count {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                self.db_id,
                series_id,
                final_count,
                &self.label,
            )?;
        }

        let trim_ctx = self.trim_ctx(series_id, series_key);
        apply_rotation_policy(&trim_ctx, self.rotation_policy, count, &mut wtxn)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} batch upsert for series_key={}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        if should_cache {
            self.cache_series_id(series_key, series_id);
        }
        Ok(())
    }

    /// Deletes all samples for `series_key` whose timestamp falls in `range`
    /// using direct B+ tree range seeking and `O(1)` auxiliary memory.
    pub fn delete_range<R>(&self, series_key: &str, range: R) -> Result<(), LmdbError>
    where
        R: RangeBounds<u64>,
    {
        validate_series_key(series_key)?;
        let Some((min_ts, max_ts)) = range_bounds_to_inclusive(&range) else {
            return Ok(());
        };
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;
        let Some(series_id) = self.resolve_existing_series_id(&wtxn, series_key)? else {
            return Ok(());
        };
        let count = if matches!(self.rotation_policy, RotationPolicy::Circular { .. }) {
            Some(get_or_init_series_count(
                &self.db,
                &self.meta_db,
                &wtxn,
                self.db_id,
                series_id,
                &self.label,
            )?)
        } else {
            None
        };
        let deleted = delete_series_range_mut(
            &self.db,
            &mut wtxn,
            series_id,
            series_key,
            min_ts,
            max_ts,
            &self.label,
        )?;
        if deleted > 0
            && let Some(prev) = count
        {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                self.db_id,
                series_id,
                prev.saturating_sub(deleted),
                &self.label,
            )?;
        }
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} range delete for series_key={}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        Ok(())
    }

    /// Loads all samples for `series_key` with `timestamp_ms >= start_ms` in
    /// ascending timestamp order by seeking directly to `start_ms`.
    pub fn load_from(
        &self,
        series_key: &str,
        start_ms: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>, LmdbError> {
        validate_series_key(series_key)?;
        let mut out = Vec::new();
        self.walk_from(series_key, start_ms, |ts, raw| {
            out.push((ts, raw.to_vec()));
            Ok(std::ops::ControlFlow::Continue(()))
        })?;
        Ok(out)
    }

    /// Bounded scan: returns up to `limit` samples with `timestamp_ms >= start_ms`
    /// in ascending timestamp order, allocating `O(limit)`.
    pub fn load_from_with_limit(
        &self,
        series_key: &str,
        start_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>, LmdbError> {
        validate_series_key(series_key)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(limit.min(1024));
        self.walk_from(series_key, start_ms, |ts, raw| {
            out.push((ts, raw.to_vec()));
            if out.len() >= limit {
                Ok(std::ops::ControlFlow::Break(()))
            } else {
                Ok(std::ops::ControlFlow::Continue(()))
            }
        })?;
        Ok(out)
    }

    /// Bulk delete by exact timestamps in a single write transaction (`O(M log N)`).
    /// Returns the count of entries actually removed.
    pub fn delete_timestamps_batch(
        &self,
        series_key: &str,
        timestamps: &[u64],
    ) -> Result<usize, LmdbError> {
        validate_series_key(series_key)?;
        if timestamps.is_empty() {
            return Ok(0);
        }
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;
        let Some(series_id) = self.resolve_existing_series_id(&wtxn, series_key)? else {
            return Ok(0);
        };
        let count = if matches!(self.rotation_policy, RotationPolicy::Circular { .. }) {
            Some(get_or_init_series_count(
                &self.db,
                &self.meta_db,
                &wtxn,
                self.db_id,
                series_id,
                &self.label,
            )?)
        } else {
            None
        };
        let mut deleted = 0usize;
        for &ts in timestamps {
            let key = encode_sample_key(series_id, ts);
            let removed = self
                .db
                .delete(&mut wtxn, key.as_slice())
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed deleting {} key {}",
                        self.label,
                        key_for_log(key.as_slice())
                    ),
                    source,
                })?;
            if removed {
                deleted += 1;
            }
        }
        if deleted > 0
            && let Some(prev) = count
        {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                self.db_id,
                series_id,
                prev.saturating_sub(deleted as u64),
                &self.label,
            )?;
        }
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} bulk-delete for series_key={}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        Ok(deleted)
    }

    fn trim_ctx<'a>(&'a self, series_id: u64, series_key: &'a str) -> TrimCtx<'a> {
        TrimCtx {
            db_id: self.db_id,
            series_id,
            series_key,
            db: &self.db,
            meta_db: &self.meta_db,
            label: self.label.as_str(),
        }
    }

    fn cache_series_id(&self, series_key: &str, series_id: u64) {
        if self.series_cache_capacity == 0 {
            return;
        }
        let mut cache = self.series_cache.write().unwrap_or_else(|e| e.into_inner());
        if cache.len() >= self.series_cache_capacity
            && !cache.contains_key(series_key)
            && let Some(evict_key) = cache.keys().next().cloned()
        {
            cache.remove(&evict_key);
        }
        cache.insert(series_key.to_string(), series_id);
    }

    fn resolve_existing_series_id(
        &self,
        txn: &heed::RoTxn<'_>,
        series_key: &str,
    ) -> Result<Option<u64>, LmdbError> {
        if let Some(id) = self
            .series_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(series_key)
            .copied()
        {
            return Ok(Some(id));
        }
        read_s2i(&self.meta_db, txn, self.db_id, series_key, &self.label)
    }

    /// Resolves an existing series ID or allocates a new one inside `wtxn`,
    /// acquiring `series_cache.read()` and probing `s2i:` at most once.
    ///
    /// Runs `skew_check` with `existing_id` *before* allocating a new ID so a
    /// rejected write never leaves an empty dictionary entry.
    ///
    /// Returns `(series_id, should_cache)`. Callers MUST insert into
    /// `self.series_cache` strictly after `wtxn.commit()` succeeds so an
    /// aborted transaction can never poison the in-memory cache.
    fn resolve_series_id_for_write(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        series_key: &str,
        skew_check: impl FnOnce(&Self, &heed::RwTxn<'_>, Option<u64>) -> Result<(), LmdbError>,
    ) -> Result<(u64, bool), LmdbError> {
        let cached = self
            .series_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(series_key)
            .copied();
        let (existing_id, was_cached) = match cached {
            Some(id) => (Some(id), true),
            None => (
                read_s2i(&self.meta_db, wtxn, self.db_id, series_key, &self.label)?,
                false,
            ),
        };
        skew_check(self, wtxn, existing_id)?;
        match existing_id {
            Some(id) => Ok((id, !was_cached)),
            None => {
                let id = alloc_series_id_in_wtxn(
                    &self.meta_db,
                    wtxn,
                    self.db_id,
                    series_key,
                    &self.label,
                )?;
                Ok((id, true))
            }
        }
    }

    fn check_future_skew(
        &self,
        txn: &heed::RoTxn<'_>,
        series_id: u64,
        incoming_ts: u64,
    ) -> Result<(), LmdbError> {
        let Some(max_skew) = self.max_future_skew_ms else {
            return Ok(());
        };
        if let Some(latest) = latest_series_timestamp(&self.db, txn, series_id, &self.label)?
            && incoming_ts > latest.saturating_add(max_skew)
        {
            return Err(LmdbError::Validation(format!(
                "timestamp {incoming_ts} exceeds series max {latest} by more than max_future_skew_ms={max_skew}"
            )));
        }
        Ok(())
    }

    fn check_batch_future_skew(
        &self,
        txn: &heed::RoTxn<'_>,
        existing_series_id: Option<u64>,
        samples: &[(u64, &[u8])],
    ) -> Result<(), LmdbError> {
        let Some(max_skew) = self.max_future_skew_ms else {
            return Ok(());
        };
        let latest = match existing_series_id {
            Some(series_id) => latest_series_timestamp(&self.db, txn, series_id, &self.label)?,
            None => None,
        };
        if let Some(latest) = latest {
            if let Some(max_batch_ts) = samples.iter().map(|(ts, _)| *ts).max()
                && max_batch_ts > latest.saturating_add(max_skew)
            {
                return Err(LmdbError::Validation(format!(
                    "timestamp {max_batch_ts} exceeds series max {latest} by more than max_future_skew_ms={max_skew}"
                )));
            }
        } else if samples.len() >= 2 {
            let mut sorted_ts: Vec<u64> = samples.iter().map(|(ts, _)| *ts).collect();
            sorted_ts.sort_unstable();
            for pair in sorted_ts.windows(2) {
                if pair[1] > pair[0].saturating_add(max_skew) {
                    return Err(LmdbError::Validation(format!(
                        "batch timestamp jump from {} to {} exceeds max_future_skew_ms={max_skew} on empty series",
                        pair[0], pair[1]
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Resolves an LMDB data directory from `env_var` when non-empty, falling back
/// to `default_root`.
pub fn resolve_data_dir(default_root: &Path, env_var: &str) -> PathBuf {
    std::env::var(env_var)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| default_root.to_path_buf())
}

fn prefix_range<'a>(prefix: &'a [u8], start_key: &'a [u8]) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    let effective = start_key.max(prefix);
    if effective.is_empty() {
        (Bound::Unbounded, Bound::Unbounded)
    } else {
        (Bound::Included(effective), Bound::Unbounded)
    }
}

fn range_bounds_to_inclusive<R: RangeBounds<u64>>(range: &R) -> Option<(u64, u64)> {
    let start = match range.start_bound() {
        Bound::Included(&s) => s,
        Bound::Excluded(&s) => s.checked_add(1)?,
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(&e) => e,
        Bound::Excluded(&e) => e.checked_sub(1)?,
        Bound::Unbounded => u64::MAX,
    };
    (start <= end).then_some((start, end))
}

fn validate_db_name(name: &str, label: &str) -> Result<(), LmdbError> {
    if name.is_empty() {
        return Err(LmdbError::Validation(format!(
            "{label} DB name must not be empty"
        )));
    }
    if name.as_bytes().contains(&0) {
        return Err(LmdbError::Validation(format!(
            "{label} DB name must not contain interior NUL bytes"
        )));
    }
    if name.len() > LMDB_MAX_KEY_BYTES {
        return Err(LmdbError::Validation(format!(
            "{label} DB name length {} exceeds LMDB max {LMDB_MAX_KEY_BYTES}",
            name.len()
        )));
    }
    if name.starts_with("__shared_lmdb_") {
        return Err(LmdbError::Validation(format!(
            "{label} DB name {} uses reserved prefix __shared_lmdb_",
            sanitize_for_log(name)
        )));
    }
    Ok(())
}

fn validate_timeseries_db_name(name: &str, label: &str) -> Result<(), LmdbError> {
    validate_db_name(name, label)?;
    if name.len() > MAX_TIMESERIES_DB_NAME_BYTES {
        return Err(LmdbError::Validation(format!(
            "{label} timeseries DB name length {} exceeds max {MAX_TIMESERIES_DB_NAME_BYTES} bytes",
            name.len()
        )));
    }
    Ok(())
}

fn validate_multi_db_names(names: &[String], label: &str) -> Result<(), LmdbError> {
    if names.is_empty() {
        return Err(LmdbError::Validation(
            "multi-db store needs at least one named DB".to_string(),
        ));
    }
    let mut seen = HashSet::with_capacity(names.len());
    for name in names {
        validate_db_name(name, label)?;
        if !seen.insert(name.as_str()) {
            return Err(LmdbError::Validation(format!(
                "{label} duplicate DB name {}",
                sanitize_for_log(name)
            )));
        }
    }
    Ok(())
}

fn validate_env_counts(
    max_dbs: u32,
    max_readers: u32,
    required_user_dbs: usize,
    label: &str,
) -> Result<(), LmdbError> {
    if max_readers == 0 {
        return Err(LmdbError::Validation(format!(
            "{label} max_readers must be >= 1"
        )));
    }
    if (max_dbs as usize) < required_user_dbs || max_dbs > u32::MAX - INTERNAL_RESERVED_DBS {
        return Err(LmdbError::Validation(format!(
            "{label} max_dbs ({max_dbs}) cannot accommodate {required_user_dbs} named DB(s)"
        )));
    }
    Ok(())
}

fn validate_env_limits(
    map_size_bytes: usize,
    max_dbs: u32,
    max_readers: u32,
    required_user_dbs: usize,
    label: &str,
) -> Result<(), LmdbError> {
    let page_size = host_page_size();
    if map_size_bytes == 0 || !map_size_bytes.is_multiple_of(page_size) {
        return Err(LmdbError::Validation(format!(
            "{label} map_size_bytes ({map_size_bytes}) must be non-zero and a multiple of {page_size}"
        )));
    }
    validate_env_counts(max_dbs, max_readers, required_user_dbs, label)
}

fn infer_durability_from_env<T>(env: &heed::Env<T>) -> DurabilityMode {
    match env.get_flags() {
        Ok(raw) => {
            let no_sync = heed::EnvFlags::NO_SYNC.bits();
            let map_async = heed::EnvFlags::MAP_ASYNC.bits();
            let no_meta_sync = heed::EnvFlags::NO_META_SYNC.bits();
            if (raw & (no_sync | map_async)) != 0 {
                DurabilityMode::NoSync
            } else if (raw & no_meta_sync) != 0 {
                DurabilityMode::NoMetaSync
            } else {
                DurabilityMode::Sync
            }
        }
        Err(_) => DurabilityMode::NoSync,
    }
}

fn schema_meta_key_for_db(db_name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(4 + db_name.len());
    key.extend_from_slice(b"sm2:");
    key.extend_from_slice(db_name.as_bytes());
    key
}

#[cfg(feature = "migrations")]
pub(crate) fn read_env_schema_meta_for_db<T>(
    env: &heed::Env<T>,
    rtxn: &heed::RoTxn<'_>,
    db_name: &str,
) -> Result<Option<EnvSchemaMeta>, LmdbError> {
    let Some(meta_db) = env
        .open_database::<Bytes, Bytes>(rtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed probing LMDB schema meta database".to_string(),
            source,
        })?
    else {
        return Ok(None);
    };
    let db_key = schema_meta_key_for_db(db_name);
    let Some(raw) = meta_db
        .get(rtxn, db_key.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reading LMDB schema meta header for db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?
    else {
        return Ok(None);
    };
    EnvSchemaMeta::decode(raw).map(Some)
}

#[cfg(feature = "migrations")]
pub(crate) fn write_env_schema_meta_for_db<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    db_name: &str,
    meta: EnvSchemaMeta,
) -> Result<(), LmdbError> {
    meta.validate()?;
    let required_next = meta.db_id.checked_add(1).ok_or_else(|| {
        LmdbError::Validation("LMDB db_id allocator exhausted (u32::MAX)".to_string())
    })?;
    let meta_db = env
        .create_database::<Bytes, Bytes>(wtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed creating LMDB schema meta database".to_string(),
            source,
        })?;
    let current_next = read_next_db_id(&meta_db, wtxn)?;
    if current_next.is_none_or(|n| n < required_next) {
        write_next_db_id(&meta_db, wtxn, required_next)?;
    }
    let db_key = schema_meta_key_for_db(db_name);
    let encoded = meta.encode();
    meta_db
        .put(wtxn, db_key.as_slice(), encoded.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed writing LMDB schema meta header for db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })
}

#[cfg(feature = "migrations")]
pub(crate) fn alloc_or_get_db_id_in_wtxn<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    db_name: &str,
) -> Result<u32, LmdbError> {
    let meta_db = env
        .create_database::<Bytes, Bytes>(wtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed creating LMDB schema meta database".to_string(),
            source,
        })?;
    let db_meta_key = schema_meta_key_for_db(db_name);
    if let Some(raw) = meta_db
        .get(wtxn, db_meta_key.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reading LMDB schema metadata for db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?
    {
        let meta = EnvSchemaMeta::decode(raw)?;
        if let Some(next_id) = read_next_db_id(&meta_db, wtxn)?
            && next_id <= meta.db_id
        {
            return Err(LmdbError::Validation(format!(
                "corrupt LMDB db_id allocator: next_db_id ({next_id}) <= existing db_id ({}) for db={}",
                meta.db_id,
                sanitize_for_log(db_name)
            )));
        }
        return Ok(meta.db_id);
    }
    let db_id = read_next_db_id(&meta_db, wtxn)?.unwrap_or(1);
    let next_id = db_id.checked_add(1).ok_or_else(|| {
        LmdbError::Validation("LMDB db_id allocator exhausted (u32::MAX)".to_string())
    })?;
    write_next_db_id(&meta_db, wtxn, next_id)?;
    Ok(db_id)
}

#[cfg(feature = "migrations")]
pub(crate) fn get_or_create_series_id_raw<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    db_id: u32,
    series_key: &str,
) -> Result<u64, LmdbError> {
    validate_series_key(series_key)?;
    let meta_db = env
        .create_database::<Bytes, Bytes>(wtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed creating LMDB schema meta database".to_string(),
            source,
        })?;
    get_or_create_series_id_in_wtxn(&meta_db, wtxn, db_id, series_key, "dictionary-alloc")
}

#[cfg(feature = "migrations")]
pub(crate) fn write_series_count_raw<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    db_id: u32,
    series_id: u64,
    count: u64,
) -> Result<(), LmdbError> {
    let meta_db = env
        .create_database::<Bytes, Bytes>(wtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed creating LMDB schema meta database".to_string(),
            source,
        })?;
    write_series_count(&meta_db, wtxn, db_id, series_id, count, "series-count")
}

#[cfg(feature = "migrations")]
#[allow(clippy::type_complexity)]
pub(crate) fn load_verified_series_dictionary<T>(
    env: &heed::Env<T>,
    rtxn: &heed::RoTxn<'_>,
    db_id: u32,
) -> Result<
    (
        std::collections::BTreeMap<String, u64>,
        std::collections::BTreeMap<u64, String>,
    ),
    LmdbError,
> {
    use std::collections::BTreeMap;

    if db_id == 0 {
        return Err(LmdbError::Validation(
            "invalid db_id 0 when loading series dictionary".to_string(),
        ));
    }
    let Some(meta_db) = env
        .open_database::<Bytes, Bytes>(rtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed probing LMDB schema meta database".to_string(),
            source,
        })?
    else {
        return Ok((BTreeMap::new(), BTreeMap::new()));
    };

    let mut s2i = BTreeMap::new();
    let s2i_prefix = s2i_db_prefix(db_id);
    let s2i_range = (Bound::Included(s2i_prefix.as_slice()), Bound::Unbounded);
    let s2i_iter = meta_db
        .range(rtxn, &s2i_range)
        .map_err(|source| LmdbError::Heed {
            context: "failed scanning s2i dictionary".to_string(),
            source,
        })?;
    for row in s2i_iter {
        let (key, value) = row.map_err(|source| LmdbError::Heed {
            context: "failed reading s2i dictionary row".to_string(),
            source,
        })?;
        if !key.starts_with(s2i_prefix.as_slice()) {
            break;
        }
        let series_key_bytes = &key[8..];
        let series_key = std::str::from_utf8(series_key_bytes).map_err(|err| {
            LmdbError::Validation(format!(
                "non-UTF8 series_key in s2i dictionary for db_id={db_id}: {err}"
            ))
        })?;
        validate_series_key(series_key)?;
        if value.len() != 8 {
            return Err(LmdbError::Validation(format!(
                "corrupt s2i value length {} (expected 8) for db_id={db_id}",
                value.len()
            )));
        }
        let id = u64::from_be_bytes(value.try_into().unwrap());
        if id == 0 {
            return Err(LmdbError::Validation(format!(
                "corrupt s2i entry with series_id=0 for db_id={db_id}"
            )));
        }
        if s2i.insert(series_key.to_string(), id).is_some() {
            return Err(LmdbError::Validation(format!(
                "duplicate series_key in s2i dictionary for db_id={db_id}"
            )));
        }
    }

    let mut i2s = BTreeMap::new();
    let i2s_prefix = i2s_db_prefix(db_id);
    let i2s_range = (Bound::Included(i2s_prefix.as_slice()), Bound::Unbounded);
    let i2s_iter = meta_db
        .range(rtxn, &i2s_range)
        .map_err(|source| LmdbError::Heed {
            context: "failed scanning i2s dictionary".to_string(),
            source,
        })?;
    for row in i2s_iter {
        let (key, value) = row.map_err(|source| LmdbError::Heed {
            context: "failed reading i2s dictionary row".to_string(),
            source,
        })?;
        if !key.starts_with(i2s_prefix.as_slice()) {
            break;
        }
        if key.len() != 16 {
            return Err(LmdbError::Validation(format!(
                "corrupt i2s key length {} (expected 16) for db_id={db_id}",
                key.len()
            )));
        }
        let id = u64::from_be_bytes(key[8..16].try_into().unwrap());
        if id == 0 {
            return Err(LmdbError::Validation(format!(
                "corrupt i2s entry with series_id=0 for db_id={db_id}"
            )));
        }
        let series_key = std::str::from_utf8(value).map_err(|err| {
            LmdbError::Validation(format!(
                "non-UTF8 series_key in i2s dictionary for db_id={db_id} id={id}: {err}"
            ))
        })?;
        validate_series_key(series_key)?;
        if i2s.insert(id, series_key.to_string()).is_some() {
            return Err(LmdbError::Validation(format!(
                "duplicate series_id={id} in i2s dictionary for db_id={db_id}"
            )));
        }
    }

    if s2i.len() != i2s.len() {
        return Err(LmdbError::Validation(format!(
            "series dictionary cardinality mismatch for db_id={db_id}: s2i has {}, i2s has {}",
            s2i.len(),
            i2s.len()
        )));
    }

    let next_id = read_next_series_id(&meta_db, rtxn, db_id, "dictionary-verify")?;
    for (series_key, &id) in &s2i {
        match i2s.get(&id) {
            Some(reverse) if reverse == series_key => {}
            _ => {
                return Err(LmdbError::Validation(format!(
                    "series dictionary bijection mismatch for db_id={db_id} series_id={id}"
                )));
            }
        }
        if let Some(next) = next_id
            && id >= next
        {
            return Err(LmdbError::Validation(format!(
                "series dictionary id {id} >= ni2 next_id {next} for db_id={db_id}"
            )));
        }
    }

    Ok((s2i, i2s))
}

fn read_next_db_id(
    meta_db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_>,
) -> Result<Option<u32>, LmdbError> {
    let Some(raw) = meta_db
        .get(txn, NEXT_DB_ID_KEY)
        .map_err(|source| LmdbError::Heed {
            context: "failed reading LMDB next_db_id allocator".to_string(),
            source,
        })?
    else {
        return Ok(None);
    };
    if raw.len() != 4 {
        return Err(LmdbError::Validation(format!(
            "corrupt LMDB next_db_id length {} (expected 4)",
            raw.len()
        )));
    }
    let val = u32::from_le_bytes(raw.try_into().unwrap());
    if val == 0 {
        return Err(LmdbError::Validation(
            "corrupt LMDB next_db_id value 0 (must be >= 1)".to_string(),
        ));
    }
    Ok(Some(val))
}

fn write_next_db_id(
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    next_id: u32,
) -> Result<(), LmdbError> {
    if next_id == 0 {
        return Err(LmdbError::Validation(
            "refusing to write invalid next_db_id value 0".to_string(),
        ));
    }
    let bytes = next_id.to_le_bytes();
    meta_db
        .put(wtxn, NEXT_DB_ID_KEY, bytes.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: "failed writing LMDB next_db_id allocator".to_string(),
            source,
        })
}

fn verify_or_init_schema_meta<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    db_name: &str,
    payload_db: heed::Database<Bytes, Bytes>,
    meta_db: heed::Database<Bytes, Bytes>,
    supported_schema_epoch: Option<u32>,
) -> Result<u32, LmdbError> {
    let db_meta_key = schema_meta_key_for_db(db_name);
    if let Some(raw) = meta_db
        .get(wtxn, db_meta_key.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reading LMDB schema metadata for db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?
    {
        let meta = EnvSchemaMeta::decode(raw)?;
        if let Some(supported) = supported_schema_epoch
            && supported < meta.min_reader_epoch
        {
            return Err(LmdbError::SchemaEpochTooNew {
                path: env.path().to_path_buf(),
                on_disk_epoch: meta.schema_epoch,
                min_reader_epoch: meta.min_reader_epoch,
                supported_epoch: supported,
            });
        }
        if let Some(next_id) = read_next_db_id(&meta_db, wtxn)?
            && next_id <= meta.db_id
        {
            return Err(LmdbError::Validation(format!(
                "corrupt LMDB db_id allocator: next_db_id ({next_id}) <= existing db_id ({}) for db={}",
                meta.db_id,
                sanitize_for_log(db_name)
            )));
        }
        return Ok(meta.db_id);
    }

    // No per-DB `sm2:<db_name>` metadata header: fail closed if the DB already
    // contains data instead of heuristic-probing legacy headerless keys.
    let is_empty = payload_db
        .is_empty(wtxn)
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed checking whether timeseries DB {} is empty",
                sanitize_for_log(db_name)
            ),
            source,
        })?;
    if !is_empty {
        return Err(LmdbError::Validation(format!(
            "non-empty timeseries DB {} at {} is missing its per-DB schema metadata header (sm2:); refusing to open headerless database",
            sanitize_for_log(db_name),
            env.path().display()
        )));
    }

    let db_id = read_next_db_id(&meta_db, wtxn)?.unwrap_or(1);
    let next_id = db_id.checked_add(1).ok_or_else(|| {
        LmdbError::Validation("LMDB db_id allocator exhausted (u32::MAX)".to_string())
    })?;
    write_next_db_id(&meta_db, wtxn, next_id)?;

    let meta = EnvSchemaMeta {
        format_version: SCHEMA_FORMAT_VERSION,
        db_id,
        schema_epoch: 0,
        min_reader_epoch: 0,
    };
    let encoded = meta.encode();
    meta_db
        .put(wtxn, db_meta_key.as_slice(), encoded.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed writing initial LMDB schema metadata for db={}",
                sanitize_for_log(db_name)
            ),
            source,
        })?;
    Ok(db_id)
}

pub(crate) fn validate_series_key(series_key: &str) -> Result<(), LmdbError> {
    if series_key.is_empty() {
        return Err(LmdbError::Validation(
            "series_key must not be empty".to_string(),
        ));
    }
    if series_key.as_bytes().contains(&0) {
        return Err(LmdbError::Validation(
            "series_key must not contain NUL bytes".to_string(),
        ));
    }
    if series_key.len() > MAX_SERIES_KEY_BYTES {
        return Err(LmdbError::Validation(format!(
            "series_key length {} exceeds max {MAX_SERIES_KEY_BYTES} bytes",
            series_key.len()
        )));
    }
    Ok(())
}

const fn next_series_id_key(db_id: u32) -> [u8; 8] {
    let d = db_id.to_be_bytes();
    [b'n', b'i', b'2', b':', d[0], d[1], d[2], d[3]]
}

#[cfg(feature = "migrations")]
const fn s2i_db_prefix(db_id: u32) -> [u8; 8] {
    let d = db_id.to_be_bytes();
    [b's', b'2', b'i', b':', d[0], d[1], d[2], d[3]]
}

#[cfg(feature = "migrations")]
const fn i2s_db_prefix(db_id: u32) -> [u8; 8] {
    let d = db_id.to_be_bytes();
    [b'i', b'2', b's', b':', d[0], d[1], d[2], d[3]]
}

fn encode_s2i_key(db_id: u32, series_key: &str) -> ([u8; LMDB_MAX_KEY_BYTES], usize) {
    debug_assert!(series_key.len() <= MAX_SERIES_KEY_BYTES);
    let mut buf = [0_u8; LMDB_MAX_KEY_BYTES];
    buf[0..4].copy_from_slice(b"s2i:");
    buf[4..8].copy_from_slice(&db_id.to_be_bytes());
    let end = 8 + series_key.len();
    buf[8..end].copy_from_slice(series_key.as_bytes());
    (buf, end)
}

const fn i2s_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let d = db_id.to_be_bytes();
    let s = series_id.to_be_bytes();
    [
        b'i', b'2', b's', b':', d[0], d[1], d[2], d[3], s[0], s[1], s[2], s[3], s[4], s[5], s[6],
        s[7],
    ]
}

const fn series_count_db_prefix(db_id: u32) -> [u8; 8] {
    let d = db_id.to_be_bytes();
    [b's', b'c', b'3', b':', d[0], d[1], d[2], d[3]]
}

const fn series_count_meta_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let d = db_id.to_be_bytes();
    let s = series_id.to_be_bytes();
    [
        b's', b'c', b'3', b':', d[0], d[1], d[2], d[3], s[0], s[1], s[2], s[3], s[4], s[5], s[6],
        s[7],
    ]
}

fn delete_series_counts_for_db(
    meta_db: heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    db_id: u32,
    label: &str,
) -> Result<(), LmdbError> {
    let prefix = series_count_db_prefix(db_id);
    delete_prefix_in_db(
        meta_db,
        wtxn,
        label,
        META_DB_NAME,
        &prefix,
        None,
        |_| Ok(()),
    )
    .map(|_| ())
}

fn read_next_series_id(
    meta_db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_>,
    db_id: u32,
    label: &str,
) -> Result<Option<u64>, LmdbError> {
    let key = next_series_id_key(db_id);
    let Some(raw) = meta_db
        .get(txn, key.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} series id sequence"),
            source,
        })?
    else {
        return Ok(None);
    };
    if raw.len() != 8 {
        return Err(LmdbError::Validation(format!(
            "corrupt {label} ni2 sequence length {} (expected 8) for db_id={db_id}",
            raw.len()
        )));
    }
    let next_id = u64::from_le_bytes(raw.try_into().unwrap());
    if next_id == 0 {
        return Err(LmdbError::Validation(format!(
            "corrupt {label} ni2 sequence value 0 for db_id={db_id}"
        )));
    }
    Ok(Some(next_id))
}

fn read_s2i(
    meta_db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_>,
    db_id: u32,
    series_key: &str,
    label: &str,
) -> Result<Option<u64>, LmdbError> {
    let (key_buf, key_len) = encode_s2i_key(db_id, series_key);
    let Some(raw) = meta_db
        .get(txn, &key_buf[..key_len])
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reading {label} s2i entry for series_key={}",
                sanitize_for_log(series_key)
            ),
            source,
        })?
    else {
        return Ok(None);
    };
    if raw.len() != 8 {
        return Err(LmdbError::Validation(format!(
            "corrupt {label} s2i value length {} (expected 8) for db_id={db_id}",
            raw.len()
        )));
    }
    let id = u64::from_be_bytes(raw.try_into().unwrap());
    if id == 0 {
        return Err(LmdbError::Validation(format!(
            "corrupt {label} s2i value series_id=0 for db_id={db_id}"
        )));
    }
    Ok(Some(id))
}

#[cfg(feature = "migrations")]
fn get_or_create_series_id_in_wtxn(
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    db_id: u32,
    series_key: &str,
    label: &str,
) -> Result<u64, LmdbError> {
    if let Some(id) = read_s2i(meta_db, wtxn, db_id, series_key, label)? {
        return Ok(id);
    }
    alloc_series_id_in_wtxn(meta_db, wtxn, db_id, series_key, label)
}

fn alloc_series_id_in_wtxn(
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    db_id: u32,
    series_key: &str,
    label: &str,
) -> Result<u64, LmdbError> {
    let series_id = read_next_series_id(meta_db, wtxn, db_id, label)?.unwrap_or(1);
    let next_id = series_id.checked_add(1).ok_or_else(|| {
        LmdbError::Validation(format!(
            "{label} series_id sequence exhausted (u64::MAX) for db_id={db_id}"
        ))
    })?;

    let ni_key = next_series_id_key(db_id);
    let ni_val = next_id.to_le_bytes();
    meta_db
        .put(wtxn, ni_key.as_slice(), ni_val.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed updating {label} ni2 sequence for db_id={db_id}"),
            source,
        })?;

    let (s2i_buf, s2i_len) = encode_s2i_key(db_id, series_key);
    let id_be = series_id.to_be_bytes();
    meta_db
        .put_with_flags(
            wtxn,
            heed::PutFlags::NO_OVERWRITE,
            &s2i_buf[..s2i_len],
            id_be.as_slice(),
        )
        .map_err(|source| match source {
            heed::Error::Mdb(heed::MdbError::KeyExist) => LmdbError::Validation(format!(
                "corrupt {label} s2i collision for series_key={} db_id={db_id}",
                sanitize_for_log(series_key)
            )),
            other => LmdbError::Heed {
                context: format!("failed writing {label} s2i entry for db_id={db_id}"),
                source: other,
            },
        })?;

    let rev_key = i2s_key(db_id, series_id);
    meta_db
        .put_with_flags(
            wtxn,
            heed::PutFlags::NO_OVERWRITE,
            rev_key.as_slice(),
            series_key.as_bytes(),
        )
        .map_err(|source| match source {
            heed::Error::Mdb(heed::MdbError::KeyExist) => LmdbError::Validation(format!(
                "corrupt {label} ni2 sequence collided with existing i2s entry for db_id={db_id} series_id={series_id}"
            )),
            other => LmdbError::Heed {
                context: format!("failed writing {label} i2s entry for db_id={db_id}"),
                source: other,
            },
        })?;

    Ok(series_id)
}

fn get_or_init_series_count(
    payload_db: &heed::Database<Bytes, Bytes>,
    meta_db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_>,
    db_id: u32,
    series_id: u64,
    label: &str,
) -> Result<u64, LmdbError> {
    let meta_key = series_count_meta_key(db_id, series_id);
    if let Some(raw) = meta_db
        .get(txn, meta_key.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} series counter"),
            source,
        })?
    {
        if raw.len() != 8 {
            return Err(LmdbError::Validation(format!(
                "corrupt {label} sc3 counter length {} (expected 8) for db_id={db_id} series_id={series_id}",
                raw.len()
            )));
        }
        return Ok(u64::from_le_bytes(raw.try_into().unwrap()));
    }

    let (min_key, max_key) = series_id_bounds(series_id, 0, u64::MAX);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let iter = payload_db
        .remap_data_type::<DecodeIgnore>()
        .range(txn, &range)
        .map_err(|source| LmdbError::Heed {
            context: format!("failed counting {label} series rows"),
            source,
        })?;
    let mut count = 0_u64;
    for row in iter {
        let (key, ()) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} series count row"),
            source,
        })?;
        let _ = decode_sample_key_for_series(key, series_id)?;
        count += 1;
    }
    Ok(count)
}

fn write_series_count(
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    db_id: u32,
    series_id: u64,
    count: u64,
    label: &str,
) -> Result<(), LmdbError> {
    let meta_key = series_count_meta_key(db_id, series_id);
    if count == 0 {
        meta_db
            .delete(wtxn, meta_key.as_slice())
            .map(|_| ())
            .map_err(|source| LmdbError::Heed {
                context: format!("failed deleting {label} series counter"),
                source,
            })
    } else {
        let bytes = count.to_le_bytes();
        meta_db
            .put(wtxn, meta_key.as_slice(), bytes.as_slice())
            .map_err(|source| LmdbError::Heed {
                context: format!("failed writing {label} series counter"),
                source,
            })
    }
}

fn delete_series_range_mut(
    db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    series_id: u64,
    series_key: &str,
    min_ts: u64,
    max_ts: u64,
    label: &str,
) -> Result<u64, LmdbError> {
    let (min_key, max_key) = series_id_bounds(series_id, min_ts, max_ts);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let mut iter = db
        .remap_data_type::<DecodeIgnore>()
        .range_mut(wtxn, &range)
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to open {label} delete cursor for series_key={}",
                sanitize_for_log(series_key)
            ),
            source,
        })?;
    let mut deleted = 0_u64;
    while let Some(row) = iter.next() {
        let (key, ()) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} delete row"),
            source,
        })?;
        let ts = decode_sample_key_for_series(key, series_id)?;
        if ts >= min_ts && ts <= max_ts {
            // SAFETY: `key` is no longer referenced once `decode_sample_key_for_series`
            // returns `ts`, so no borrowed slice crosses `del_current`.
            if unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                context: format!("failed deleting {label} series row"),
                source,
            })? {
                deleted += 1;
            }
        }
    }
    Ok(deleted)
}

fn latest_series_timestamp(
    db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_>,
    series_id: u64,
    label: &str,
) -> Result<Option<u64>, LmdbError> {
    let (min_key, max_key) = series_id_bounds(series_id, 0, u64::MAX);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let mut iter = db
        .remap_data_type::<DecodeIgnore>()
        .rev_range(txn, &range)
        .map_err(|source| LmdbError::Heed {
            context: format!("failed reverse-seeking {label} series_id={series_id}"),
            source,
        })?;
    let Some(row) = iter.next() else {
        return Ok(None);
    };
    let (key, ()) = row.map_err(|source| LmdbError::Heed {
        context: format!("failed reading {label} reverse row"),
        source,
    })?;
    decode_sample_key_for_series(key, series_id).map(Some)
}

pub(crate) const fn encode_sample_key(series_id: u64, timestamp_ms: u64) -> [u8; 16] {
    let s = series_id.to_be_bytes();
    let t = timestamp_ms.to_be_bytes();
    [
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7], t[0], t[1], t[2], t[3], t[4], t[5], t[6],
        t[7],
    ]
}

pub(crate) const fn series_id_bounds(
    series_id: u64,
    start_ms: u64,
    end_ms: u64,
) -> ([u8; 16], [u8; 16]) {
    (
        encode_sample_key(series_id, start_ms),
        encode_sample_key(series_id, end_ms),
    )
}

pub(crate) fn decode_sample_key(key: &[u8]) -> Result<(u64, u64), LmdbError> {
    if key.len() != 16 {
        return Err(LmdbError::InvalidKey(format!(
            "invalid timeseries sample key length {} (expected 16)",
            key.len()
        )));
    }
    let series_id = u64::from_be_bytes(key[0..8].try_into().unwrap());
    if series_id == 0 {
        return Err(LmdbError::InvalidKey(
            "invalid timeseries sample key with series_id=0".to_string(),
        ));
    }
    let timestamp_ms = u64::from_be_bytes(key[8..16].try_into().unwrap());
    Ok((series_id, timestamp_ms))
}

pub(crate) fn decode_sample_key_for_series(
    key: &[u8],
    expected_series_id: u64,
) -> Result<u64, LmdbError> {
    let (series_id, timestamp_ms) = decode_sample_key(key)?;
    if series_id != expected_series_id {
        return Err(LmdbError::InvalidKey(format!(
            "unexpected series_id {series_id} in sample key (expected {expected_series_id})"
        )));
    }
    Ok(timestamp_ms)
}

struct TrimCtx<'a> {
    db_id: u32,
    series_id: u64,
    series_key: &'a str,
    db: &'a heed::Database<Bytes, Bytes>,
    meta_db: &'a heed::Database<Bytes, Bytes>,
    label: &'a str,
}

fn apply_rotation_policy(
    ctx: &TrimCtx<'_>,
    policy: RotationPolicy,
    known_count: Option<u64>,
    wtxn: &mut heed::RwTxn<'_>,
) -> Result<(), LmdbError> {
    match policy {
        RotationPolicy::Forever => Ok(()),
        RotationPolicy::Circular { max_count } => {
            trim_to_max_count(ctx, max_count, known_count, wtxn)
        }
        RotationPolicy::MaxAgeMs { max_age_ms } => trim_to_max_age(ctx, max_age_ms, wtxn),
    }
}

fn trim_to_max_count(
    ctx: &TrimCtx<'_>,
    max_count: usize,
    known_count: Option<u64>,
    wtxn: &mut heed::RwTxn<'_>,
) -> Result<(), LmdbError> {
    let current_count = match known_count {
        Some(count) => count,
        None => get_or_init_series_count(
            ctx.db,
            ctx.meta_db,
            wtxn,
            ctx.db_id,
            ctx.series_id,
            ctx.label,
        )?,
    };
    let max_count_u64 = max_count as u64;
    if current_count <= max_count_u64 {
        return Ok(());
    }

    let excess = current_count - max_count_u64;
    let (min_key, max_key) = series_id_bounds(ctx.series_id, 0, u64::MAX);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let mut trimmed = 0_u64;
    let mut hit_eof = false;
    {
        let mut iter = ctx
            .db
            .remap_data_type::<DecodeIgnore>()
            .range_mut(wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to scan {} rows for trim series_key={}",
                    ctx.label,
                    sanitize_for_log(ctx.series_key)
                ),
                source,
            })?;
        while trimmed < excess {
            let Some(row) = iter.next() else {
                hit_eof = true;
                break;
            };
            let (key, ()) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} trim row", ctx.label),
                source,
            })?;
            let _ = decode_sample_key_for_series(key, ctx.series_id)?;
            // SAFETY: `key` is not referenced across or after `del_current`.
            if unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                context: format!("failed deleting trimmed {} row", ctx.label),
                source,
            })? {
                trimmed += 1;
            }
        }
    }

    // Self-heal artificially inflated `sc3:` counters: hitting EOF before
    // `excess` rows were deleted means the series is now empty, so clear `sc3:`.
    let next_count = if hit_eof {
        0
    } else {
        current_count.saturating_sub(trimmed)
    };
    write_series_count(
        ctx.meta_db,
        wtxn,
        ctx.db_id,
        ctx.series_id,
        next_count,
        ctx.label,
    )
}

fn trim_to_max_age(
    ctx: &TrimCtx<'_>,
    max_age_ms: u64,
    wtxn: &mut heed::RwTxn<'_>,
) -> Result<(), LmdbError> {
    let Some(latest) = latest_series_timestamp(ctx.db, wtxn, ctx.series_id, ctx.label)? else {
        return Ok(());
    };
    let cutoff = latest.saturating_sub(max_age_ms);
    if cutoff == 0 {
        return Ok(());
    }

    let (min_key, max_key) = series_id_bounds(ctx.series_id, 0, cutoff - 1);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let mut iter = ctx
        .db
        .remap_data_type::<DecodeIgnore>()
        .range_mut(wtxn, &range)
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to scan {} rows for age trim series_key={}",
                ctx.label,
                sanitize_for_log(ctx.series_key)
            ),
            source,
        })?;
    while let Some(row) = iter.next() {
        let (key, ()) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {} age trim row", ctx.label),
            source,
        })?;
        let ts = decode_sample_key_for_series(key, ctx.series_id)?;
        if ts >= cutoff {
            break;
        }
        // SAFETY: `key` is no longer referenced once `ts` is decoded.
        let _ = unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
            context: format!("failed deleting age-trimmed {} row", ctx.label),
            source,
        })?;
    }
    Ok(())
}

fn parent_dir_or_dot(path: &Path) -> Result<&Path, LmdbError> {
    let Some(parent) = path.parent() else {
        return Err(LmdbError::Validation(format!(
            "path {} has no parent directory",
            path.display()
        )));
    };
    if parent.as_os_str().is_empty() {
        Ok(Path::new("."))
    } else {
        Ok(parent)
    }
}

fn reject_symlink_or_dir_target(target: &Path) -> Result<(), LmdbError> {
    match fs::symlink_metadata(target) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(LmdbError::Validation(format!(
                    "refusing to write snapshot through symlink {}",
                    target.display()
                )));
            }
            if meta.is_dir() {
                return Err(LmdbError::Validation(format!(
                    "snapshot file target {} is a directory",
                    target.display()
                )));
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(LmdbError::Io {
            context: format!("failed to inspect snapshot target {}", target.display()),
            source,
        }),
    }
}

pub(crate) fn create_unique_temp_file(target: &Path) -> Result<(PathBuf, File), LmdbError> {
    let parent = parent_dir_or_dot(target)?;
    let base_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("lmdb");
    let prefix = if base_name.len() > 180 {
        let mut end = 160;
        while end > 0 && !base_name.is_char_boundary(end) {
            end -= 1;
        }
        let hash = blake3::hash(base_name.as_bytes());
        let short_hex = hex_lower(&hash.as_bytes()[..8]);
        format!("{}-{short_hex}", &base_name[..end])
    } else {
        base_name.to_string()
    };
    let pid = std::process::id();
    for _ in 0..16 {
        let nonce = TEMP_NONCE.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{prefix}.tmp.{pid}.{nonce}"));
        let mut opts = OpenOptions::new();
        opts.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        match opts.open(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(LmdbError::Io {
                    context: format!("failed to create temp file {}", candidate.display()),
                    source,
                });
            }
        }
    }
    Err(LmdbError::Validation(format!(
        "exhausted temp file attempts in {}",
        parent.display()
    )))
}

pub(crate) fn fsync_dir_io(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn sanitize_for_log(input: &str) -> String {
    if input.chars().any(|c| c.is_control()) {
        format!("0x{}", hex_lower(input.as_bytes()))
    } else {
        input.to_string()
    }
}

fn key_for_log(key: &[u8]) -> String {
    if let Ok(as_utf8) = std::str::from_utf8(key)
        && !as_utf8.chars().any(|c| c.is_control())
    {
        return as_utf8.to_string();
    }
    if key.len() > MAX_LOG_KEY_HEX_BYTES {
        format!(
            "0x{}...({} bytes)",
            hex_lower(&key[..MAX_LOG_KEY_HEX_BYTES]),
            key.len()
        )
    } else {
        format!("0x{}", hex_lower(key))
    }
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_key_roundtrips_and_fails_closed_on_malformed_or_wrong_series() {
        let key = encode_sample_key(42, 1_234_567_890_u64);
        assert_eq!(key.len(), 16);
        assert_eq!(
            decode_sample_key(&key).expect("decode"),
            (42, 1_234_567_890)
        );
        assert_eq!(
            decode_sample_key_for_series(&key, 42).expect("decode matching"),
            1_234_567_890
        );

        // Wrong series_id inside range cursor MUST fail closed with InvalidKey.
        assert!(matches!(
            decode_sample_key_for_series(&key, 43),
            Err(LmdbError::InvalidKey(_))
        ));

        // Extreme bounds preserve big-endian ordering.
        let k_min = encode_sample_key(1, 0);
        let k_mid = encode_sample_key(1, 1);
        let k_max = encode_sample_key(1, u64::MAX);
        let k_next = encode_sample_key(2, 0);
        assert!(k_min < k_mid && k_mid < k_max && k_max < k_next);

        let (b_lo, b_hi) = series_id_bounds(7, 10, 20);
        assert_eq!(decode_sample_key(&b_lo).unwrap(), (7, 10));
        assert_eq!(decode_sample_key(&b_hi).unwrap(), (7, 20));

        // Truncated, overlong, and series_id == 0 keys MUST fail closed.
        for bad in [&b""[..], &[0_u8; 15][..], &[0_u8; 17][..]] {
            assert!(matches!(
                decode_sample_key(bad),
                Err(LmdbError::InvalidKey(_))
            ));
        }
        let zero_series = encode_sample_key(0, 99);
        assert!(matches!(
            decode_sample_key(&zero_series),
            Err(LmdbError::InvalidKey(_))
        ));
    }

    #[test]
    fn schema_meta_v2_header_roundtrips_and_rejects_invalid_fields() {
        let meta = EnvSchemaMeta {
            format_version: 2,
            db_id: 3,
            schema_epoch: 7,
            min_reader_epoch: 5,
        };
        let encoded = meta.encode();
        assert_eq!(encoded.len(), 20);
        assert_eq!(EnvSchemaMeta::decode(&encoded).expect("decode"), meta);

        // Truncated v1 16-byte header must be rejected.
        assert!(matches!(
            EnvSchemaMeta::decode(&encoded[..16]),
            Err(LmdbError::Validation(_))
        ));

        // Bad magic must be rejected.
        let mut bad_magic = encoded;
        bad_magic[0] = b'X';
        assert!(matches!(
            EnvSchemaMeta::decode(&bad_magic),
            Err(LmdbError::Validation(_))
        ));

        // format_version != 2 (including 1 and 99) must be rejected.
        for ver in [0_u16, 1, 3, 99] {
            let mut bad_ver = encoded;
            bad_ver[4..6].copy_from_slice(&ver.to_le_bytes());
            assert!(matches!(
                EnvSchemaMeta::decode(&bad_ver),
                Err(LmdbError::Validation(_))
            ));
        }

        // Non-zero reserved bytes [6..8] must be rejected.
        for idx in [6_usize, 7] {
            let mut bad_reserved = encoded;
            bad_reserved[idx] = 1;
            assert!(matches!(
                EnvSchemaMeta::decode(&bad_reserved),
                Err(LmdbError::Validation(_))
            ));
        }

        // db_id == 0 must be rejected.
        let mut zero_db_id = encoded;
        zero_db_id[8..12].copy_from_slice(&0_u32.to_le_bytes());
        assert!(matches!(
            EnvSchemaMeta::decode(&zero_db_id),
            Err(LmdbError::Validation(_))
        ));

        // min_reader_epoch > schema_epoch must be rejected.
        let mut bad_epochs = encoded;
        bad_epochs[12..16].copy_from_slice(&3_u32.to_le_bytes());
        bad_epochs[16..20].copy_from_slice(&5_u32.to_le_bytes());
        assert!(matches!(
            EnvSchemaMeta::decode(&bad_epochs),
            Err(LmdbError::Validation(_))
        ));
    }

    #[test]
    fn snapshot_envelope_header_validates_structure() {
        let valid = SnapshotEnvelopeHeader {
            format_version: 1,
            endianness: SnapshotEnvelopeHeader::host_endianness(),
            pointer_width: SnapshotEnvelopeHeader::host_pointer_width(),
            page_size: 4096,
            map_size: 16384,
            payload_len: 8192,
            blake3_hash: [0_u8; 32],
        };
        let encoded = valid.encode();
        assert_eq!(SnapshotEnvelopeHeader::decode(&encoded).unwrap(), valid);

        // Bad endianness.
        let mut raw = encoded;
        raw[10] = 3;
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // Bad pointer width.
        let mut raw = encoded;
        raw[11] = 2;
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // Non-power-of-two page_size.
        let mut raw = encoded;
        raw[12..16].copy_from_slice(&3000_u32.to_le_bytes());
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // Page size below 512.
        let mut raw = encoded;
        raw[12..16].copy_from_slice(&256_u32.to_le_bytes());
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // payload_len < 2 * page_size.
        let mut raw = encoded;
        raw[24..32].copy_from_slice(&4096_u64.to_le_bytes());
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // payload_len not multiple of page_size.
        let mut raw = encoded;
        raw[24..32].copy_from_slice(&8193_u64.to_le_bytes());
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // map_size < payload_len.
        let mut raw = encoded;
        raw[16..24].copy_from_slice(&4096_u64.to_le_bytes());
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());

        // map_size not multiple of page_size.
        let mut raw = encoded;
        raw[16..24].copy_from_slice(&16385_u64.to_le_bytes());
        assert!(SnapshotEnvelopeHeader::decode(&raw).is_err());
    }

    #[test]
    fn sc3_series_count_keys_are_fixed_16_bytes_and_db_scoped() {
        let a = series_count_meta_key(1, 1);
        let b = series_count_meta_key(2, 1);
        let c = series_count_meta_key(1, 2);
        assert_eq!(a.len(), 16);
        assert_eq!(&a[0..4], b"sc3:");
        assert_eq!(&b[0..4], b"sc3:");
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_ne!(b, c);
        assert!(a < c);
        assert!(c < b);
    }

    #[test]
    fn s2i_key_handles_max_series_key_bytes_without_heap_alloc() {
        let max_key = "k".repeat(MAX_SERIES_KEY_BYTES);
        assert!(validate_series_key(&max_key).is_ok());
        let (buf, len) = encode_s2i_key(42, &max_key);
        assert_eq!(len, LMDB_MAX_KEY_BYTES);
        assert_eq!(&buf[0..4], b"s2i:");
        assert_eq!(&buf[4..8], &42_u32.to_be_bytes());
        assert_eq!(&buf[8..len], max_key.as_bytes());
    }

    #[test]
    fn raw_dictionary_corruption_matrix_fails_closed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Circular { max_count: 10 }),
            "corrupt-dict-unit",
        )
        .expect("open");

        store
            .upsert_sample("S1", 10, b"v1", |_| Ok(()))
            .expect("seed S1");
        let env = store.env();

        // 1. Corrupt s2i: truncated 7-byte value and series_id == 0.
        {
            let mut wtxn = env.write_txn().unwrap();
            let (k1, l1) = encode_s2i_key(store.db_id, "TRUNC_S2I");
            store.meta_db.put(&mut wtxn, &k1[..l1], &[1; 7]).unwrap();
            let (k2, l2) = encode_s2i_key(store.db_id, "ZERO_S2I");
            store
                .meta_db
                .put(&mut wtxn, &k2[..l2], &0_u64.to_be_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }
        assert!(matches!(
            store.load_from("TRUNC_S2I", 0),
            Err(LmdbError::Validation(_))
        ));
        assert!(matches!(
            store.upsert_sample("ZERO_S2I", 1, b"x", |_| Ok(())),
            Err(LmdbError::Validation(_))
        ));

        // Clean up bad s2i keys before testing ni2.
        {
            let mut wtxn = env.write_txn().unwrap();
            let (k1, l1) = encode_s2i_key(store.db_id, "TRUNC_S2I");
            let (k2, l2) = encode_s2i_key(store.db_id, "ZERO_S2I");
            store.meta_db.delete(&mut wtxn, &k1[..l1]).unwrap();
            store.meta_db.delete(&mut wtxn, &k2[..l2]).unwrap();
            wtxn.commit().unwrap();
        }

        // 2. Corrupt ni2: truncated 4-byte, 0, u64::MAX, and rewound to collide with i2s(1).
        let ni_key = next_series_id_key(store.db_id);
        for bad_ni in [
            &[1_u8; 4][..],
            &0_u64.to_le_bytes()[..],
            &u64::MAX.to_le_bytes()[..],
            &1_u64.to_le_bytes()[..], // collides with existing i2s for S1 (id=1)
        ] {
            let mut wtxn = env.write_txn().unwrap();
            store.meta_db.put(&mut wtxn, &ni_key, bad_ni).unwrap();
            wtxn.commit().unwrap();
            assert!(
                matches!(
                    store.upsert_sample("NEW_KEY", 1, b"x", |_| Ok(())),
                    Err(LmdbError::Validation(_))
                ),
                "bad ni2 {bad_ni:?} must fail closed"
            );
        }

        // Restore valid ni2 = 2.
        {
            let mut wtxn = env.write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &ni_key, &2_u64.to_le_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }

        // 3. Corrupt sc3: truncated 3-byte counter.
        {
            let mut wtxn = env.write_txn().unwrap();
            let sc_key = series_count_meta_key(store.db_id, 1);
            store.meta_db.put(&mut wtxn, &sc_key, &[1, 2, 3]).unwrap();
            wtxn.commit().unwrap();
        }
        assert!(matches!(
            store.upsert_sample("S1", 20, b"v2", |_| Ok(())),
            Err(LmdbError::Validation(_))
        ));
    }

    #[cfg(feature = "migrations")]
    #[test]
    fn load_verified_series_dictionary_rejects_every_inconsistency() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Forever),
            "dict-bijection-unit",
        )
        .expect("open");
        store.upsert_sample("A", 1, b"a", |_| Ok(())).unwrap();
        store.upsert_sample("B", 1, b"b", |_| Ok(())).unwrap();
        let db_id = store.db_id;
        let env = store.env();

        // Baseline valid dictionary.
        {
            let rtxn = env.read_txn().unwrap();
            let (s2i, i2s) = load_verified_series_dictionary(env, &rtxn, db_id).unwrap();
            assert_eq!(s2i.len(), 2);
            assert_eq!(i2s.len(), 2);
            assert_eq!(s2i.get("A"), Some(&1));
            assert_eq!(i2s.get(&2).map(String::as_str), Some("B"));
        }

        // Case 1: s2i missing matching i2s.
        {
            let mut wtxn = env.write_txn().unwrap();
            let (k, l) = encode_s2i_key(db_id, "ORPHAN_FWD");
            store
                .meta_db
                .put(&mut wtxn, &k[..l], &9_u64.to_be_bytes())
                .unwrap();
            wtxn.commit().unwrap();
            let rtxn = env.read_txn().unwrap();
            assert!(matches!(
                load_verified_series_dictionary(env, &rtxn, db_id),
                Err(LmdbError::Validation(_))
            ));
            drop(rtxn);
            let mut wtxn = env.write_txn().unwrap();
            store.meta_db.delete(&mut wtxn, &k[..l]).unwrap();
            wtxn.commit().unwrap();
        }

        // Case 2: i2s missing matching s2i.
        {
            let mut wtxn = env.write_txn().unwrap();
            let k = i2s_key(db_id, 9);
            store.meta_db.put(&mut wtxn, &k, b"ORPHAN_REV").unwrap();
            wtxn.commit().unwrap();
            let rtxn = env.read_txn().unwrap();
            assert!(matches!(
                load_verified_series_dictionary(env, &rtxn, db_id),
                Err(LmdbError::Validation(_))
            ));
            drop(rtxn);
            let mut wtxn = env.write_txn().unwrap();
            store.meta_db.delete(&mut wtxn, &k).unwrap();
            wtxn.commit().unwrap();
        }

        // Case 3: s2i pointing to different ID than i2s (swap).
        {
            let mut wtxn = env.write_txn().unwrap();
            let (ka, la) = encode_s2i_key(db_id, "A");
            let (kb, lb) = encode_s2i_key(db_id, "B");
            store
                .meta_db
                .put(&mut wtxn, &ka[..la], &2_u64.to_be_bytes())
                .unwrap();
            store
                .meta_db
                .put(&mut wtxn, &kb[..lb], &1_u64.to_be_bytes())
                .unwrap();
            wtxn.commit().unwrap();
            let rtxn = env.read_txn().unwrap();
            assert!(matches!(
                load_verified_series_dictionary(env, &rtxn, db_id),
                Err(LmdbError::Validation(_))
            ));
            drop(rtxn);
            let mut wtxn = env.write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &ka[..la], &1_u64.to_be_bytes())
                .unwrap();
            store
                .meta_db
                .put(&mut wtxn, &kb[..lb], &2_u64.to_be_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }

        // Case 4: non-UTF8 i2s value.
        {
            let mut wtxn = env.write_txn().unwrap();
            let k = i2s_key(db_id, 2);
            store.meta_db.put(&mut wtxn, &k, &[0xff, 0xfe]).unwrap();
            wtxn.commit().unwrap();
            let rtxn = env.read_txn().unwrap();
            assert!(matches!(
                load_verified_series_dictionary(env, &rtxn, db_id),
                Err(LmdbError::Validation(_))
            ));
            drop(rtxn);
            let mut wtxn = env.write_txn().unwrap();
            store.meta_db.put(&mut wtxn, &k, b"B").unwrap();
            wtxn.commit().unwrap();
        }

        // Case 5: id >= ni2 next_id.
        {
            let mut wtxn = env.write_txn().unwrap();
            let ni = next_series_id_key(db_id);
            store
                .meta_db
                .put(&mut wtxn, &ni, &2_u64.to_le_bytes())
                .unwrap();
            wtxn.commit().unwrap();
            let rtxn = env.read_txn().unwrap();
            assert!(matches!(
                load_verified_series_dictionary(env, &rtxn, db_id),
                Err(LmdbError::Validation(_))
            ));
        }
    }

    #[test]
    fn prefix_range_uses_unbounded_for_empty_start() {
        assert_eq!(prefix_range(b"", b""), (Bound::Unbounded, Bound::Unbounded));
        assert_eq!(
            prefix_range(b"", b"cursor"),
            (Bound::Included(&b"cursor"[..]), Bound::Unbounded)
        );
        assert_eq!(
            prefix_range(b"p/", b""),
            (Bound::Included(&b"p/"[..]), Bound::Unbounded)
        );
    }

    #[test]
    fn range_bounds_handles_extreme_exclusions() {
        assert_eq!(
            range_bounds_to_inclusive(&(Bound::Excluded(u64::MAX), Bound::Unbounded)),
            None
        );
        assert_eq!(
            range_bounds_to_inclusive(&(Bound::Unbounded, Bound::Excluded(0))),
            None
        );
        assert_eq!(range_bounds_to_inclusive(&(5_u64..5_u64)), None);
        assert_eq!(range_bounds_to_inclusive(&(3_u64..6_u64)), Some((3, 5)));
    }

    #[test]
    fn key_for_log_hex_encodes_control_characters() {
        assert_eq!(key_for_log(b"clean/key"), "clean/key");
        assert_eq!(
            key_for_log(b"injected\nline"),
            "0x696e6a65637465640a6c696e65"
        );
        let long_bin = vec![0xab_u8; 100];
        let logged = key_for_log(&long_bin);
        assert!(logged.starts_with("0x"));
        assert!(logged.ends_with("...(100 bytes)"));
        assert_eq!(
            logged.len(),
            2 + MAX_LOG_KEY_HEX_BYTES * 2 + "...(100 bytes)".len()
        );
    }

    #[test]
    fn write_txn_for_env_id_matches_same_env_and_rejects_other_env() {
        let dir_a = tempfile::tempdir().expect("tempdir a");
        let dir_b = tempfile::tempdir().expect("tempdir b");
        let store_a = LmdbMultiDbStore::open(
            dir_a.path(),
            MultiDbStoreConfig::new(["db1"]),
            "env-id-test-a",
        )
        .expect("open a");
        let store_b = LmdbMultiDbStore::open(
            dir_b.path(),
            MultiDbStoreConfig::new(["db1"]),
            "env-id-test-b",
        )
        .expect("open b");
        let id_a = store_a.env_identity();
        let path_a = store_a.env_path().to_path_buf();
        let id_b = store_b.env_identity();
        let path_b = store_b.env_path().to_path_buf();

        store_a
            .write_transaction(|txn| {
                assert!(txn.write_txn_for_env_id(id_a, &path_a).is_some());
                assert!(txn.write_txn_for_env_id(id_b, &path_b).is_none());
                assert!(txn.write_txn_for_env_id(id_b, &path_a).is_none());
                assert!(txn.write_txn_for_env_id(id_a, &path_b).is_none());
                Ok(())
            })
            .expect("verify write_txn_for_env_id");
    }

    #[cfg(feature = "postgres-sync")]
    #[test]
    fn postgres_sync_helpers_walk_and_restore_atomically() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Circular { max_count: 10 }),
            "pg-helper-test",
        )
        .expect("open store");
        store
            .upsert_batch(
                "BTC",
                &[(1, b"a".to_vec()), (2, b"b".to_vec())],
                |_, _, _| Ok(()),
            )
            .expect("seed");

        // walk_from_with_max_ts observes both max_ts and rows in a single RoTxn.
        let mut observed_max = None;
        let mut observed_rows = Vec::new();
        store
            .walk_from_with_max_ts(
                "BTC",
                1,
                |max_ts| {
                    observed_max = max_ts;
                    Ok(())
                },
                |ts, raw| {
                    observed_rows.push((ts, raw.to_vec()));
                    Ok(std::ops::ControlFlow::Continue(()))
                },
            )
            .expect("walk_from_with_max_ts");
        assert_eq!(observed_max, Some(2));
        assert_eq!(observed_rows, vec![(1, b"a".to_vec()), (2, b"b".to_vec())]);

        // Cancelled restore rolls back without touching existing rows.
        let cancel_err = store
            .restore_series_from_batches("BTC", true, |push| {
                push(&[(10, b"x".to_vec())])?;
                Ok(false)
            })
            .expect_err("cancelled restore must fail");
        assert!(matches!(cancel_err, LmdbError::Validation(_)));
        assert_eq!(
            store.load_from("BTC", 0).unwrap(),
            vec![(1, b"a".to_vec()), (2, b"b".to_vec())]
        );

        // Empty stream with allow_empty_overwrite = false fails without wiping local rows.
        let empty_err = store
            .restore_series_from_batches("BTC", false, |_| Ok(true))
            .expect_err("empty overwrite rejected");
        assert!(matches!(empty_err, LmdbError::Validation(_)));
        assert_eq!(store.load_from("BTC", 0).unwrap().len(), 2);

        // Successful multi-batch restore replaces existing rows atomically.
        let restored = store
            .restore_series_from_batches("BTC", false, |push| {
                push(&[(5, b"five".to_vec())])?;
                push(&[(6, b"six".to_vec())])?;
                Ok(true)
            })
            .expect("restore succeeded");
        assert_eq!(restored, 2);
        assert_eq!(
            store.load_from("BTC", 0).unwrap(),
            vec![(5, b"five".to_vec()), (6, b"six".to_vec())]
        );

        // Empty stream with allow_empty_overwrite = true clears local rows.
        let cleared = store
            .restore_series_from_batches("BTC", true, |_| Ok(true))
            .expect("empty overwrite allowed");
        assert_eq!(cleared, 0);
        assert!(store.load_from("BTC", 0).unwrap().is_empty());
    }
}

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme_doctests {}
