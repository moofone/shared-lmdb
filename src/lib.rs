//! LMDB-backed multi-database and timeseries storage primitives.
//!
//! This crate exposes two primary storage engines built on [`heed`]:
//! - [`LmdbMultiDbStore`] for atomic transactions, borrowed prefix walks,
//!   bounded prefix scans, and snapshot installation across named byte-keyed
//!   databases.
//! - [`LmdbTimeseriesStore`] for `(series_key, timestamp_ms)` binary payload
//!   series with configurable [`KeyEncoding`], [`DurabilityMode`], and
//!   automatic [`RotationPolicy`] retention.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use heed::types::{Bytes, DecodeIgnore};
use thiserror::Error;

/// Re-export so downstream crates depend on `shared-lmdb` only, not `heed`.
pub use heed;

#[cfg(feature = "migrations")]
pub mod migrations;
#[cfg(feature = "postgres-sync")]
pub mod postgres_sync;
pub mod replication;

/// Default virtual memory map size for an LMDB environment (2 GiB).
pub const DEFAULT_LMDB_MAP_SIZE_BYTES: usize = 2 * 1024 * 1024 * 1024;
/// Default user-visible named database limit per environment.
pub const DEFAULT_LMDB_MAX_DBS: u32 = 8;
/// Default concurrent reader slot limit per environment.
pub const DEFAULT_LMDB_MAX_READERS: u32 = 256;
/// Reserved internal database storing schema metadata and series counters.
pub const META_DB_NAME: &str = "__shared_lmdb_meta";
/// Number of internal metadata/audit databases transparently added to `max_dbs`.
pub const INTERNAL_RESERVED_DBS: u32 = 2;
/// Magic bytes identifying a self-describing LMDB snapshot envelope.
pub const SNAPSHOT_ENVELOPE_MAGIC: [u8; 8] = *b"SLMBSNP1";

const SNAPSHOT_ENVELOPE_HEADER_LEN: usize = 64;
const META_KEY_SCHEMA: &[u8] = b"schema_meta_v1";
const META_MAGIC: [u8; 4] = *b"SLMD";
const LMDB_MAX_KEY_BYTES: usize = 511;

static TEMP_NONCE: AtomicU64 = AtomicU64::new(1);

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
const MIN_PAGE_ALIGNMENT: usize = 16 * 1024;
#[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
const MIN_PAGE_ALIGNMENT: usize = 4 * 1024;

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
    /// On-disk key encoding does not match the requested [`StoreConfig::key_encoding`].
    #[error(
        "key encoding mismatch for {}: on-disk is {on_disk:?}, requested {requested:?}",
        path.display()
    )]
    KeyEncodingMismatch {
        path: PathBuf,
        on_disk: KeyEncoding,
        requested: KeyEncoding,
    },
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

/// On-disk key encoding for [`LmdbTimeseriesStore`].
///
/// Persisted inside [`META_DB_NAME`] when a database is created or first opened
/// so Cargo feature unification or misconfigured restarts fail loudly instead
/// of silently reading empty results.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum KeyEncoding {
    /// Human-readable `{series_key}:{timestamp_ms:020}` ASCII keys.
    #[default]
    AsciiPadded20 = 1,
    /// Compact `{series_key}|{timestamp_ms.to_be_bytes()}` binary keys.
    BinaryBe64 = 2,
}

impl KeyEncoding {
    /// Returns the separator byte placed between `series_key` and the encoded timestamp.
    pub const fn separator_byte(self) -> u8 {
        match self {
            Self::AsciiPadded20 => b':',
            Self::BinaryBe64 => b'|',
        }
    }

    pub(crate) const fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Self::AsciiPadded20),
            2 => Some(Self::BinaryBe64),
            _ => None,
        }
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

/// Persisted 16-byte environment schema header stored in [`META_DB_NAME`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnvSchemaMeta {
    pub format_version: u16,
    pub key_encoding: Option<KeyEncoding>,
    pub schema_epoch: u32,
    pub min_reader_epoch: u32,
}

impl EnvSchemaMeta {
    pub(crate) fn encode(self) -> [u8; 16] {
        let mut out = [0_u8; 16];
        out[0..4].copy_from_slice(&META_MAGIC);
        out[4..6].copy_from_slice(&self.format_version.to_le_bytes());
        out[6] = self.key_encoding.map_or(0, |enc| enc as u8);
        out[7] = 0;
        out[8..12].copy_from_slice(&self.schema_epoch.to_le_bytes());
        out[12..16].copy_from_slice(&self.min_reader_epoch.to_le_bytes());
        out
    }

    pub(crate) fn decode(raw: &[u8]) -> Result<Self, LmdbError> {
        if raw.len() != 16 || raw[0..4] != META_MAGIC {
            return Err(LmdbError::Validation(
                "corrupt or unrecognized LMDB schema metadata header".to_string(),
            ));
        }
        let format_version = u16::from_le_bytes([raw[4], raw[5]]);
        if format_version != 1 {
            return Err(LmdbError::Validation(format!(
                "unsupported LMDB schema metadata format version {format_version}"
            )));
        }
        let key_encoding = match raw[6] {
            0 => None,
            tag => Some(KeyEncoding::from_tag(tag).ok_or_else(|| {
                LmdbError::Validation(format!("unknown LMDB key encoding tag {tag}"))
            })?),
        };
        let schema_epoch = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
        let min_reader_epoch = u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]);
        Ok(Self {
            format_version,
            key_encoding,
            schema_epoch,
            min_reader_epoch,
        })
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
        Ok(Self {
            format_version,
            endianness: raw[10],
            pointer_width: raw[11],
            page_size: u32::from_le_bytes([raw[12], raw[13], raw[14], raw[15]]),
            map_size: u64::from_le_bytes(raw[16..24].try_into().unwrap()),
            payload_len: u64::from_le_bytes(raw[24..32].try_into().unwrap()),
            blake3_hash: raw[32..64].try_into().unwrap(),
        })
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
    let parent = parent_dir_or_dot(output_data_mdb_path)?;

    let mut reader = File::open(envelope_path).map_err(|source| LmdbError::Io {
        context: format!(
            "failed to open snapshot envelope {}",
            envelope_path.display()
        ),
        source,
    })?;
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
    let host_required_page = expected_page_size.unwrap_or(MIN_PAGE_ALIGNMENT as u32);
    if header.page_size != host_required_page {
        return Err(LmdbError::Validation(format!(
            "snapshot LMDB page size {} does not match expected host page size {}",
            header.page_size, host_required_page
        )));
    }

    let (tmp_path, mut tmp_file) = create_unique_temp_file(output_data_mdb_path)?;
    let copy_result = (|| -> Result<(), LmdbError> {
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
        tmp_file.sync_all().map_err(|source| LmdbError::Io {
            context: format!("failed to fsync extracted snapshot {}", tmp_path.display()),
            source,
        })?;
        drop(tmp_file);
        fs::rename(&tmp_path, output_data_mdb_path).map_err(|source| LmdbError::Io {
            context: format!(
                "failed to atomically rename extracted snapshot {} to {}",
                tmp_path.display(),
                output_data_mdb_path.display()
            ),
            source,
        })?;
        fsync_dir_io(parent).map_err(|source| LmdbError::Io {
            context: format!("failed to fsync snapshot parent dir {}", parent.display()),
            source,
        })?;
        Ok(())
    })();

    if copy_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    copy_result.map(|()| header)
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
    pub key_encoding: KeyEncoding,
    pub durability: DurabilityMode,
    pub supported_schema_epoch: Option<u32>,
    pub max_future_skew_ms: Option<u64>,
}

impl StoreConfig {
    /// Creates a store configuration using [`KeyEncoding::AsciiPadded20`] and
    /// [`DurabilityMode::NoSync`].
    pub fn new(db_name: impl Into<String>, rotation_policy: RotationPolicy) -> Self {
        Self {
            db_name: db_name.into(),
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_dbs: DEFAULT_LMDB_MAX_DBS,
            max_readers: DEFAULT_LMDB_MAX_READERS,
            rotation_policy,
            key_encoding: KeyEncoding::AsciiPadded20,
            durability: DurabilityMode::NoSync,
            supported_schema_epoch: None,
            max_future_skew_ms: None,
        }
    }

    /// Creates a store configuration using compact [`KeyEncoding::BinaryBe64`] keys.
    pub fn new_binary(db_name: impl Into<String>, rotation_policy: RotationPolicy) -> Self {
        Self::new(db_name, rotation_policy).with_key_encoding(KeyEncoding::BinaryBe64)
    }

    /// Sets the on-disk key encoding validated against [`META_DB_NAME`].
    pub fn with_key_encoding(mut self, key_encoding: KeyEncoding) -> Self {
        self.key_encoding = key_encoding;
        self
    }

    /// Sets the LMDB transaction commit durability mode.
    pub fn with_durability(mut self, durability: DurabilityMode) -> Self {
        self.durability = durability;
        self
    }

    /// Enforces that on-disk `min_reader_epoch` does not exceed `epoch`.
    pub fn with_supported_schema_epoch(mut self, epoch: u32) -> Self {
        self.supported_schema_epoch = Some(epoch);
        self
    }

    /// Rejects samples advancing more than `max_skew_ms` ahead of the current
    /// series maximum timestamp (protecting [`RotationPolicy::MaxAgeMs`] from
    /// wiping history on a corrupt future timestamp).
    pub fn with_max_future_skew_ms(mut self, max_skew_ms: u64) -> Self {
        self.max_future_skew_ms = Some(max_skew_ms);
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
}

/// Owned `(key, value)` byte pair returned by [`LmdbMultiDbStore::scan`] and
/// [`LmdbMultiDbStore::scan_prefix_with_limit`].
pub type MultiDbRow = (Vec<u8>, Vec<u8>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct EnvIdentity {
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
            let bytes = env.path().to_string_lossy();
            Ok(Self {
                path_hash: *blake3::hash(bytes.as_bytes()).as_bytes(),
            })
        }
    }

    #[cfg(unix)]
    fn matches_metadata(&self, meta: &fs::Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;
        self.dev == meta.dev() && self.ino == meta.ino()
    }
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

    /// Canonical directory this environment was opened at (holding `data.mdb`
    /// and `lock.mdb`). Callers handed an already-open store use it to verify
    /// which on-disk image backs the handle.
    pub fn env_path(&self) -> &Path {
        self.env.path()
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
        let parent = parent_dir_or_dot(data_mdb_path)?;
        let (tmp_path, mut tmp_file) = create_unique_temp_file(data_mdb_path)?;

        let result = (|| -> Result<(), LmdbError> {
            self.env
                .copy_to_file(&mut tmp_file, heed::CompactionOption::Disabled)
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed to fast-copy {} env to {}",
                        self.label,
                        tmp_path.display()
                    ),
                    source,
                })?;
            tmp_file.sync_all().map_err(|source| LmdbError::Io {
                context: format!(
                    "failed to fsync {} snapshot temp {}",
                    self.label,
                    tmp_path.display()
                ),
                source,
            })?;
            drop(tmp_file);
            fs::rename(&tmp_path, data_mdb_path).map_err(|source| LmdbError::Io {
                context: format!(
                    "failed to rename {} snapshot {} to {}",
                    self.label,
                    tmp_path.display(),
                    data_mdb_path.display()
                ),
                source,
            })?;
            fsync_dir_io(parent).map_err(|source| LmdbError::Io {
                context: format!(
                    "failed to fsync {} snapshot parent {}",
                    self.label,
                    parent.display()
                ),
                source,
            })?;
            Ok(())
        })();

        if result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        result
    }

    /// Exports a durable, checksummed snapshot envelope carrying host endianness,
    /// pointer width, LMDB page size, byte length, and BLAKE3 digest.
    pub fn export_snapshot_envelope(
        &self,
        envelope_path: &Path,
    ) -> Result<SnapshotEnvelopeHeader, LmdbError> {
        self.reject_invalid_snapshot_target(envelope_path)?;
        let parent = parent_dir_or_dot(envelope_path)?;
        let (raw_tmp_path, mut raw_tmp_file) = create_unique_temp_file(envelope_path)?;
        let (env_tmp_path, mut env_tmp_file) = create_unique_temp_file(envelope_path)?;

        let result = (|| -> Result<SnapshotEnvelopeHeader, LmdbError> {
            self.env
                .copy_to_file(&mut raw_tmp_file, heed::CompactionOption::Disabled)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed to copy {} env for snapshot envelope", self.label),
                    source,
                })?;
            raw_tmp_file.sync_all().map_err(|source| LmdbError::Io {
                context: "failed to sync raw snapshot temp".to_string(),
                source,
            })?;
            drop(raw_tmp_file);

            let mut reader = File::open(&raw_tmp_path).map_err(|source| LmdbError::Io {
                context: "failed to reopen raw snapshot temp".to_string(),
                source,
            })?;
            let mut hasher = blake3::Hasher::new();
            let mut payload_len = 0_u64;
            let mut buf = [0_u8; 64 * 1024];

            env_tmp_file
                .write_all(&[0_u8; SNAPSHOT_ENVELOPE_HEADER_LEN])
                .map_err(|source| LmdbError::Io {
                    context: "failed writing placeholder snapshot envelope header".to_string(),
                    source,
                })?;
            loop {
                let n = reader.read(&mut buf).map_err(|source| LmdbError::Io {
                    context: "failed reading raw snapshot temp".to_string(),
                    source,
                })?;
                if n == 0 {
                    break;
                }
                payload_len = payload_len.saturating_add(n as u64);
                hasher.update(&buf[..n]);
                env_tmp_file
                    .write_all(&buf[..n])
                    .map_err(|source| LmdbError::Io {
                        context: "failed writing snapshot envelope body".to_string(),
                        source,
                    })?;
            }
            drop(reader);
            let _ = fs::remove_file(&raw_tmp_path);

            let header = SnapshotEnvelopeHeader {
                format_version: 1,
                endianness: SnapshotEnvelopeHeader::host_endianness(),
                pointer_width: SnapshotEnvelopeHeader::host_pointer_width(),
                page_size: self.env.stat().page_size,
                map_size: self.env.info().map_size as u64,
                payload_len,
                blake3_hash: *hasher.finalize().as_bytes(),
            };
            use std::io::Seek as _;
            env_tmp_file
                .seek(std::io::SeekFrom::Start(0))
                .and_then(|_| env_tmp_file.write_all(&header.encode()))
                .and_then(|_| env_tmp_file.sync_all())
                .map_err(|source| LmdbError::Io {
                    context: "failed finalizing snapshot envelope header".to_string(),
                    source,
                })?;
            drop(env_tmp_file);

            fs::rename(&env_tmp_path, envelope_path).map_err(|source| LmdbError::Io {
                context: format!(
                    "failed to rename snapshot envelope to {}",
                    envelope_path.display()
                ),
                source,
            })?;
            fsync_dir_io(parent).map_err(|source| LmdbError::Io {
                context: format!("failed to fsync envelope parent {}", parent.display()),
                source,
            })?;
            Ok(header)
        })();

        if result.is_err() {
            let _ = fs::remove_file(&raw_tmp_path);
            let _ = fs::remove_file(&env_tmp_path);
        }
        result
    }

    fn reject_invalid_snapshot_target(&self, target: &Path) -> Result<(), LmdbError> {
        reject_symlink_or_dir_target(target)?;
        if let Ok(meta) = fs::symlink_metadata(target) {
            #[cfg(unix)]
            if self.env_id.matches_metadata(&meta) {
                return Err(LmdbError::Validation(format!(
                    "refusing to overwrite live {} data.mdb at {}",
                    self.label,
                    target.display()
                )));
            }
        }
        let parent = parent_dir_or_dot(target)?;
        if let (Ok(canon_parent), Some(file_name)) = (parent.canonicalize(), target.file_name())
            && canon_parent.join(file_name) == self.env.path().join("data.mdb")
        {
            return Err(LmdbError::Validation(format!(
                "refusing to overwrite live {} data.mdb at {}",
                self.label,
                target.display()
            )));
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

        fs::create_dir_all(root).map_err(|source| LmdbError::Io {
            context: format!("failed to create {label} dir {}", root.display()),
            source,
        })?;

        let effective_max_dbs = config.max_dbs.saturating_add(INTERNAL_RESERVED_DBS);
        // SAFETY: `heed` tracks canonicalized open environment paths per-process
        // in `OPENED_ENV` (preventing POSIX fcntl lock release via double-open),
        // `map_size_bytes` is validated page-aligned and non-zero, and the target
        // directory exists on local storage.
        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            opts.map_size(config.map_size_bytes)
                .max_dbs(effective_max_dbs)
                .max_readers(config.max_readers);
            let flags = config.durability.env_flags();
            if !flags.is_empty() {
                opts.flags(flags);
            }
            opts.open(root)
        }
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} env {}", root.display()),
            source,
        })?;
        let mut store = Self::from_env(env, config.db_names, label)?;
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
        let env_id = EnvIdentity::from_env(&env)?;

        let mut wtxn = env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} db-init write txn"),
            source,
        })?;
        let mut dbs = HashMap::with_capacity(collected_names.len());
        for db_name in collected_names {
            let db = env
                .create_database::<Bytes, Bytes>(&mut wtxn, Some(db_name.as_str()))
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed to create {label} db {db_name}"),
                    source,
                })?;
            dbs.insert(db_name, db);
        }
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {label} db init"),
            source,
        })?;

        Ok(Self {
            env,
            env_id,
            dbs,
            label,
            durability,
        })
    }

    /// Opens an existing multi-database environment without permitting mutation.
    ///
    /// The environment directory and every configured named database must
    /// already exist. Note that on writable filesystems LMDB still opens or
    /// creates `lock.mdb` to register reader slots (requiring directory/lockfile
    /// permissions matching the environment owner unless mounted `EROFS`).
    pub fn open_existing_read_only(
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

        let effective_max_dbs = config.max_dbs.saturating_add(INTERNAL_RESERVED_DBS);
        // SAFETY: `heed` guards single-open per canonical path in-process and
        // `READ_ONLY` prevents mutation of `data.mdb`.
        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            opts.map_size(config.map_size_bytes)
                .max_dbs(effective_max_dbs)
                .max_readers(config.max_readers)
                .flags(heed::EnvFlags::READ_ONLY);
            opts.open(root)
        }
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to open existing read-only {label} env {}",
                root.display()
            ),
            source,
        })?;

        let env_id = EnvIdentity::from_env(&env)?;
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
                        context: format!("failed to open existing read-only {label} db {db_name}"),
                        source,
                    })?
                    .ok_or_else(|| {
                        LmdbError::Validation(format!(
                            "required existing {label} db {db_name} does not exist"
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

        Ok(Self {
            env,
            env_id,
            dbs,
            label,
            durability: config.durability,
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
                    "failed reading {} db={db_name} key={}",
                    self.label,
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
            context: format!("failed to scan {} db={db_name}", self.label),
            source,
        })?;
        let mut out = Vec::new();
        for row in iter {
            let (key, value) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} scan row db={db_name}", self.label),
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
        let range = prefix_range(prefix, start_key);
        let iter = db.range(&rtxn, &range).map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to range-iterate {} db={db_name} start={}",
                self.label,
                key_for_log(start_key.max(prefix))
            ),
            source,
        })?;
        let mut out = Vec::with_capacity(limit.min(1024));
        for row in iter {
            if out.len() >= limit {
                break;
            }
            let (key, value) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} prefix-scan row db={db_name}", self.label),
                source,
            })?;
            if !key.starts_with(prefix) {
                break;
            }
            out.push((key.to_vec(), value.to_vec()));
        }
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
                            "failed deleting {} db={db_name} key={}",
                            self.label,
                            key_for_log(key.as_slice())
                        ),
                        source,
                    })?;
            if removed {
                deleted += 1;
            }
        }
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {} bulk-delete db={db_name}", self.label),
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
                    "duplicate snapshot destination DB {destination_db_name}"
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
                "failed to open {} snapshot-source read txn db={source_db_name}",
                self.label
            ),
            source,
        })?;
        let mut txn = LmdbMultiDbWriteTxn {
            env_id: self.env_id,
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
                        "failed clearing {} snapshot destination db={destination_db_name}",
                        self.label
                    ),
                    source,
                })?;
        }

        {
            let source_rows = source_db.iter(&rtxn).map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to iterate {} snapshot source db={source_db_name}",
                    self.label
                ),
                source,
            })?;
            for row in source_rows {
                let (key, value) = row.map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed reading {} snapshot source row db={source_db_name}",
                        self.label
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
        self.dbs
            .get(db_name)
            .copied()
            .ok_or_else(|| LmdbError::InvalidKey(format!("unknown {} db {db_name}", self.label)))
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
                    "failed reading {} db={db_name} key={}",
                    self.label,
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
        mut visit: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(&[u8], &[u8]) -> Result<std::ops::ControlFlow<()>, LmdbError>,
    {
        let db = self.db(db_name)?;
        let range = prefix_range(prefix, start_key);
        let iter = db
            .range(&self.rtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed to range-iterate {} db={db_name}", self.label),
                source,
            })?;
        for row in iter {
            let (key, value) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} prefix-scan row db={db_name}", self.label),
                source,
            })?;
            if !key.starts_with(prefix) || visit(key, value)?.is_break() {
                break;
            }
        }
        Ok(())
    }

    /// Returns an owned copy of `key` from `db_name` within this snapshot.
    pub fn get(&self, db_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        db.get(&self.rtxn, key)
            .map(|value| value.map(ToOwned::to_owned))
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={db_name} key={}",
                    self.label,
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
        self.dbs
            .get(db_name)
            .copied()
            .ok_or_else(|| LmdbError::InvalidKey(format!("unknown {} db {db_name}", self.label)))
    }
}

/// Read-write transaction handed to [`LmdbMultiDbStore::write_transaction`].
pub struct LmdbMultiDbWriteTxn<'a> {
    env_id: EnvIdentity,
    label: &'a str,
    dbs: &'a HashMap<String, heed::Database<Bytes, Bytes>>,
    wtxn: heed::RwTxn<'a>,
}

impl<'env> LmdbMultiDbWriteTxn<'env> {
    /// Borrows the current write transaction for domain code sharing the exact
    /// same open LMDB environment (verified by open file `(dev, ino)` identity).
    ///
    /// Note: `shared-lmdb` does not automatically log mutations made directly
    /// through [`heed::RwTxn`]; callers maintaining a replication log must record
    /// corresponding changelog/tombstone entries within the same closure.
    pub fn write_txn_for(
        &mut self,
        env: &heed::Env<heed::WithoutTls>,
    ) -> Option<&mut heed::RwTxn<'env>> {
        let other_id = EnvIdentity::from_env(env).ok()?;
        (self.env_id == other_id).then_some(&mut self.wtxn)
    }

    /// Reads an owned value from `db_name`, observing uncommitted writes in this transaction.
    pub fn get(&self, db_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        db.get(&self.wtxn, key)
            .map(|value| value.map(ToOwned::to_owned))
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={db_name} key={}",
                    self.label,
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
        let range = prefix_range(prefix, start_key);
        let iter = db
            .range(&self.wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to range-walk {} db={db_name} start={}",
                    self.label,
                    key_for_log(start_key.max(prefix))
                ),
                source,
            })?;
        for row in iter {
            let (key, value) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} prefix-walk row db={db_name}", self.label),
                source,
            })?;
            if !key.starts_with(prefix) {
                break;
            }
            visit(key, value)?;
        }
        Ok(())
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
        mut on_delete: F,
    ) -> Result<usize, LmdbError>
    where
        F: FnMut(&[u8]) -> Result<(), LmdbError>,
    {
        let db = self.db(db_name)?;
        let range = prefix_range(prefix, prefix);
        let mut iter = db
            .remap_data_type::<DecodeIgnore>()
            .range_mut(&mut self.wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed opening {} prefix-delete cursor db={db_name}",
                    self.label
                ),
                source,
            })?;
        let mut deleted = 0usize;
        while let Some(row) = iter.next() {
            let (key, ()) = row.map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} prefix-delete row db={db_name}",
                    self.label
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
                context: format!("failed deleting {} prefix row db={db_name}", self.label),
                source,
            })?;
            if removed {
                deleted += 1;
            }
        }
        Ok(deleted)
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
        if max_delete == 0 {
            return Ok(Vec::new());
        }
        let range = prefix_range(prefix, prefix);
        let mut iter = db
            .remap_data_type::<DecodeIgnore>()
            .range_mut(&mut self.wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed opening {} bounded prefix-delete cursor db={db_name}",
                    self.label
                ),
                source,
            })?;
        let mut removed_keys = Vec::with_capacity(max_delete.min(1024));
        while removed_keys.len() < max_delete {
            let Some(row) = iter.next() else {
                break;
            };
            let (key, ()) = row.map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} bounded prefix-delete row db={db_name}",
                    self.label
                ),
                source,
            })?;
            if !key.starts_with(prefix) {
                break;
            }
            let owned_key = key.to_vec();
            // SAFETY: `key` has been copied into `owned_key` and is no longer
            // borrowed across `del_current`.
            let removed = unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed deleting {} bounded prefix row db={db_name}",
                    self.label
                ),
                source,
            })?;
            if removed {
                removed_keys.push(owned_key);
            }
        }
        Ok(removed_keys)
    }

    /// Inserts or overwrites `(key, value)` in `db_name`.
    pub fn put(&mut self, db_name: &str, key: &[u8], value: &[u8]) -> Result<(), LmdbError> {
        let db = self.db(db_name)?;
        db.put(&mut self.wtxn, key, value)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed writing {} db={db_name} key={}",
                    self.label,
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
                    "failed deleting {} db={db_name} key={}",
                    self.label,
                    key_for_log(key)
                ),
                source,
            })
    }

    fn db(&self, db_name: &str) -> Result<heed::Database<Bytes, Bytes>, LmdbError> {
        self.dbs
            .get(db_name)
            .copied()
            .ok_or_else(|| LmdbError::InvalidKey(format!("unknown {} db {db_name}", self.label)))
    }
}

/// LMDB-backed timeseries store keyed by `(series_key, timestamp_ms)` with
/// persisted [`KeyEncoding`] validation and `O(log N + excess)` retention trimming.
#[derive(Clone)]
pub struct LmdbTimeseriesStore {
    env: heed::Env<heed::WithoutTls>,
    db: heed::Database<Bytes, Bytes>,
    meta_db: heed::Database<Bytes, Bytes>,
    label: String,
    rotation_policy: RotationPolicy,
    key_encoding: KeyEncoding,
    durability: DurabilityMode,
    max_future_skew_ms: Option<u64>,
}

impl std::fmt::Debug for LmdbTimeseriesStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LmdbTimeseriesStore")
            .field("label", &self.label)
            .field("rotation_policy", &self.rotation_policy)
            .field("key_encoding", &self.key_encoding)
            .field("durability", &self.durability)
            .finish()
    }
}

impl LmdbTimeseriesStore {
    /// Returns the underlying `WithoutTls` LMDB environment handle.
    pub fn env(&self) -> &heed::Env<heed::WithoutTls> {
        &self.env
    }

    /// Canonical directory this environment was opened at.
    pub fn env_path(&self) -> &Path {
        self.env.path()
    }

    /// Active on-disk key encoding for this store.
    pub fn key_encoding(&self) -> KeyEncoding {
        self.key_encoding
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
    /// key encoding and reader schema epoch metadata.
    pub fn open(
        root: &Path,
        config: StoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        validate_db_name(&config.db_name, &label)?;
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

        fs::create_dir_all(root).map_err(|source| LmdbError::Io {
            context: format!("failed to create {label} dir {}", root.display()),
            source,
        })?;

        let effective_max_dbs = config.max_dbs.saturating_add(INTERNAL_RESERVED_DBS);
        // SAFETY: `heed` tracks canonicalized open paths in-process, `WithoutTls`
        // binds reader slots to transactions rather than OS threads, and limits
        // are validated prior to open.
        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            opts.map_size(config.map_size_bytes)
                .max_dbs(effective_max_dbs)
                .max_readers(config.max_readers);
            let flags = config.durability.env_flags();
            if !flags.is_empty() {
                opts.flags(flags);
            }
            opts.open(root)
        }
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} env {}", root.display()),
            source,
        })?;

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
                context: format!("failed to create {label} db {}", config.db_name),
                source,
            })?;
        let meta_db = env
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB_NAME))
            .map_err(|source| LmdbError::Heed {
                context: format!("failed to create {label} meta db"),
                source,
            })?;

        verify_or_init_schema_meta(
            &env,
            &mut wtxn,
            db,
            meta_db,
            config.key_encoding,
            config.supported_schema_epoch,
        )?;

        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {label} db init"),
            source,
        })?;

        Ok(Self {
            env,
            db,
            meta_db,
            label,
            rotation_policy: config.rotation_policy,
            key_encoding: config.key_encoding,
            durability: config.durability,
            max_future_skew_ms: config.max_future_skew_ms,
        })
    }

    /// Returns the newest timestamp stored for `series_key` in `O(log N)` time.
    pub fn max_timestamp(&self, series_key: &str) -> Result<Option<u64>, LmdbError> {
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} max-ts read txn", self.label),
            source,
        })?;
        latest_series_timestamp(&self.db, &rtxn, series_key, self.key_encoding, &self.label)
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
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} walk read txn", self.label),
            source,
        })?;
        let (min_key, max_key) =
            series_bounds_with(series_key, start_ms, u64::MAX, self.key_encoding);
        let range = (
            Bound::Included(min_key.as_slice()),
            Bound::Included(max_key.as_slice()),
        );
        let iter = self
            .db
            .range(&rtxn, &range)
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
            let Some(ts) = parse_timestamp_from_key_with(key, series_key, self.key_encoding)?
            else {
                continue;
            };
            if visit(ts, raw)?.is_break() {
                break;
            }
        }
        Ok(())
    }

    /// Atomically replaces all samples for `series_key` and applies the configured
    /// [`RotationPolicy`].
    pub fn replace_history<'a, I>(&self, series_key: &str, samples: I) -> Result<(), LmdbError>
    where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        let _ = delete_series_range_mut(
            &self.db,
            &mut wtxn,
            series_key,
            0,
            u64::MAX,
            self.key_encoding,
            &self.label,
        )?;

        let mut inserted_count = 0_u64;
        for (ts, value) in samples {
            let key = encode_key_with(series_key, ts, self.key_encoding);
            let existed = self
                .db
                .get(&wtxn, key.as_slice())
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed reading {} key {}",
                        self.label,
                        key_for_log(key.as_slice())
                    ),
                    source,
                })?
                .is_some();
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
                inserted_count += 1;
            }
        }
        write_series_count(
            &self.meta_db,
            &mut wtxn,
            series_key,
            inserted_count,
            &self.label,
        )?;

        apply_rotation_policy(
            series_key,
            self.rotation_policy,
            self.key_encoding,
            &self.db,
            &self.meta_db,
            &mut wtxn,
            self.label.as_str(),
        )?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} history replace for series_key={}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        Ok(())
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
        let key = encode_key_with(series_key, timestamp_ms, self.key_encoding);
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        self.check_future_skew(&wtxn, series_key, timestamp_ms)?;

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

        let base_count = if is_new {
            Some(get_or_init_series_count(
                &self.db,
                &self.meta_db,
                &wtxn,
                series_key,
                self.key_encoding,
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

        if let Some(prev) = base_count {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                series_key,
                prev.saturating_add(1),
                &self.label,
            )?;
        }

        apply_rotation_policy(
            series_key,
            self.rotation_policy,
            self.key_encoding,
            &self.db,
            &self.meta_db,
            &mut wtxn,
            self.label.as_str(),
        )?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} upsert for series_key={} ts={timestamp_ms}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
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
        if samples.is_empty() {
            return Ok(());
        }
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        if let Some(max_batch_ts) = samples.iter().map(|(ts, _)| *ts).max() {
            self.check_future_skew(&wtxn, series_key, max_batch_ts)?;
        }

        let mut count = get_or_init_series_count(
            &self.db,
            &self.meta_db,
            &wtxn,
            series_key,
            self.key_encoding,
            &self.label,
        )?;

        for (timestamp_ms, value) in samples {
            let key = encode_key_with(series_key, *timestamp_ms, self.key_encoding);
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
            if is_new {
                count = count.saturating_add(1);
            }
        }

        write_series_count(&self.meta_db, &mut wtxn, series_key, count, &self.label)?;

        apply_rotation_policy(
            series_key,
            self.rotation_policy,
            self.key_encoding,
            &self.db,
            &self.meta_db,
            &mut wtxn,
            self.label.as_str(),
        )?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} batch upsert for series_key={}",
                self.label,
                sanitize_for_log(series_key)
            ),
            source,
        })?;
        Ok(())
    }

    /// Deletes all samples for `series_key` whose timestamp falls in `range`
    /// using direct B+ tree range seeking and `O(1)` auxiliary memory.
    pub fn delete_range<R>(&self, series_key: &str, range: R) -> Result<(), LmdbError>
    where
        R: RangeBounds<u64>,
    {
        let Some((min_ts, max_ts)) = range_bounds_to_inclusive(&range) else {
            return Ok(());
        };
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;
        let count = get_or_init_series_count(
            &self.db,
            &self.meta_db,
            &wtxn,
            series_key,
            self.key_encoding,
            &self.label,
        )?;
        let deleted = delete_series_range_mut(
            &self.db,
            &mut wtxn,
            series_key,
            min_ts,
            max_ts,
            self.key_encoding,
            &self.label,
        )?;
        if deleted > 0 {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                series_key,
                count.saturating_sub(deleted),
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
        if timestamps.is_empty() {
            return Ok(0);
        }
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;
        let count = get_or_init_series_count(
            &self.db,
            &self.meta_db,
            &wtxn,
            series_key,
            self.key_encoding,
            &self.label,
        )?;
        let mut deleted = 0usize;
        for &ts in timestamps {
            let key = encode_key_with(series_key, ts, self.key_encoding);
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
        if deleted > 0 {
            write_series_count(
                &self.meta_db,
                &mut wtxn,
                series_key,
                count.saturating_sub(deleted as u64),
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

    fn check_future_skew(
        &self,
        txn: &heed::RoTxn<'_>,
        series_key: &str,
        incoming_ts: u64,
    ) -> Result<(), LmdbError> {
        let Some(max_skew) = self.max_future_skew_ms else {
            return Ok(());
        };
        if let Some(latest) =
            latest_series_timestamp(&self.db, txn, series_key, self.key_encoding, &self.label)?
            && incoming_ts > latest.saturating_add(max_skew)
        {
            return Err(LmdbError::Validation(format!(
                "timestamp {incoming_ts} exceeds series max {latest} by more than max_future_skew_ms={max_skew}"
            )));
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

fn validate_env_limits(
    map_size_bytes: usize,
    max_dbs: u32,
    max_readers: u32,
    required_user_dbs: usize,
    label: &str,
) -> Result<(), LmdbError> {
    if map_size_bytes == 0 || !map_size_bytes.is_multiple_of(MIN_PAGE_ALIGNMENT) {
        return Err(LmdbError::Validation(format!(
            "{label} map_size_bytes ({map_size_bytes}) must be non-zero and a multiple of {MIN_PAGE_ALIGNMENT}"
        )));
    }
    if max_readers == 0 {
        return Err(LmdbError::Validation(format!(
            "{label} max_readers must be >= 1"
        )));
    }
    if (max_dbs as usize) < required_user_dbs || max_dbs > u32::MAX - 4 {
        return Err(LmdbError::Validation(format!(
            "{label} max_dbs ({max_dbs}) cannot accommodate {required_user_dbs} named DB(s)"
        )));
    }
    Ok(())
}

fn infer_durability_from_env<T>(env: &heed::Env<T>) -> DurabilityMode {
    match env.flags() {
        Ok(Some(flags)) if flags.contains(heed::EnvFlags::NO_SYNC) => DurabilityMode::NoSync,
        Ok(Some(flags)) if flags.contains(heed::EnvFlags::NO_META_SYNC) => {
            DurabilityMode::NoMetaSync
        }
        _ => DurabilityMode::Sync,
    }
}

#[cfg(feature = "migrations")]
pub(crate) fn read_env_schema_meta<T>(
    env: &heed::Env<T>,
    rtxn: &heed::RoTxn<'_>,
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
    let Some(raw) = meta_db
        .get(rtxn, META_KEY_SCHEMA)
        .map_err(|source| LmdbError::Heed {
            context: "failed reading LMDB schema meta header".to_string(),
            source,
        })?
    else {
        return Ok(None);
    };
    EnvSchemaMeta::decode(raw).map(Some)
}

#[cfg(feature = "migrations")]
pub(crate) fn write_env_schema_meta<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    meta: EnvSchemaMeta,
) -> Result<(), LmdbError> {
    let meta_db = env
        .create_database::<Bytes, Bytes>(wtxn, Some(META_DB_NAME))
        .map_err(|source| LmdbError::Heed {
            context: "failed creating LMDB schema meta database".to_string(),
            source,
        })?;
    let encoded = meta.encode();
    meta_db
        .put(wtxn, META_KEY_SCHEMA, encoded.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: "failed writing LMDB schema meta header".to_string(),
            source,
        })
}

fn verify_or_init_schema_meta<T>(
    env: &heed::Env<T>,
    wtxn: &mut heed::RwTxn<'_>,
    payload_db: heed::Database<Bytes, Bytes>,
    meta_db: heed::Database<Bytes, Bytes>,
    requested_encoding: KeyEncoding,
    supported_schema_epoch: Option<u32>,
) -> Result<(), LmdbError> {
    if let Some(raw) = meta_db
        .get(wtxn, META_KEY_SCHEMA)
        .map_err(|source| LmdbError::Heed {
            context: "failed reading LMDB schema metadata".to_string(),
            source,
        })?
    {
        let mut meta = EnvSchemaMeta::decode(raw)?;
        if let Some(on_disk) = meta.key_encoding {
            if on_disk != requested_encoding {
                return Err(LmdbError::KeyEncodingMismatch {
                    path: env.path().to_path_buf(),
                    on_disk,
                    requested: requested_encoding,
                });
            }
        } else {
            meta.key_encoding = Some(requested_encoding);
            let encoded = meta.encode();
            meta_db
                .put(wtxn, META_KEY_SCHEMA, encoded.as_slice())
                .map_err(|source| LmdbError::Heed {
                    context: "failed updating LMDB schema metadata".to_string(),
                    source,
                })?;
        }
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
        return Ok(());
    }

    // No metadata header yet: check whether this is a legacy v0.1.0 database.
    let is_empty = payload_db
        .is_empty(wtxn)
        .map_err(|source| LmdbError::Heed {
            context: "failed checking whether timeseries DB is empty".to_string(),
            source,
        })?;
    if !is_empty
        && let Some(detected) = detect_legacy_encoding_in_txn(wtxn, payload_db)?
        && detected != requested_encoding
    {
        return Err(LmdbError::KeyEncodingMismatch {
            path: env.path().to_path_buf(),
            on_disk: detected,
            requested: requested_encoding,
        });
    }

    let meta = EnvSchemaMeta {
        format_version: 1,
        key_encoding: Some(requested_encoding),
        schema_epoch: 0,
        min_reader_epoch: 0,
    };
    let encoded = meta.encode();
    meta_db
        .put(wtxn, META_KEY_SCHEMA, encoded.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: "failed writing initial LMDB schema metadata".to_string(),
            source,
        })
}

pub(crate) fn detect_legacy_encoding_in_txn(
    txn: &heed::RoTxn<'_>,
    payload_db: heed::Database<Bytes, Bytes>,
) -> Result<Option<KeyEncoding>, LmdbError> {
    let iter = payload_db.iter(txn).map_err(|source| LmdbError::Heed {
        context: "failed probing legacy LMDB keys".to_string(),
        source,
    })?;
    let mut all_ascii = true;
    let mut all_binary = true;
    let mut sampled = 0usize;

    for row in iter.take(64) {
        let (key, _) = row.map_err(|source| LmdbError::Heed {
            context: "failed reading legacy LMDB key sample".to_string(),
            source,
        })?;
        sampled += 1;
        let looks_ascii = key.len() >= 21
            && key[key.len() - 21] == b':'
            && std::str::from_utf8(&key[..key.len() - 21]).is_ok()
            && key[key.len() - 20..].iter().all(u8::is_ascii_digit);
        let looks_binary = key.len() >= 9
            && key[key.len() - 9] == b'|'
            && std::str::from_utf8(&key[..key.len() - 9]).is_ok();
        all_ascii &= looks_ascii;
        all_binary &= looks_binary;
    }

    if sampled == 0 {
        return Ok(None);
    }
    match (all_ascii, all_binary) {
        (true, false) => Ok(Some(KeyEncoding::AsciiPadded20)),
        (false, true) => Ok(Some(KeyEncoding::BinaryBe64)),
        _ => Ok(None),
    }
}

fn series_count_meta_key(series_key: &str) -> [u8; 36] {
    let mut key = [0_u8; 36];
    key[0..4].copy_from_slice(b"sc1:");
    key[4..36].copy_from_slice(blake3::hash(series_key.as_bytes()).as_bytes());
    key
}

fn get_or_init_series_count(
    payload_db: &heed::Database<Bytes, Bytes>,
    meta_db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_>,
    series_key: &str,
    encoding: KeyEncoding,
    label: &str,
) -> Result<u64, LmdbError> {
    let meta_key = series_count_meta_key(series_key);
    if let Some(raw) = meta_db
        .get(txn, meta_key.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} series counter"),
            source,
        })?
        && raw.len() == 8
    {
        return Ok(u64::from_le_bytes(raw.try_into().unwrap()));
    }

    let (min_key, max_key) = series_bounds_with(series_key, 0, u64::MAX, encoding);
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
        if parse_timestamp_from_key_with(key, series_key, encoding)?.is_some() {
            count += 1;
        }
    }
    Ok(count)
}

fn write_series_count(
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    series_key: &str,
    count: u64,
    label: &str,
) -> Result<(), LmdbError> {
    let meta_key = series_count_meta_key(series_key);
    let bytes = count.to_le_bytes();
    meta_db
        .put(wtxn, meta_key.as_slice(), bytes.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed writing {label} series counter"),
            source,
        })
}

fn delete_series_range_mut(
    db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    series_key: &str,
    min_ts: u64,
    max_ts: u64,
    encoding: KeyEncoding,
    label: &str,
) -> Result<u64, LmdbError> {
    let (min_key, max_key) = series_bounds_with(series_key, min_ts, max_ts, encoding);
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
        let Some(ts) = parse_timestamp_from_key_with(key, series_key, encoding)? else {
            continue;
        };
        if ts >= min_ts && ts <= max_ts {
            // SAFETY: `key` is no longer referenced once `parse_timestamp_from_key_with`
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
    series_key: &str,
    encoding: KeyEncoding,
    label: &str,
) -> Result<Option<u64>, LmdbError> {
    let (min_key, max_key) = series_bounds_with(series_key, 0, u64::MAX, encoding);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let iter = db
        .remap_data_type::<DecodeIgnore>()
        .rev_range(txn, &range)
        .map_err(|source| LmdbError::Heed {
            context: format!(
                "failed reverse-seeking {label} series_key={}",
                sanitize_for_log(series_key)
            ),
            source,
        })?;
    for row in iter {
        let (key, ()) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} reverse row"),
            source,
        })?;
        if let Some(ts) = parse_timestamp_from_key_with(key, series_key, encoding)? {
            return Ok(Some(ts));
        }
    }
    Ok(None)
}

pub(crate) fn encode_key_with(
    series_key: &str,
    timestamp_ms: u64,
    encoding: KeyEncoding,
) -> Vec<u8> {
    match encoding {
        KeyEncoding::BinaryBe64 => {
            let mut out = Vec::with_capacity(series_key.len() + 1 + 8);
            out.extend_from_slice(series_key.as_bytes());
            out.push(b'|');
            out.extend_from_slice(&timestamp_ms.to_be_bytes());
            out
        }
        KeyEncoding::AsciiPadded20 => format!("{series_key}:{timestamp_ms:020}").into_bytes(),
    }
}

pub(crate) fn series_prefix_with(series_key: &str, encoding: KeyEncoding) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(series_key.len() + 1);
    prefix.extend_from_slice(series_key.as_bytes());
    prefix.push(encoding.separator_byte());
    prefix
}

pub(crate) fn series_bounds_with(
    series_key: &str,
    start_ms: u64,
    end_ms: u64,
    encoding: KeyEncoding,
) -> (Vec<u8>, Vec<u8>) {
    (
        encode_key_with(series_key, start_ms, encoding),
        encode_key_with(series_key, end_ms, encoding),
    )
}

fn apply_rotation_policy(
    series_key: &str,
    policy: RotationPolicy,
    encoding: KeyEncoding,
    db: &heed::Database<Bytes, Bytes>,
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
) -> Result<(), LmdbError> {
    match policy {
        RotationPolicy::Forever => Ok(()),
        RotationPolicy::Circular { max_count } => {
            trim_to_max_count(series_key, max_count, encoding, db, meta_db, wtxn, label)
        }
        RotationPolicy::MaxAgeMs { max_age_ms } => {
            trim_to_max_age(series_key, max_age_ms, encoding, db, meta_db, wtxn, label)
        }
    }
}

fn trim_to_max_count(
    series_key: &str,
    max_count: usize,
    encoding: KeyEncoding,
    db: &heed::Database<Bytes, Bytes>,
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
) -> Result<(), LmdbError> {
    let current_count = get_or_init_series_count(db, meta_db, wtxn, series_key, encoding, label)?;
    let max_count_u64 = max_count as u64;
    if current_count <= max_count_u64 {
        return Ok(());
    }

    let excess = current_count - max_count_u64;
    let (min_key, max_key) = series_bounds_with(series_key, 0, u64::MAX, encoding);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let mut trimmed = 0_u64;
    {
        let mut iter = db
            .remap_data_type::<DecodeIgnore>()
            .range_mut(wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to scan {label} rows for trim series_key={}",
                    sanitize_for_log(series_key)
                ),
                source,
            })?;
        while trimmed < excess {
            let Some(row) = iter.next() else {
                break;
            };
            let (key, ()) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {label} trim row"),
                source,
            })?;
            if parse_timestamp_from_key_with(key, series_key, encoding)?.is_none() {
                continue;
            }
            // SAFETY: `key` is not referenced across or after `del_current`.
            if unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                context: format!("failed deleting trimmed {label} row"),
                source,
            })? {
                trimmed += 1;
            }
        }
    }

    write_series_count(
        meta_db,
        wtxn,
        series_key,
        current_count.saturating_sub(trimmed),
        label,
    )
}

fn trim_to_max_age(
    series_key: &str,
    max_age_ms: u64,
    encoding: KeyEncoding,
    db: &heed::Database<Bytes, Bytes>,
    meta_db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
) -> Result<(), LmdbError> {
    let Some(latest) = latest_series_timestamp(db, wtxn, series_key, encoding, label)? else {
        return Ok(());
    };
    let cutoff = latest.saturating_sub(max_age_ms);
    if cutoff == 0 {
        return Ok(());
    }

    let current_count = get_or_init_series_count(db, meta_db, wtxn, series_key, encoding, label)?;
    let (min_key, max_key) = series_bounds_with(series_key, 0, cutoff - 1, encoding);
    let range = (
        Bound::Included(min_key.as_slice()),
        Bound::Included(max_key.as_slice()),
    );
    let mut trimmed = 0_u64;
    {
        let mut iter = db
            .remap_data_type::<DecodeIgnore>()
            .range_mut(wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to scan {label} rows for age trim series_key={}",
                    sanitize_for_log(series_key)
                ),
                source,
            })?;
        while let Some(row) = iter.next() {
            let (key, ()) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {label} age trim row"),
                source,
            })?;
            let Some(ts) = parse_timestamp_from_key_with(key, series_key, encoding)? else {
                continue;
            };
            if ts >= cutoff {
                break;
            }
            // SAFETY: `key` is no longer referenced once `ts` is decoded.
            if unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                context: format!("failed deleting age-trimmed {label} row"),
                source,
            })? {
                trimmed += 1;
            }
        }
    }

    if trimmed > 0 {
        write_series_count(
            meta_db,
            wtxn,
            series_key,
            current_count.saturating_sub(trimmed),
            label,
        )?;
    }
    Ok(())
}

pub(crate) fn parse_timestamp_from_key_with(
    key: &[u8],
    series_key: &str,
    encoding: KeyEncoding,
) -> Result<Option<u64>, LmdbError> {
    let prefix = series_prefix_with(series_key, encoding);
    if !key.starts_with(prefix.as_slice()) {
        return Ok(None);
    }
    match encoding {
        KeyEncoding::BinaryBe64 => {
            if key.len() != prefix.len() + 8 {
                return Ok(None);
            }
            let mut ts_bytes = [0_u8; 8];
            ts_bytes.copy_from_slice(&key[prefix.len()..]);
            Ok(Some(u64::from_be_bytes(ts_bytes)))
        }
        KeyEncoding::AsciiPadded20 => {
            if key.len() != prefix.len() + 20 {
                return Ok(None);
            }
            let suffix = &key[prefix.len()..];
            if !suffix.iter().all(u8::is_ascii_digit) {
                return Ok(None);
            }
            let ts = std::str::from_utf8(suffix).map_err(|err| {
                LmdbError::InvalidKey(format!("invalid utf8 timeseries key: {err}"))
            })?;
            ts.parse::<u64>().map(Some).map_err(|err| {
                LmdbError::InvalidKey(format!(
                    "invalid timeseries key timestamp {}: {err}",
                    key_for_log(key)
                ))
            })
        }
    }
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
    if let Ok(meta) = fs::symlink_metadata(target) {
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
    }
    Ok(())
}

pub(crate) fn create_unique_temp_file(target: &Path) -> Result<(PathBuf, File), LmdbError> {
    let parent = parent_dir_or_dot(target)?;
    let base_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("lmdb");
    let pid = std::process::id();
    for _ in 0..16 {
        let nonce = TEMP_NONCE.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".{base_name}.tmp.{pid}.{nonce}"));
        match OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&candidate)
        {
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
    format!("0x{}", hex_lower(key))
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
    fn ascii_and_binary_key_roundtrip_timestamp_parse() {
        for encoding in [KeyEncoding::AsciiPadded20, KeyEncoding::BinaryBe64] {
            let key = encode_key_with("BTCUSDT", 1_234_567_890_u64, encoding);
            let ts = parse_timestamp_from_key_with(key.as_slice(), "BTCUSDT", encoding)
                .expect("parse ts")
                .expect("matching key");
            assert_eq!(ts, 1_234_567_890_u64);

            let mismatch = parse_timestamp_from_key_with(key.as_slice(), "ETHUSDT", encoding)
                .expect("parse mismatch");
            assert_eq!(mismatch, None);
        }
    }

    #[test]
    fn key_parse_skips_non_digit_or_wrong_length_child_keys() {
        let short_bin = b"BTCUSDT|short";
        assert_eq!(
            parse_timestamp_from_key_with(short_bin, "BTCUSDT", KeyEncoding::BinaryBe64)
                .expect("parse short bin"),
            None
        );

        // Exact 20-byte non-digit suffix (e.g. from a child series or foreign key)
        // returns Ok(None) rather than breaking parent scans, and "+000..." sign
        // prefixes are rejected.
        let non_digit_20 = b"BTCUSDT:abcdefghijklmnopqrst";
        assert_eq!(
            parse_timestamp_from_key_with(non_digit_20, "BTCUSDT", KeyEncoding::AsciiPadded20)
                .expect("non-digit 20"),
            None
        );
        let plus_prefixed = b"BTCUSDT:+0000000000000000001";
        assert_eq!(
            parse_timestamp_from_key_with(plus_prefixed, "BTCUSDT", KeyEncoding::AsciiPadded20)
                .expect("plus sign rejected"),
            None
        );
    }

    #[test]
    fn schema_meta_header_roundtrips() {
        let meta = EnvSchemaMeta {
            format_version: 1,
            key_encoding: Some(KeyEncoding::BinaryBe64),
            schema_epoch: 7,
            min_reader_epoch: 5,
        };
        let encoded = meta.encode();
        assert_eq!(EnvSchemaMeta::decode(&encoded).expect("decode"), meta);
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
    }
}
