use std::collections::HashMap;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};

use heed::types::Bytes;
use thiserror::Error;

/// Re-export so icemining crates depend on `shared-lmdb` only, not `heed`.
pub use heed;

#[cfg(feature = "migrations")]
pub mod migrations;
#[cfg(feature = "postgres-sync")]
pub mod postgres_sync;
mod read_view;
pub mod replication;

pub use read_view::LmdbMultiDbReadView;

pub const DEFAULT_LMDB_MAP_SIZE_BYTES: usize = 2 * 1024 * 1024 * 1024;
pub const DEFAULT_LMDB_MAX_DBS: u32 = 8;
pub const DEFAULT_LMDB_MAX_READERS: u32 = 256;

#[derive(Debug, Error)]
pub enum LmdbError {
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
    #[error("{context}: {source}")]
    Heed {
        context: String,
        #[source]
        source: heed::Error,
    },
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    InvalidKey(String),
    #[cfg(feature = "postgres-sync")]
    #[error("{context}: {source}")]
    Postgres {
        context: String,
        #[source]
        source: tokio_postgres::Error,
    },
    #[cfg(feature = "postgres-sync")]
    #[error("{context}: {source}")]
    Join {
        context: String,
        #[source]
        source: tokio::task::JoinError,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RotationPolicy {
    Forever,
    Circular { max_count: usize },
    MaxAgeMs { max_age_ms: u64 },
}

#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub db_name: String,
    pub map_size_bytes: usize,
    pub max_dbs: u32,
    pub max_readers: u32,
    pub rotation_policy: RotationPolicy,
}

impl StoreConfig {
    pub fn new(db_name: impl Into<String>, rotation_policy: RotationPolicy) -> Self {
        Self {
            db_name: db_name.into(),
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_dbs: DEFAULT_LMDB_MAX_DBS,
            max_readers: DEFAULT_LMDB_MAX_READERS,
            rotation_policy,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MultiDbStoreConfig {
    pub db_names: Vec<String>,
    pub map_size_bytes: usize,
    pub max_dbs: u32,
    pub max_readers: u32,
}

impl MultiDbStoreConfig {
    pub fn new(db_names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            db_names: db_names.into_iter().map(Into::into).collect(),
            map_size_bytes: DEFAULT_LMDB_MAP_SIZE_BYTES,
            max_dbs: DEFAULT_LMDB_MAX_DBS,
            max_readers: DEFAULT_LMDB_MAX_READERS,
        }
    }
}

pub type MultiDbRow = (Vec<u8>, Vec<u8>);

#[derive(Clone)]
pub struct LmdbMultiDbStore {
    env: heed::Env<heed::WithoutTls>,
    dbs: HashMap<String, heed::Database<Bytes, Bytes>>,
    label: String,
    when_full: read_view::WhenFull,
}

impl std::fmt::Debug for LmdbMultiDbStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut db_names = self.dbs.keys().collect::<Vec<_>>();
        db_names.sort();
        f.debug_struct("LmdbMultiDbStore")
            .field("label", &self.label)
            .field("db_names", &db_names)
            .finish()
    }
}

impl LmdbMultiDbStore {
    /// Forces every committed LMDB page to stable storage.
    ///
    /// Multi-DB stores use `MDB_NOSYNC` so ordinary high-throughput commits do
    /// not fsync. Callers that issue a durable external acknowledgement must
    /// call this after the transaction commits and before acknowledging it.
    pub fn force_sync(&self) -> Result<(), LmdbError> {
        self.env.force_sync().map_err(|source| LmdbError::Heed {
            context: format!("failed to force-sync {}", self.label),
            source,
        })
    }

    /// Copy the LMDB environment to a `data.mdb` image using LMDB's native
    /// non-compacting copy path.
    ///
    /// This is the fast path for live state transfer. Compact copy is
    /// deliberately not exposed here because it renumbers pages and is slower.
    /// Canonical directory this environment was opened at (it holds
    /// `data.mdb` and `lock.mdb`). Callers handed an already-open store use it
    /// to prove which on-disk image backs the handle.
    pub fn env_path(&self) -> &Path {
        self.env.path()
    }

    pub fn copy_env_image_fast(&self, data_mdb_path: &Path) -> Result<(), LmdbError> {
        self.env
            .copy_to_path(data_mdb_path, heed::CompactionOption::Disabled)
            .map(|_| ())
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to fast-copy {} env to {}",
                    self.label,
                    data_mdb_path.display()
                ),
                source,
            })
    }

    pub fn open(
        root: &Path,
        config: MultiDbStoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        if config.db_names.is_empty() {
            return Err(LmdbError::Validation(
                "multi-db store needs at least one named DB".to_string(),
            ));
        }
        std::fs::create_dir_all(root).map_err(|source| LmdbError::Io {
            context: format!("failed to create {label} dir {}", root.display()),
            source,
        })?;

        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            opts.map_size(config.map_size_bytes)
                .max_dbs(config.max_dbs)
                .max_readers(config.max_readers);
            // Skip per-commit fsync. Durability is provided by cluster
            // replication; a node that crashes resyncs from peers on restart.
            // OS writeback flushes dirty pages within ~30s regardless.
            // Bind reader slots to scoped transactions instead of executor
            // threads. Every public read completes before returning, so a
            // dropped transaction must release its slot even while that
            // worker thread remains alive.
            opts.flags(heed::EnvFlags::NO_SYNC);
            opts.open(root)
        }
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} env {}", root.display()),
            source,
        })?;
        Self::from_env(env, config.db_names, label)
    }

    /// Open named databases in a caller-owned environment. The caller sets
    /// capacity and durability flags before opening the environment and must
    /// release any outstanding write transaction before calling this method.
    pub fn from_env(
        env: heed::Env<heed::WithoutTls>,
        names: impl IntoIterator<Item = impl Into<String>>,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        let root = env.path();
        let mut names = names.into_iter().peekable();
        if names.peek().is_none() {
            return Err(LmdbError::Validation(
                "multi-db store needs at least one named DB".to_string(),
            ));
        }
        env.clear_stale_readers()
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to reclaim stale {label} readers in {}",
                    root.display()
                ),
                source,
            })?;

        let mut wtxn = env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} db-init write txn"),
            source,
        })?;
        let mut dbs = HashMap::new();
        for db_name in names {
            let db_name = db_name.into();
            if db_name.is_empty() {
                return Err(LmdbError::Validation(
                    "multi-db store DB name must not be empty".to_string(),
                ));
            }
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
            dbs,
            label,
            when_full: read_view::WhenFull::default(),
        })
    }

    /// Opens an existing multi-database environment without permitting mutation.
    ///
    /// The environment directory and every configured named database must
    /// already exist. This path neither creates directories nor opens an LMDB
    /// write transaction; LMDB's `READ_ONLY` flag rejects all mutation methods
    /// exposed by this store.
    pub fn open_existing_read_only(
        root: &Path,
        config: MultiDbStoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        if config.db_names.is_empty() {
            return Err(LmdbError::Validation(
                "multi-db store needs at least one named DB".to_string(),
            ));
        }
        if config.db_names.iter().any(String::is_empty) {
            return Err(LmdbError::Validation(
                "multi-db store DB name must not be empty".to_string(),
            ));
        }

        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            opts.map_size(config.map_size_bytes)
                .max_dbs(config.max_dbs)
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

        let dbs = {
            let rtxn = env.read_txn().map_err(|source| LmdbError::Heed {
                context: format!("failed to open {label} database-discovery read txn"),
                source,
            })?;
            let mut dbs = HashMap::new();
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
            dbs,
            label,
            when_full: read_view::WhenFull::default(),
        })
    }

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
    /// Safe to call concurrently with writes (LMDB MVCC read txn).
    pub fn scan_prefix_with_limit(
        &self,
        db_name: &str,
        prefix: &[u8],
        start_key: &[u8],
        limit: usize,
    ) -> Result<Vec<MultiDbRow>, LmdbError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let db = self.db(db_name)?;
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} prefix-scan read txn", self.label),
            source,
        })?;
        // Seek directly to start_key (or to the prefix start if start_key
        // falls before it) so callers paginating deep inside a large prefix
        // pay O(limit) not O(prefix-size). Prefix containment is then
        // enforced by breaking once a row leaves the prefix.
        let effective_start: &[u8] = if start_key > prefix {
            start_key
        } else {
            prefix
        };
        let range: (Bound<&[u8]>, Bound<&[u8]>) =
            (Bound::Included(effective_start), Bound::Unbounded);
        let iter = db.range(&rtxn, &range).map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to range-iterate {} db={db_name} start={}",
                self.label,
                key_for_log(effective_start)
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

    /// Bulk delete by exact keys inside one write txn. O(M log N) for M
    /// keys, vs scanning + filtering. Returns count actually removed (keys
    /// not present are silently skipped). Holds the LMDB writer mutex for
    /// the batch's duration only — caller controls cadence via batch size.
    pub fn delete_keys_batch(&self, db_name: &str, keys: &[Vec<u8>]) -> Result<usize, LmdbError> {
        if keys.is_empty() {
            return Ok(0);
        }
        let db = self.db(db_name)?;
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
    /// snapshot for `get` and borrowed `walk_prefix` calls. Unlike
    /// [`Self::write_transaction`] it does not take the LMDB writer lock, so
    /// concurrent writers commit while it is open (they are not visible to
    /// it). The transaction is released when `f` returns.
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
            rtxn: &rtxn,
        };
        f(&txn)
    }

    /// Runs `f` inside one write transaction, and commits it if `f` succeeds.
    pub fn write_transaction<T, F>(&self, f: F) -> Result<T, LmdbError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>) -> Result<T, LmdbError>,
    {
        self.write_once(f, &mut false)
    }

    /// Like [`Self::write_transaction`], but `f` may run twice: if the map is
    /// full and [`Self::when_full`] is set, the transaction is aborted, that
    /// function runs, and then `f` runs once more in a new transaction.
    ///
    /// `Fn` lets no closure compile that changes a variable outside: return
    /// what `f` finds out. An effect that the compiler cannot see, as a message
    /// or a `Cell`, must bear a second run too.
    pub fn write_transaction_with_retry<T, F>(&self, f: F) -> Result<T, LmdbError>
    where
        F: Fn(&mut LmdbMultiDbWriteTxn<'_>) -> Result<T, LmdbError>,
    {
        let mut broken = false;
        let result = self.write_once(&f, &mut broken);
        if broken && self.when_full.run(self) {
            return self.write_once(&f, &mut broken);
        }
        result
    }

    /// `broken` tells whether LMDB gave the transaction up, as it does when it
    /// finds no page, whatever `f` made of that error.
    fn write_once<T>(
        &self,
        f: impl FnOnce(&mut LmdbMultiDbWriteTxn<'_>) -> Result<T, LmdbError>,
        broken: &mut bool,
    ) -> Result<T, LmdbError> {
        let wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} multi-db write txn", self.label),
            source,
        })?;
        let mut txn = LmdbMultiDbWriteTxn {
            env_path: self.env.path(),
            label: self.label.as_str(),
            dbs: &self.dbs,
            wtxn,
        };
        let out = f(&mut txn).inspect_err(|_| *broken = txn.is_broken())?;
        txn.wtxn.commit().map_err(|source| {
            *broken = matches!(
                source,
                heed::Error::Mdb(heed::MdbError::MapFull | heed::MdbError::BadTxn)
            );
            LmdbError::Heed {
                context: format!("failed to commit {} multi-db write txn", self.label),
                source,
            }
        })?;
        Ok(out)
    }

    /// Atomically replaces explicitly named databases from a stable source snapshot.
    ///
    /// The source iterator is backed by one LMDB read transaction, so it keeps
    /// observing the same source rows even when the source database is also one
    /// of the destinations being cleared. Each row is passed directly to
    /// `apply_row`; source rows are never collected into an in-memory snapshot.
    /// Destination clears, row writes, and `finalize` all share one write
    /// transaction and are committed together. Any iterator or callback error
    /// aborts the complete replacement.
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
        for destination_db_name in destination_db_names {
            self.db(destination_db_name)?;
        }

        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to open {} snapshot-source read txn db={source_db_name}",
                self.label
            ),
            source,
        })?;
        let source_rows = source_db.iter(&rtxn).map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to iterate {} snapshot source db={source_db_name}",
                self.label
            ),
            source,
        })?;
        let wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} snapshot-install write txn", self.label),
            source,
        })?;
        let mut txn = LmdbMultiDbWriteTxn {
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
                        "failed clearing {} snapshot destination db={destination_db_name}",
                        self.label
                    ),
                    source,
                })?;
        }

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

/// Read-only transaction handed to [`LmdbMultiDbStore::read_transaction`], or
/// borrowed from a [`LmdbMultiDbReadView`].
pub struct LmdbMultiDbReadTxn<'a> {
    label: &'a str,
    dbs: &'a HashMap<String, heed::Database<Bytes, Bytes>>,
    rtxn: &'a heed::RoTxn<'a, heed::WithoutTls>,
}

impl LmdbMultiDbReadTxn<'_> {
    /// Returns bytes borrowed from this snapshot, without copying them.
    pub fn get_borrowed(&self, db_name: &str, key: &[u8]) -> Result<Option<&[u8]>, LmdbError> {
        self.db(db_name)?
            .get(self.rtxn, key)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed reading {} db={db_name} key={}",
                    self.label,
                    key_for_log(key)
                ),
                source,
            })
    }

    /// Walks a prefix in key order from the inclusive `start_key` (clamped to
    /// the prefix). The callback can stop normally with `ControlFlow::Break`;
    /// errors propagate unchanged. Lookups through `self` during the callback
    /// see the same snapshot. Copy only the bounded rows the caller needs.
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
        let range = (
            Bound::Included(start_key.max(prefix)),
            Bound::<&[u8]>::Unbounded,
        );
        let iter = db
            .range(self.rtxn, &range)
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

    pub fn get(&self, db_name: &str, key: &[u8]) -> Result<Option<Vec<u8>>, LmdbError> {
        let db = self.db(db_name)?;
        db.get(self.rtxn, key)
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

    /// Visits rows in lexicographic key order, starting at the inclusive
    /// `start_key`, while restricting the walk to `prefix`. Keys and values
    /// are borrowed from the snapshot; a callback error stops the walk and is
    /// returned unchanged.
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
        let effective_start: &[u8] = if start_key > prefix {
            start_key
        } else {
            prefix
        };
        let range: (Bound<&[u8]>, Bound<&[u8]>) =
            (Bound::Included(effective_start), Bound::Unbounded);
        let iter = db
            .range(self.rtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to range-walk {} db={db_name} start={}",
                    self.label,
                    key_for_log(effective_start)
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

    fn db(&self, db_name: &str) -> Result<heed::Database<Bytes, Bytes>, LmdbError> {
        self.dbs
            .get(db_name)
            .copied()
            .ok_or_else(|| LmdbError::InvalidKey(format!("unknown {} db {db_name}", self.label)))
    }
}

pub struct LmdbMultiDbWriteTxn<'a> {
    env_path: &'a Path,
    label: &'a str,
    dbs: &'a HashMap<String, heed::Database<Bytes, Bytes>>,
    wtxn: heed::RwTxn<'a>,
}

impl<'env> LmdbMultiDbWriteTxn<'env> {
    fn is_broken(&self) -> bool {
        let get = |db: &heed::Database<Bytes, Bytes>| db.get(&self.wtxn, b"any");
        let error = self.dbs.values().next().and_then(|db| get(db).err());
        matches!(error, Some(heed::Error::Mdb(heed::MdbError::BadTxn)))
    }

    /// Borrow the current write transaction for domain code that uses heed.
    /// The enclosing multi-database operation owns commit and rollback.
    /// Returns None if the domain belongs to a different environment.
    pub fn write_txn_for(
        &mut self,
        env: &heed::Env<heed::WithoutTls>,
    ) -> Option<&mut heed::RwTxn<'env>> {
        (self.env_path == env.path()).then_some(&mut self.wtxn)
    }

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

    /// Visits rows in lexicographic key order, starting at the inclusive
    /// `start_key`, while restricting the walk to `prefix`.
    ///
    /// The iterator is scoped to this write transaction and is not exposed to
    /// callers. The walk is read-only; a callback error is returned so the
    /// enclosing write transaction can abort atomically.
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
        let effective_start: &[u8] = if start_key > prefix {
            start_key
        } else {
            prefix
        };
        let range: (Bound<&[u8]>, Bound<&[u8]>) =
            (Bound::Included(effective_start), Bound::Unbounded);
        let iter = db
            .range(&self.wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to range-walk {} db={db_name} start={}",
                    self.label,
                    key_for_log(effective_start)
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

    /// Deletes every row whose key starts with `prefix` in this transaction.
    /// Returns the number of rows removed. Keys are collected before deletion
    /// because LMDB does not permit mutating a database while its iterator is
    /// borrowed. No transaction is opened or committed here.
    pub fn delete_prefix(&mut self, db_name: &str, prefix: &[u8]) -> Result<usize, LmdbError> {
        let mut keys = Vec::new();
        self.walk_prefix(db_name, prefix, prefix, |key, _| {
            keys.push(key.to_vec());
            Ok(())
        })?;

        let db = self.db(db_name)?;
        let mut deleted = 0usize;
        for key in keys {
            let removed = db
                .delete(&mut self.wtxn, key.as_slice())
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
        Ok(deleted)
    }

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

#[derive(Clone)]
pub struct LmdbTimeseriesStore {
    env: heed::Env,
    db: heed::Database<Bytes, Bytes>,
    label: String,
    rotation_policy: RotationPolicy,
}

impl std::fmt::Debug for LmdbTimeseriesStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LmdbTimeseriesStore")
            .field("label", &self.label)
            .field("rotation_policy", &self.rotation_policy)
            .finish()
    }
}

impl LmdbTimeseriesStore {
    #[cfg(feature = "migrations")]
    pub fn env(&self) -> &heed::Env {
        &self.env
    }

    pub fn open(
        root: &Path,
        config: StoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let label = label.into();
        std::fs::create_dir_all(root).map_err(|source| LmdbError::Io {
            context: format!("failed to create {label} dir {}", root.display()),
            source,
        })?;

        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new();
            opts.map_size(config.map_size_bytes)
                .max_dbs(config.max_dbs)
                .max_readers(config.max_readers);
            // Skip per-commit fsync. Durability is provided by cluster
            // replication; a node that crashes resyncs from peers on restart.
            // OS writeback flushes dirty pages within ~30s regardless.
            opts.flags(heed::EnvFlags::NO_SYNC);
            opts.open(root)
        }
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to open {label} env {}", root.display()),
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
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed to commit {label} db init"),
            source,
        })?;

        Ok(Self {
            env,
            db,
            label,
            rotation_policy: config.rotation_policy,
        })
    }

    pub fn replace_history<'a, I>(&self, series_key: &str, samples: I) -> Result<(), LmdbError>
    where
        I: IntoIterator<Item = (u64, &'a [u8])>,
    {
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        let keys = list_series_keys(&self.db, &wtxn, series_key, self.label.as_str())?;
        for key in keys {
            self.db
                .delete(&mut wtxn, key.as_slice())
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed deleting {} key {}",
                        self.label,
                        key_for_log(key.as_slice())
                    ),
                    source,
                })?;
        }

        for (ts, value) in samples {
            let key = encode_key(series_key, ts);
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
        }

        apply_rotation_policy(
            series_key,
            self.rotation_policy,
            &self.db,
            &mut wtxn,
            self.label.as_str(),
        )?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} history replace for series_key={series_key}",
                self.label
            ),
            source,
        })?;
        Ok(())
    }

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
        let key = encode_key(series_key, timestamp_ms);
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        if let Some(existing) =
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
        {
            validate_existing(existing)?;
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

        apply_rotation_policy(
            series_key,
            self.rotation_policy,
            &self.db,
            &mut wtxn,
            self.label.as_str(),
        )?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} upsert for series_key={series_key} ts={timestamp_ms}",
                self.label
            ),
            source,
        })?;
        Ok(())
    }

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

    pub fn upsert_batch_refs<F>(
        &self,
        series_key: &str,
        samples: &[(u64, &[u8])],
        mut validate_existing: F,
    ) -> Result<(), LmdbError>
    where
        F: FnMut(u64, &[u8], &[u8]) -> Result<(), LmdbError>,
    {
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        for (timestamp_ms, value) in samples {
            let key = encode_key(series_key, *timestamp_ms);
            if let Some(existing) =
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
            {
                validate_existing(*timestamp_ms, existing, value)?;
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
        }

        apply_rotation_policy(
            series_key,
            self.rotation_policy,
            &self.db,
            &mut wtxn,
            self.label.as_str(),
        )?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} batch upsert for series_key={series_key}",
                self.label
            ),
            source,
        })?;
        Ok(())
    }

    pub fn delete_range<R>(&self, series_key: &str, range: R) -> Result<(), LmdbError>
    where
        R: RangeBounds<u64>,
    {
        let mut wtxn = self.env.write_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} write txn", self.label),
            source,
        })?;

        let prefix = series_prefix(series_key);
        let mut keys = Vec::new();
        let iter = self
            .db
            .prefix_iter(&wtxn, prefix.as_slice())
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to scan {} rows for range delete series_key={series_key}",
                    self.label
                ),
                source,
            })?;
        for row in iter {
            let (key, _) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} range-delete row", self.label),
                source,
            })?;
            let Some(ts) = parse_timestamp_from_key(key, series_key)? else {
                continue;
            };
            if range_contains(&range, ts) {
                keys.push(key.to_vec());
            }
        }

        for key in keys {
            self.db
                .delete(&mut wtxn, key.as_slice())
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed deleting {} key {}",
                        self.label,
                        key_for_log(key.as_slice())
                    ),
                    source,
                })?;
        }

        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} range delete for series_key={series_key}",
                self.label
            ),
            source,
        })?;
        Ok(())
    }

    pub fn load_from(
        &self,
        series_key: &str,
        start_ms: u64,
    ) -> Result<Vec<(u64, Vec<u8>)>, LmdbError> {
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} read txn", self.label),
            source,
        })?;
        let mut out = Vec::new();
        let prefix = series_prefix(series_key);
        let iter = self
            .db
            .prefix_iter(&rtxn, prefix.as_slice())
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to iterate {} rows for series_key={series_key}",
                    self.label
                ),
                source,
            })?;
        for row in iter {
            let (key, raw) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} row", self.label),
                source,
            })?;
            let Some(ts) = parse_timestamp_from_key(key, series_key)? else {
                continue;
            };
            if ts >= start_ms {
                out.push((ts, raw.to_vec()));
            }
        }
        Ok(out)
    }

    /// Bounded scan: returns up to `limit` samples with `timestamp_ms >= start_ms`,
    /// in ascending timestamp order. Allocates O(limit) — safe to call from the
    /// auth prune sweep at any cadence without loading the full series.
    ///
    /// Uses a prefix-range iterator + early break; cost is O(limit) plus the
    /// O(log N) seek to the prefix root. Reads only — no writer-mutex impact.
    pub fn load_from_with_limit(
        &self,
        series_key: &str,
        start_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>, LmdbError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rtxn = self.env.read_txn().map_err(|source| LmdbError::Heed {
            context: format!("failed to open {} read txn", self.label),
            source,
        })?;
        let mut out = Vec::with_capacity(limit.min(1024));
        // Seek directly to start_ms rather than scanning from the series prefix:
        // keys are encoded in timestamp order, so starting at
        // encode_key(series_key, start_ms) skips all earlier entries in O(log N).
        let start_key = encode_key(series_key, start_ms);
        // Upper bound: series_prefix with the high byte of the final separator
        // incremented so the range covers all timestamps in this series.
        let mut end_prefix = series_prefix(series_key);
        // Increment the last byte of the prefix to form the exclusive upper bound.
        if let Some(last) = end_prefix.last_mut() {
            *last = last.saturating_add(1);
        }
        let range = (
            std::ops::Bound::Included(start_key.as_slice()),
            std::ops::Bound::Excluded(end_prefix.as_slice()),
        );
        let iter = self
            .db
            .range(&rtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed to range-iterate {} rows for series_key={series_key}",
                    self.label
                ),
                source,
            })?;
        for row in iter {
            if out.len() >= limit {
                break;
            }
            let (key, raw) = row.map_err(|source| LmdbError::Heed {
                context: format!("failed reading {} row", self.label),
                source,
            })?;
            let Some(ts) = parse_timestamp_from_key(key, series_key)? else {
                continue;
            };
            out.push((ts, raw.to_vec()));
        }
        Ok(out)
    }

    /// Bulk delete by exact timestamps in a single write txn. Each delete is
    /// an O(log N) B+ tree lookup, so total cost is O(M log N) for a batch of
    /// M timestamps — much cheaper than `delete_range`'s O(N) prefix scan.
    ///
    /// Returns the count of entries actually removed (timestamps that weren't
    /// present are silently skipped).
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
        let mut deleted = 0usize;
        for &ts in timestamps {
            let key = encode_key(series_key, ts);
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
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!(
                "failed to commit {} bulk-delete for series_key={series_key}",
                self.label
            ),
            source,
        })?;
        Ok(deleted)
    }
}

fn range_contains<R: RangeBounds<u64>>(range: &R, value: u64) -> bool {
    let after_start = match range.start_bound() {
        Bound::Included(start) => value >= *start,
        Bound::Excluded(start) => value > *start,
        Bound::Unbounded => true,
    };
    let before_end = match range.end_bound() {
        Bound::Included(end) => value <= *end,
        Bound::Excluded(end) => value < *end,
        Bound::Unbounded => true,
    };
    after_start && before_end
}

pub fn resolve_data_dir(default_root: &Path, env_var: &str) -> PathBuf {
    std::env::var(env_var)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| default_root.to_path_buf())
}

#[cfg(feature = "binary-keys")]
const KEY_SEPARATOR_BYTE: u8 = b'|';
#[cfg(not(feature = "binary-keys"))]
const KEY_SEPARATOR_BYTE: u8 = b':';

fn encode_key(series_key: &str, timestamp_ms: u64) -> Vec<u8> {
    #[cfg(feature = "binary-keys")]
    {
        let mut out = Vec::with_capacity(series_key.len() + 1 + 8);
        out.extend_from_slice(series_key.as_bytes());
        out.push(KEY_SEPARATOR_BYTE);
        out.extend_from_slice(&timestamp_ms.to_be_bytes());
        out
    }
    #[cfg(not(feature = "binary-keys"))]
    {
        format!("{series_key}:{timestamp_ms:020}").into_bytes()
    }
}

fn series_prefix(series_key: &str) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(series_key.len() + 1);
    prefix.extend_from_slice(series_key.as_bytes());
    prefix.push(KEY_SEPARATOR_BYTE);
    prefix
}

fn list_series_keys(
    db: &heed::Database<Bytes, Bytes>,
    txn: &heed::RwTxn<'_>,
    series_key: &str,
    label: &str,
) -> Result<Vec<Vec<u8>>, LmdbError> {
    let prefix = series_prefix(series_key);
    let mut out = Vec::new();
    let iter = db
        .prefix_iter(txn, prefix.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to list {label} keys for series_key={series_key}"),
            source,
        })?;
    for row in iter {
        let (key, _) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} key row"),
            source,
        })?;
        if parse_timestamp_from_key(key, series_key)?.is_some() {
            out.push(key.to_vec());
        }
    }
    Ok(out)
}

fn apply_rotation_policy(
    series_key: &str,
    policy: RotationPolicy,
    db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
) -> Result<(), LmdbError> {
    match policy {
        RotationPolicy::Forever => Ok(()),
        RotationPolicy::Circular { max_count } => {
            trim_to_max_count(series_key, max_count, db, wtxn, label)
        }
        RotationPolicy::MaxAgeMs { max_age_ms } => {
            trim_to_max_age(series_key, max_age_ms, db, wtxn, label)
        }
    }
}

fn trim_to_max_count(
    series_key: &str,
    max_count: usize,
    db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
) -> Result<(), LmdbError> {
    let prefix = series_prefix(series_key);
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let iter = db
        .prefix_iter(wtxn, prefix.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to scan {label} rows for trim series_key={series_key}"),
            source,
        })?;
    for row in iter {
        let (key, _) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} trim row"),
            source,
        })?;
        if parse_timestamp_from_key(key, series_key)?.is_some() {
            keys.push(key.to_vec());
        }
    }
    if keys.len() <= max_count {
        return Ok(());
    }
    let trim_count = keys.len().saturating_sub(max_count);
    for key in keys.into_iter().take(trim_count) {
        db.delete(wtxn, key.as_slice())
            .map_err(|source| LmdbError::Heed {
                context: format!(
                    "failed deleting trimmed {label} key {}",
                    key_for_log(key.as_slice())
                ),
                source,
            })?;
    }
    Ok(())
}

fn trim_to_max_age(
    series_key: &str,
    max_age_ms: u64,
    db: &heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    label: &str,
) -> Result<(), LmdbError> {
    let prefix = series_prefix(series_key);
    let mut keys_with_ts: Vec<(Vec<u8>, u64)> = Vec::new();
    let mut newest_ts = None::<u64>;
    let iter = db
        .prefix_iter(wtxn, prefix.as_slice())
        .map_err(|source| LmdbError::Heed {
            context: format!("failed to scan {label} rows for age trim series_key={series_key}"),
            source,
        })?;
    for row in iter {
        let (key, _) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {label} age trim row"),
            source,
        })?;
        let Some(ts) = parse_timestamp_from_key(key, series_key)? else {
            continue;
        };
        newest_ts = Some(newest_ts.map_or(ts, |cur| cur.max(ts)));
        keys_with_ts.push((key.to_vec(), ts));
    }

    let Some(latest) = newest_ts else {
        return Ok(());
    };
    let cutoff = latest.saturating_sub(max_age_ms);
    for (key, ts) in keys_with_ts {
        if ts < cutoff {
            db.delete(wtxn, key.as_slice())
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed deleting age-trimmed {label} key {}",
                        key_for_log(key.as_slice())
                    ),
                    source,
                })?;
        }
    }
    Ok(())
}

fn parse_timestamp_from_key(key: &[u8], series_key: &str) -> Result<Option<u64>, LmdbError> {
    #[cfg(feature = "binary-keys")]
    {
        let prefix = series_prefix(series_key);
        if !key.starts_with(prefix.as_slice()) {
            return Ok(None);
        }
        if key.len() != prefix.len() + 8 {
            return Ok(None);
        }
        let mut ts_bytes = [0_u8; 8];
        ts_bytes.copy_from_slice(&key[prefix.len()..]);
        Ok(Some(u64::from_be_bytes(ts_bytes)))
    }
    #[cfg(not(feature = "binary-keys"))]
    {
        let prefix = series_prefix(series_key);
        if !key.starts_with(prefix.as_slice()) {
            return Ok(None);
        }
        if key.len() != prefix.len() + 20 {
            return Ok(None);
        }
        let ts = std::str::from_utf8(&key[prefix.len()..])
            .map_err(|err| LmdbError::InvalidKey(format!("invalid utf8 timeseries key: {err}")))?;
        ts.parse::<u64>().map(Some).map_err(|err| {
            LmdbError::InvalidKey(format!(
                "invalid timeseries key timestamp {}: {err}",
                key_for_log(key)
            ))
        })
    }
}

fn key_for_log(key: &[u8]) -> String {
    if let Ok(as_utf8) = std::str::from_utf8(key) {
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

#[cfg(all(test, feature = "binary-keys"))]
mod tests {
    use super::*;

    #[cfg(feature = "binary-keys")]
    #[test]
    fn binary_key_roundtrip_timestamp_parse() {
        let key = encode_key("BTCUSDT", 1_234_567_890_u64);
        let ts = parse_timestamp_from_key(key.as_slice(), "BTCUSDT")
            .expect("parse ts")
            .expect("matching key");
        assert_eq!(ts, 1_234_567_890_u64);
    }

    #[cfg(feature = "binary-keys")]
    #[test]
    fn binary_key_parse_rejects_invalid_prefix() {
        let key = encode_key("ETHUSDT", 42);
        let parsed = parse_timestamp_from_key(key.as_slice(), "BTCUSDT").expect("parse mismatch");
        assert_eq!(parsed, None);
    }

    #[cfg(feature = "binary-keys")]
    #[test]
    fn binary_key_parse_rejects_invalid_length() {
        let malformed = b"BTCUSDT|short".to_vec();
        let parsed = parse_timestamp_from_key(malformed.as_slice(), "BTCUSDT")
            .expect("parse malformed length");
        assert_eq!(parsed, None);
    }
}
