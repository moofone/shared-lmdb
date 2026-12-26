//! Crash-safe LMDB-persisted replication adapter built on [`LmdbMultiDbStore`].
//!
//! [`ReplicatedLmdbStore`] stores replication fencing epochs, watermarks, sticky
//! readiness tags, compaction boundaries, staged two-phase proposals, and
//! committed log records in two reserved internal LMDB databases:
//! - [`REPL_META_DB_NAME`] (`__shared_lmdb_repl_meta`)
//! - [`REPL_LOG_DB_NAME`] (`__shared_lmdb_repl_log`)
//!
//! Because both databases live inside the same LMDB environment as user domain
//! databases, every commit shares a single atomic LMDB write transaction with
//! domain mutations, rolling back cleanly on domain errors, panics, or
//! `MDB_MAP_FULL`. Under non-`Sync` durability modes (including the default
//! [`DurabilityMode::NoSync`]), [`ReplicatedLmdbStore`] calls `force_sync()`
//! before returning fencing handles, passive acknowledgements, or active commit
//! confirmations.
//!
//! During two-phase replication on a passive replica, [`ReplicatedLmdbStore::stage_prepared_atomic`]
//! records **only** the uncommitted proposal in [`REPL_META_DB_NAME`] without
//! mutating domain databases or advancing watermarks. Domain mutations are
//! applied atomically only when [`ReplicatedLmdbStore::confirm_staged_committed_atomic`]
//! verifies the quorum [`CommitProof`].
//!
//! All domain-callback write paths snapshot and verify both internal databases
//! (`REPL_META_DB_NAME` via a full streaming BLAKE3 digest and `REPL_LOG_DB_NAME`
//! via `DatabaseStat`, head/tail digests, plus a full BLAKE3 digest when the log
//! has `<= 4096` entries) before committing, rolling back atomically if a domain
//! callback mutates internal replication state through [`LmdbMultiDbWriteTxn::write_txn_for`].
//! On logs exceeding 4,096 entries, write-path log checks remain strictly
//! `O(log N)` while any crafted same-length interior log corruption is still
//! rejected on read/fetch via per-record BLAKE3 frame digests and hash chaining.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::Path;

use heed::types::{Bytes, DecodeIgnore};
use thiserror::Error;

use crate::replication::{
    ActiveReplicatorState, ClusterMembership, CommitProof, CommittedBatch, CommittedRecord,
    DEFAULT_MAX_FETCH_BATCH_BYTES, DurabilityPolicy, FetchOutcome, FetchStart, InFlightCommitGuard,
    LeaderEpoch, LogHash, LogIndex, PassiveReplicaState, PreparedRecord, RecordFields, ReplicaAck,
    ReplicaId, ReplicaReadiness, ReplicationError, ReplicationTransport, SyncWatermark,
    ValidatedBatch, is_passive_apply_eligible, merge_commit_proof_acks, next_fresh_index,
    resolve_fetch_start, same_record_identity, validate_commit_proof,
    validate_commit_proof_with_policy, validate_committed_batch,
    validate_committed_batch_with_membership, validate_fetch_next_link, validate_fetch_watermark,
    validate_membership_durability, validate_record_hash, validate_record_link,
    validate_snapshot_watermark, validate_watermark_invariants,
};
use crate::{
    ByteCursor, DurabilityMode, LmdbError, LmdbMultiDbReadTxn, LmdbMultiDbStore,
    LmdbMultiDbWriteTxn, MultiDbStoreConfig, RangeDeleteAction, delete_range_in_db,
};

/// Reserved internal LMDB database holding persisted replication metadata and
/// staged two-phase proposals.
pub const REPL_META_DB_NAME: &str = "__shared_lmdb_repl_meta";

/// Reserved internal LMDB database holding canonically encoded committed log
/// records keyed by big-endian 8-byte [`LogIndex`].
pub const REPL_LOG_DB_NAME: &str = "__shared_lmdb_repl_log";

const META_KEY_HIGHEST_FENCED_EPOCH: &[u8] = b"highest_fenced_epoch";
const META_KEY_WATERMARK: &[u8] = b"watermark";
const META_KEY_READINESS: &[u8] = b"readiness";
const META_KEY_MIN_RETAINED_INDEX: &[u8] = b"min_retained_index";
const META_PREFIX_STAGED: &[u8] = b"staged:";
const META_PREFIX_STAGED_UPPER: &[u8] = b"staged;";
const META_PREFIX_DISCARDED: &[u8] = b"discarded:";
const META_PREFIX_DISCARDED_UPPER: &[u8] = b"discarded;";

const MAGIC_EPOCH: [u8; 4] = *b"RLEP";
const MAGIC_WATERMARK: [u8; 4] = *b"RLWM";
const MAGIC_READINESS: [u8; 4] = *b"RLRD";
const MAGIC_MIN_RETAINED: [u8; 4] = *b"RLMR";
const MAGIC_COMMITTED: [u8; 4] = *b"RLCR";
const MAGIC_PREPARED: [u8; 4] = *b"RLPR";
const MAGIC_DISCARDED: [u8; 4] = *b"RLDS";

const FORMAT_VERSION: u8 = 1;
const FRAME_HEADER_LEN: usize = 5; // 4-byte magic + 1-byte version
const FRAME_HASH_LEN: usize = 32; // trailing BLAKE3 digest
const RECORD_HEADER_BODY_LEN: usize = 8 + 8 + 32 + 32 + 2 + 4;
const PROOF_HEADER_BODY_LEN: usize = 8 + 8 + 32 + 2 + 2;

/// Sticky node readiness state persisted in [`REPL_META_DB_NAME`].
///
/// Terminal/error states ([`Self::Diverged`] and
/// [`Self::OperatorRecoveryRequired`]) survive process restarts so a corrupted
/// or diverged replica cannot silently resume serving reads or accepting writes
/// after reboot.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum PersistedReadiness {
    /// Normal operational state; live readiness is governed by the in-memory state machine.
    #[default]
    Normal = 0,
    /// Replica lineage diverged from the committed log (sticky across restarts).
    Diverged = 1,
    /// Replica encountered an inconsistent apply state requiring operator recovery
    /// (sticky across restarts).
    OperatorRecoveryRequired = 2,
}

impl PersistedReadiness {
    fn from_tag(tag: u8) -> Result<Self, LmdbError> {
        match tag {
            0 => Ok(Self::Normal),
            1 => Ok(Self::Diverged),
            2 => Ok(Self::OperatorRecoveryRequired),
            _ => Err(LmdbError::Validation(format!(
                "corrupt persisted replication readiness tag {tag}"
            ))),
        }
    }

    fn as_replica_readiness(self) -> Option<ReplicaReadiness> {
        match self {
            Self::Normal => None,
            Self::Diverged => Some(ReplicaReadiness::Diverged),
            Self::OperatorRecoveryRequired => Some(ReplicaReadiness::OperatorRecoveryRequired),
        }
    }
}

/// Snapshot of replication metadata persisted in [`REPL_META_DB_NAME`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PersistedReplicationMeta {
    /// Highest fencing epoch durably persisted by this node.
    pub highest_fenced_epoch: LeaderEpoch,
    /// Highest durably applied/committed watermark persisted by this node.
    pub watermark: SyncWatermark,
    /// Sticky readiness tag persisted across restarts.
    pub readiness: PersistedReadiness,
    /// Lower bound of retained log indices (records `< min_retained_index` were compacted).
    pub min_retained_index: LogIndex,
}

impl PersistedReplicationMeta {
    fn effective_epoch(self) -> LeaderEpoch {
        self.highest_fenced_epoch.max(self.watermark.leader_epoch)
    }
}

/// Errors returned by [`ReplicatedLmdbStore`] operations.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum ReplicationStoreError {
    /// Underlying LMDB storage or serialization/integrity error.
    #[error(transparent)]
    Lmdb(#[from] LmdbError),
    /// Replication protocol, validation, fencing, or durability policy error.
    #[error(transparent)]
    Replication(#[from] ReplicationError),
    /// The LMDB write transaction already committed, but the subsequent
    /// `force_sync()` barrier failed.
    ///
    /// In-memory replica state has been reconciled to `committed_watermark`
    /// (with passive readiness downgraded to [`ReplicaReadiness::Stale`]).
    #[error("force_sync failed after committing watermark {committed_watermark:?}: {source}")]
    SyncAfterCommit {
        /// Watermark already committed in LMDB.
        committed_watermark: SyncWatermark,
        /// Underlying sync error returned by LMDB.
        #[source]
        source: LmdbError,
    },
}

/// Crash-safe LMDB-persisted replication store wrapping [`LmdbMultiDbStore`].
#[derive(Clone)]
pub struct ReplicatedLmdbStore {
    store: LmdbMultiDbStore,
    meta_db: heed::Database<Bytes, Bytes>,
    log_db: heed::Database<Bytes, Bytes>,
}

impl std::fmt::Debug for ReplicatedLmdbStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicatedLmdbStore")
            .field("store", &self.store)
            .field("meta_db", &REPL_META_DB_NAME)
            .field("log_db", &REPL_LOG_DB_NAME)
            .finish()
    }
}

impl ReplicatedLmdbStore {
    /// Opens an [`LmdbMultiDbStore`] at `root` and initializes internal
    /// replication databases [`REPL_META_DB_NAME`] and [`REPL_LOG_DB_NAME`].
    pub fn open(
        root: &Path,
        config: MultiDbStoreConfig,
        label: impl Into<String>,
    ) -> Result<Self, LmdbError> {
        let store = LmdbMultiDbStore::open(root, config, label)?;
        Self::from_store(store)
    }

    /// Attaches replication metadata and log databases inside an already-open
    /// [`LmdbMultiDbStore`].
    ///
    /// Note: [`LmdbMultiDbStore::open`] reserves `INTERNAL_RESERVED_DBS` (`4`)
    /// extra database slots specifically for internal databases like these.
    pub fn from_store(store: LmdbMultiDbStore) -> Result<Self, LmdbError> {
        let env = store.env();
        let mut wtxn = env.write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open replication db-init write txn".to_string(),
            source,
        })?;
        let meta_db = env
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(REPL_META_DB_NAME))
            .map_err(|source| LmdbError::Heed {
                context: format!("failed to open internal db {REPL_META_DB_NAME}"),
                source,
            })?;
        let log_db = env
            .create_database::<Bytes, Bytes>(&mut wtxn, Some(REPL_LOG_DB_NAME))
            .map_err(|source| LmdbError::Heed {
                context: format!("failed to open internal db {REPL_LOG_DB_NAME}"),
                source,
            })?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit replication db init".to_string(),
            source,
        })?;

        Ok(Self {
            store,
            meta_db,
            log_db,
        })
    }

    /// Returns a shared reference to the underlying [`LmdbMultiDbStore`].
    ///
    /// **Warning:** Mutating domain databases directly (or reading without
    /// [`Self::ensure_read_eligible`]) bypasses replication logging, fencing,
    /// and sticky readiness invariants. Prefer [`Self::read`],
    /// [`Self::read_transaction`], [`Self::execute_active_write`], and
    /// [`Self::commit_prepared_atomic`].
    pub fn store(&self) -> &LmdbMultiDbStore {
        &self.store
    }

    /// Unwraps and returns the underlying [`LmdbMultiDbStore`].
    ///
    /// **Warning:** Mutating the unwrapped store directly bypasses replication
    /// logging, fencing, and sticky readiness invariants.
    pub fn into_store(self) -> LmdbMultiDbStore {
        self.store
    }

    /// Returns a shared reference to the underlying LMDB environment.
    ///
    /// **Warning:** Mutating domain or internal replication databases directly
    /// through this environment bypasses replication invariants and BLAKE3
    /// integrity guarantees.
    pub fn env(&self) -> &heed::Env<heed::WithoutTls> {
        self.store.env()
    }

    /// Reads a single key from `db_name` after verifying persisted readiness
    /// allows serving reads via [`Self::ensure_read_eligible`].
    ///
    /// Note: this only checks sticky persisted error states (`Diverged` and
    /// `OperatorRecoveryRequired`). Passive replicas serving reads should prefer
    /// [`Self::read_as_passive`] so live `NotReady` / `Stale` states are also
    /// rejected.
    pub fn read(
        &self,
        db_name: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ReplicationStoreError> {
        self.store.read_transaction_with(|rtxn, txn| {
            self.ensure_read_eligible_txn(rtxn)?;
            Ok(txn.get(db_name, key)?)
        })
    }

    /// Executes `f` inside a coherent read-only transaction after verifying
    /// persisted readiness allows serving reads via [`Self::ensure_read_eligible`].
    ///
    /// Note: this only checks sticky persisted error states (`Diverged` and
    /// `OperatorRecoveryRequired`). Passive replicas serving reads should prefer
    /// [`Self::read_transaction_as_passive`] so live `NotReady` / `Stale` states
    /// are also rejected.
    pub fn read_transaction<T, F>(&self, f: F) -> Result<T, ReplicationStoreError>
    where
        F: FnOnce(&LmdbMultiDbReadTxn<'_>) -> Result<T, LmdbError>,
    {
        self.store.read_transaction_with(|rtxn, txn| {
            self.ensure_read_eligible_txn(rtxn)?;
            Ok(f(txn)?)
        })
    }

    /// Reads a single key from `db_name` after verifying both persisted readiness
    /// and `passive`'s live state machine confirm
    /// [`ReplicaReadiness::FreshReadReplica`].
    pub fn read_as_passive(
        &self,
        passive: &PassiveReplicaState,
        db_name: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, ReplicationStoreError> {
        self.store.read_transaction_with(|rtxn, txn| {
            self.ensure_passive_read_eligible_txn(rtxn, passive)?;
            Ok(txn.get(db_name, key)?)
        })
    }

    /// Executes `f` inside a coherent read-only transaction after verifying both
    /// persisted readiness and `passive`'s live state machine confirm
    /// [`ReplicaReadiness::FreshReadReplica`].
    pub fn read_transaction_as_passive<T, F>(
        &self,
        passive: &PassiveReplicaState,
        f: F,
    ) -> Result<T, ReplicationStoreError>
    where
        F: FnOnce(&LmdbMultiDbReadTxn<'_>) -> Result<T, LmdbError>,
    {
        self.store.read_transaction_with(|rtxn, txn| {
            self.ensure_passive_read_eligible_txn(rtxn, passive)?;
            Ok(f(txn)?)
        })
    }

    fn ensure_read_eligible_txn(
        &self,
        rtxn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<(), ReplicationStoreError> {
        if let Some(readiness) = self.read_readiness(rtxn)?.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }
        Ok(())
    }

    fn resolve_passive_readiness_txn(
        &self,
        rtxn: &heed::RoTxn<'_, heed::WithoutTls>,
        passive: &PassiveReplicaState,
    ) -> Result<ReplicaReadiness, LmdbError> {
        let persisted = self.read_readiness(rtxn)?.as_replica_readiness();
        if persisted == Some(ReplicaReadiness::OperatorRecoveryRequired)
            || passive.readiness() == ReplicaReadiness::OperatorRecoveryRequired
        {
            return Ok(ReplicaReadiness::OperatorRecoveryRequired);
        }
        Ok(persisted.unwrap_or_else(|| passive.readiness()))
    }

    fn ensure_passive_read_eligible_txn(
        &self,
        rtxn: &heed::RoTxn<'_, heed::WithoutTls>,
        passive: &PassiveReplicaState,
    ) -> Result<(), ReplicationStoreError> {
        let readiness = self.resolve_passive_readiness_txn(rtxn, passive)?;
        if readiness != ReplicaReadiness::FreshReadReplica {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }
        let persisted_wm = self.read_watermark(rtxn)?;
        let passive_wm = passive.watermark();
        if persisted_wm != passive_wm {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: persisted_wm.committed_index,
                remote_index: passive_wm.committed_index,
            }
            .into());
        }
        Ok(())
    }

    /// Flushes committed LMDB pages to stable storage when the environment is
    /// not already configured with [`DurabilityMode::Sync`].
    pub fn sync_if_needed(&self) -> Result<(), LmdbError> {
        if self.store.durability() != DurabilityMode::Sync {
            self.store.force_sync()?;
        }
        Ok(())
    }

    /// Loads all persisted replication metadata inside one coherent read transaction.
    pub fn load_meta(&self) -> Result<PersistedReplicationMeta, LmdbError> {
        let rtxn = self.open_read_txn("failed to open replication meta read txn")?;
        self.read_meta(&rtxn)
    }

    /// Returns the highest durably persisted fencing epoch (verifying only its key).
    pub fn highest_fenced_epoch(&self) -> Result<LeaderEpoch, LmdbError> {
        let rtxn = self.open_read_txn("failed to open highest_fenced_epoch read txn")?;
        self.read_highest_fenced_epoch(&rtxn)
    }

    /// Returns the durably persisted replication watermark (verifying only its key).
    pub fn watermark(&self) -> Result<SyncWatermark, LmdbError> {
        let rtxn = self.open_read_txn("failed to open watermark read txn")?;
        self.read_watermark(&rtxn)
    }

    /// Returns the sticky persisted readiness state (verifying only its key).
    pub fn persisted_readiness(&self) -> Result<PersistedReadiness, LmdbError> {
        let rtxn = self.open_read_txn("failed to open readiness read txn")?;
        self.read_readiness(&rtxn)
    }

    /// Returns the minimum retained committed log index after compaction
    /// (verifying only its key).
    pub fn min_retained_index(&self) -> Result<LogIndex, LmdbError> {
        let rtxn = self.open_read_txn("failed to open min_retained_index read txn")?;
        self.read_min_retained_index(&rtxn)
    }

    /// Reads and integrity-verifies a single committed log record by `index`.
    pub fn read_log_record(&self, index: LogIndex) -> Result<Option<CommittedRecord>, LmdbError> {
        let rtxn = self.open_read_txn("failed to open replication log read txn")?;
        self.read_log_record_txn(&rtxn, index)
    }

    /// Reads and integrity-verifies a staged two-phase [`PreparedRecord`] by `index`.
    pub fn read_staged_prepared(
        &self,
        index: LogIndex,
    ) -> Result<Option<PreparedRecord>, LmdbError> {
        let rtxn = self.open_read_txn("failed to open staged proposal read txn")?;
        let key = staged_meta_key(index);
        match self
            .meta_db
            .get(&rtxn, &key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading staged proposal {index}"),
                source,
            })? {
            Some(raw) => Ok(Some(decode_prepared_record(raw, Some(index))?)),
            None => Ok(None),
        }
    }

    /// Returns all currently staged two-phase [`PreparedRecord`]s in ascending index order.
    pub fn list_staged_prepared(&self) -> Result<Vec<PreparedRecord>, LmdbError> {
        let rtxn = self.open_read_txn("failed to open staged proposal list read txn")?;
        let range = staged_prefix_range();
        let iter = self
            .meta_db
            .range(&rtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: "failed to iterate staged proposals".to_string(),
                source,
            })?;
        let mut out = Vec::new();
        for row in iter {
            let (key, val) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading staged proposal row".to_string(),
                source,
            })?;
            if !key.starts_with(META_PREFIX_STAGED) {
                break;
            }
            let expected_index = decode_staged_meta_key(key)?;
            out.push(decode_prepared_record(val, Some(expected_index))?);
        }
        Ok(out)
    }

    /// Computes effective passive readiness by overlaying any sticky persisted
    /// error state (`Diverged` / `OperatorRecoveryRequired`) onto `passive` and
    /// treating a [`ReplicaReadiness::FreshReadReplica`] whose watermark no
    /// longer matches the persisted watermark as [`ReplicaReadiness::Stale`].
    pub fn effective_passive_readiness(
        &self,
        passive: &PassiveReplicaState,
    ) -> Result<ReplicaReadiness, LmdbError> {
        let rtxn = self.open_read_txn("failed to open effective readiness read txn")?;
        let readiness = self.resolve_passive_readiness_txn(&rtxn, passive)?;
        if readiness == ReplicaReadiness::FreshReadReplica
            && self.read_watermark(&rtxn)? != passive.watermark()
        {
            return Ok(ReplicaReadiness::Stale);
        }
        Ok(readiness)
    }

    /// Returns an error if the store carries a sticky persisted readiness error
    /// (`Diverged` or `OperatorRecoveryRequired`) preventing normal read serving.
    pub fn ensure_read_eligible(&self) -> Result<(), ReplicationStoreError> {
        if let Some(readiness) = self.persisted_readiness()?.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }
        Ok(())
    }

    /// Reconstructs a [`PassiveReplicaState`] from persisted metadata, preserving
    /// sticky [`PersistedReadiness::Diverged`] and
    /// [`PersistedReadiness::OperatorRecoveryRequired`] across restarts.
    pub fn restore_passive_state(
        &self,
        replica_id: ReplicaId,
    ) -> Result<PassiveReplicaState, LmdbError> {
        let meta = self.load_meta()?;
        let mut state = PassiveReplicaState::new(replica_id, meta.watermark);
        match meta.readiness {
            PersistedReadiness::Normal => {}
            PersistedReadiness::Diverged => state.mark_diverged(),
            PersistedReadiness::OperatorRecoveryRequired => {
                state.mark_operator_recovery_required();
            }
        }
        Ok(state)
    }

    /// Durably marks this replica as [`PersistedReadiness::Diverged`] and syncs
    /// when `durability != DurabilityMode::Sync`.
    ///
    /// If `passive` is provided, its in-memory readiness is updated immediately
    /// after the LMDB write commits (even if the subsequent `force_sync()` fails).
    pub fn mark_diverged(
        &self,
        passive: Option<&mut PassiveReplicaState>,
    ) -> Result<(), LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open readiness write txn".to_string(),
            source,
        })?;
        if self.read_readiness(&wtxn)? == PersistedReadiness::OperatorRecoveryRequired {
            return Err(LmdbError::Validation(
                "cannot mark replica Diverged while persisted readiness is OperatorRecoveryRequired; run clear_persisted_readiness() first".to_string(),
            ));
        }
        if passive
            .as_ref()
            .is_some_and(|p| p.readiness() == ReplicaReadiness::OperatorRecoveryRequired)
        {
            return Err(LmdbError::Validation(
                "cannot mark replica Diverged while in-memory readiness is OperatorRecoveryRequired".to_string(),
            ));
        }
        self.write_readiness_rw(&mut wtxn, PersistedReadiness::Diverged)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit readiness update".to_string(),
            source,
        })?;
        if let Some(state) = passive {
            state.mark_diverged();
        }
        self.sync_if_needed()
    }

    /// Durably marks this replica as [`PersistedReadiness::OperatorRecoveryRequired`]
    /// and syncs when `durability != DurabilityMode::Sync`.
    ///
    /// If `passive` is provided, its in-memory readiness is updated immediately
    /// after the LMDB write commits (even if the subsequent `force_sync()` fails).
    pub fn mark_operator_recovery_required(
        &self,
        passive: Option<&mut PassiveReplicaState>,
    ) -> Result<(), LmdbError> {
        self.persist_readiness(PersistedReadiness::OperatorRecoveryRequired, || {
            if let Some(state) = passive {
                state.mark_operator_recovery_required();
            }
        })
    }

    /// Explicit operator action clearing a sticky persisted readiness error back
    /// to [`PersistedReadiness::Normal`].
    pub fn clear_persisted_readiness(&self) -> Result<(), LmdbError> {
        self.persist_readiness(PersistedReadiness::Normal, || {})
    }

    fn persist_readiness<AfterCommit: FnOnce()>(
        &self,
        readiness: PersistedReadiness,
        after_commit: AfterCommit,
    ) -> Result<(), LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open readiness write txn".to_string(),
            source,
        })?;
        self.write_readiness_rw(&mut wtxn, readiness)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit readiness update".to_string(),
            source,
        })?;
        after_commit();
        self.sync_if_needed()
    }

    /// Durably fences this node as an active writer for `new_epoch`.
    ///
    /// Fails closed with [`ReplicationError::PendingStagedProposals`] if any
    /// uncommitted staged two-phase proposals remain in [`REPL_META_DB_NAME`];
    /// callers must resolve them via [`Self::confirm_staged_committed_atomic`]
    /// or [`Self::discard_staged_from`] before promoting.
    ///
    /// Persists `highest_fenced_epoch = new_epoch` into [`REPL_META_DB_NAME`]
    /// and calls `force_sync()` (when `durability != DurabilityMode::Sync`)
    /// **before** returning the active handle.
    pub fn fence_active(
        &self,
        replica_id: ReplicaId,
        new_epoch: LeaderEpoch,
        durability_policy: DurabilityPolicy,
        membership: Option<ClusterMembership>,
    ) -> Result<ActiveReplicatorState, ReplicationStoreError> {
        validate_membership_durability(durability_policy, membership.as_ref())?;

        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open fence_active write txn".to_string(),
            source,
        })?;
        let meta = self.read_meta(&wtxn)?;
        if let Some(readiness) = meta.readiness.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }
        if let Some(first_index) = self.first_staged_index_txn(&wtxn)? {
            return Err(ReplicationError::PendingStagedProposals { first_index }.into());
        }
        let current_epoch = meta.effective_epoch();
        if new_epoch <= current_epoch {
            return Err(ReplicationError::StaleFence {
                current_epoch,
                requested_epoch: new_epoch,
            }
            .into());
        }
        if !meta.watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: meta.watermark.committed_index,
                applied_index: meta.watermark.applied_index,
            }
            .into());
        }
        if let Some(ref m) = membership {
            m.ensure_member(meta.watermark.committed_index, replica_id)?;
        }

        self.write_highest_fenced_epoch_rw(&mut wtxn, new_epoch)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit fence epoch update".to_string(),
            source,
        })?;

        // Fence MUST be durable before returning the active handle.
        self.sync_if_needed()?;

        let state = match membership {
            Some(m) => ActiveReplicatorState::fenced_with_membership(
                replica_id,
                new_epoch,
                meta.watermark,
                durability_policy,
                m,
            )?,
            None => ActiveReplicatorState::fenced(
                replica_id,
                new_epoch,
                meta.watermark,
                durability_policy,
            )?,
        };
        Ok(state)
    }

    /// Deletes all uncommitted staged proposals with `index >= min_index` in
    /// one atomic LMDB write transaction, recording per-index `(leader_epoch, record_hash)`
    /// tombstones so a passive cannot later acknowledge a conflicting proposal at
    /// the same `(leader_epoch, index)`, calls `sync_if_needed()`, and returns
    /// the number of deleted entries.
    pub fn discard_staged_from(&self, min_index: LogIndex) -> Result<usize, LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open discard_staged_from write txn".to_string(),
            source,
        })?;
        let discarded = self.tombstone_and_delete_staged_rw(&mut wtxn, min_index, 0)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit discard_staged_from".to_string(),
            source,
        })?;
        self.sync_if_needed()?;
        Ok(discarded)
    }

    /// Executes a single-transaction [`DurabilityPolicy::LocalOnly`] write:
    ///
    /// 1. Acquires an RAII [`InFlightCommitGuard`].
    /// 2. Calls non-mutating [`ActiveReplicatorState::prepare_payload`].
    /// 3. Runs `apply_domain`, appends the [`CommittedRecord`] to
    ///    [`REPL_LOG_DB_NAME`], and updates the persisted [`SyncWatermark`] in
    ///    **one atomic LMDB write transaction**.
    /// 4. Calls `force_sync()` when `durability != DurabilityMode::Sync`.
    /// 5. Updates `active`'s in-memory watermark (even if `force_sync()` returns
    ///    [`ReplicationStoreError::SyncAfterCommit`]).
    ///
    /// On domain error, panic, or `MDB_MAP_FULL`, domain databases, replication
    /// log/metadata, `active.watermark()`, and `in_flight_commits` all remain
    /// cleanly rolled back.
    pub fn execute_active_write<F>(
        &self,
        active: &mut ActiveReplicatorState,
        payload: Vec<u8>,
        apply_domain: F,
    ) -> Result<CommittedRecord, ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &PreparedRecord) -> Result<(), LmdbError>,
    {
        if active.durability_policy() != DurabilityPolicy::LocalOnly {
            return Err(ReplicationError::InvalidDurabilityPolicy {
                reason: "execute_active_write requires DurabilityPolicy::LocalOnly; use prepare_write + commit_prepared_atomic for RequirePassiveAcks",
            }
            .into());
        }
        let guard = active.begin_commit()?;
        let prepared = active.prepare_payload(payload)?;
        let proof =
            CommitProof::local_only(prepared.leader_epoch, prepared.index, prepared.record_hash);
        self.commit_prepared_with_guard_atomic(active, guard, prepared, proof, apply_domain)
    }

    /// Phase 1 of two-phase active replication: validates active readiness and
    /// computes a [`PreparedRecord`] **without mutating** `active` or LMDB.
    pub fn prepare_write(
        &self,
        active: &ActiveReplicatorState,
        payload: Vec<u8>,
    ) -> Result<PreparedRecord, ReplicationStoreError> {
        Ok(active.prepare_payload(payload)?)
    }

    /// Phase 2 of two-phase active replication: validates `prepared` and `proof`,
    /// atomically commits domain mutations + [`CommittedRecord`] + updated
    /// [`SyncWatermark`] in one LMDB write transaction, calls `force_sync()`
    /// when `durability != DurabilityMode::Sync`, and advances `active`.
    pub fn commit_prepared_atomic<F>(
        &self,
        active: &mut ActiveReplicatorState,
        prepared: PreparedRecord,
        proof: CommitProof,
        apply_domain: F,
    ) -> Result<CommittedRecord, ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &PreparedRecord) -> Result<(), LmdbError>,
    {
        let guard = active.begin_commit()?;
        self.commit_prepared_with_guard_atomic(active, guard, prepared, proof, apply_domain)
    }

    /// Phase 2 of two-phase active replication using a pre-acquired
    /// [`InFlightCommitGuard`], allowing commits admitted while
    /// [`ReplicaReadiness::ActiveWriter`] to complete cleanly after transitioning
    /// into draining or traffic-draining state.
    ///
    /// Returns [`ReplicationError::NotActiveWriter`] if `guard` does not belong
    /// to `active`.
    pub fn commit_prepared_with_guard_atomic<F>(
        &self,
        active: &mut ActiveReplicatorState,
        guard: InFlightCommitGuard,
        prepared: PreparedRecord,
        proof: CommitProof,
        apply_domain: F,
    ) -> Result<CommittedRecord, ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &PreparedRecord) -> Result<(), LmdbError>,
    {
        if !guard.belongs_to(active) {
            return Err(ReplicationError::NotActiveWriter.into());
        }
        let target_watermark = active.validate_finalize_prepared(&prepared, &proof)?;
        let encoded_record =
            encode_committed_frame(&RecordFields::from_prepared(&prepared), &proof)?;
        let log_key = prepared.index.to_be_bytes();
        let staged_key = staged_meta_key(prepared.index);
        let active_epoch = active.leader_epoch();
        let active_wm = active.watermark();

        self.run_repl_write_txn(
            |wtxn| {
                let meta = self.read_meta(wtxn)?;
                if let Some(readiness) = meta.readiness.as_replica_readiness() {
                    return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
                }
                let effective_epoch = meta.effective_epoch();
                if effective_epoch > active_epoch {
                    return Err(ReplicationError::StaleFence {
                        current_epoch: effective_epoch,
                        requested_epoch: active_epoch,
                    }
                    .into());
                }
                if meta.watermark != active_wm {
                    return Err(ReplicationError::WatermarkDiverged {
                        local_index: meta.watermark.committed_index,
                        remote_index: active_wm.committed_index,
                    }
                    .into());
                }
                self.check_record_against_staged_and_discarded_rw(
                    wtxn,
                    &RecordFields::from_prepared(&prepared),
                )?;
                Ok(())
            },
            |txn| apply_domain(txn, &prepared),
            |wtxn, pre_meta| {
                self.log_db
                    .put(wtxn, &log_key, &encoded_record)
                    .map_err(|source| LmdbError::Heed {
                        context: format!("failed writing committed log record {}", prepared.index),
                        source,
                    })?;
                let _ =
                    self.meta_db
                        .delete(wtxn, &staged_key)
                        .map_err(|source| LmdbError::Heed {
                            context: format!(
                                "failed removing staged key for index {}",
                                prepared.index
                            ),
                            source,
                        })?;
                self.clear_discarded_in_range_rw(wtxn, None, Some(prepared.index))?;
                self.bump_highest_fenced_epoch_rw(
                    wtxn,
                    pre_meta.highest_fenced_epoch,
                    target_watermark.leader_epoch,
                )?;
                self.write_watermark_rw(wtxn, target_watermark)
            },
        )?;

        self.sync_active_after_commit(active, target_watermark)?;
        active.set_watermark_after_commit(target_watermark);
        Ok(prepared.into_committed(proof))
    }

    /// Passive phase 1 of two-phase replication (stage-only): validates
    /// `prepared` (and optional `membership`), persists **only** the uncommitted
    /// proposal in [`REPL_META_DB_NAME`] under `staged:{index}`, calls
    /// `force_sync()` when `durability != DurabilityMode::Sync`, and returns a
    /// bound [`ReplicaAck`].
    ///
    /// Does **not** mutate user domain databases or advance either the persisted
    /// or in-memory watermark, eliminating uncommitted dirty reads. Re-staging
    /// an identical proposal is idempotent; a strictly higher `leader_epoch`
    /// may overwrite an uncommitted staged proposal at the same index so leader
    /// failover never wedges passives.
    pub fn stage_prepared_atomic(
        &self,
        passive: &PassiveReplicaState,
        prepared: &PreparedRecord,
        membership: Option<&ClusterMembership>,
    ) -> Result<ReplicaAck, ReplicationStoreError> {
        let ack = passive.validate_prepared(prepared, membership)?;
        let staged_key = staged_meta_key(prepared.index);
        let encoded_prepared = encode_prepared_record(prepared)?;

        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open stage_prepared write txn".to_string(),
            source,
        })?;
        let meta = self.read_meta(&wtxn)?;
        if let Some(readiness) = meta.readiness.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }
        if meta.watermark != passive.watermark() {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: meta.watermark.committed_index,
                remote_index: passive.watermark().committed_index,
            }
            .into());
        }
        let effective_epoch = meta.effective_epoch();
        if prepared.leader_epoch < effective_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: effective_epoch,
                actual: prepared.leader_epoch,
            }
            .into());
        }

        let target_highest_epoch = effective_epoch.max(prepared.leader_epoch);
        let needs_epoch_update = target_highest_epoch > meta.highest_fenced_epoch;
        let discarded_key = discarded_meta_key(prepared.index);
        let prepared_fields = RecordFields::from_prepared(prepared);
        let clear_discarded = match self.check_staged_proposal_txn(&wtxn, &prepared_fields, true)? {
            StagedProposalCheck::Identical => {
                if needs_epoch_update {
                    self.write_highest_fenced_epoch_rw(&mut wtxn, target_highest_epoch)?;
                    wtxn.commit().map_err(|source| LmdbError::Heed {
                        context: format!(
                            "failed committing promised epoch update for staged proposal {}",
                            prepared.index
                        ),
                        source,
                    })?;
                } else {
                    drop(wtxn);
                }
                self.sync_if_needed()?;
                return Ok(ack);
            }
            StagedProposalCheck::Supersedes => false,
            StagedProposalCheck::None => {
                self.check_discarded_tombstone_txn(&wtxn, &prepared_fields)?
            }
        };

        if needs_epoch_update {
            self.write_highest_fenced_epoch_rw(&mut wtxn, target_highest_epoch)?;
        }
        if clear_discarded {
            let _ = self
                .meta_db
                .delete(&mut wtxn, &discarded_key)
                .map_err(|source| LmdbError::Heed {
                    context: format!(
                        "failed clearing discarded stage tombstone {}",
                        prepared.index
                    ),
                    source,
                })?;
        }
        self.meta_db
            .put(&mut wtxn, &staged_key, &encoded_prepared)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed staging prepared record {}", prepared.index),
                source,
            })?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed committing staged proposal {}", prepared.index),
            source,
        })?;
        self.sync_if_needed()?;
        Ok(ack)
    }

    /// Passive phase 2 of two-phase replication: verifies `record` satisfies
    /// `durability_policy` (and optional `membership`) and matches the staged
    /// proposal, then inside **one atomic LMDB write transaction** applies
    /// `apply_domain`, writes `record` to [`REPL_LOG_DB_NAME`], deletes stale
    /// staged entries `<= record.index`, and advances the persisted
    /// [`SyncWatermark`].
    ///
    /// If `staged:{index}` is absent and [`REPL_LOG_DB_NAME`] already holds an
    /// identical record identity, idempotently merges any new `ack_replicas`
    /// from `record.proof` without re-running `apply_domain`.
    pub fn confirm_staged_committed_atomic<F>(
        &self,
        passive: &mut PassiveReplicaState,
        record: &CommittedRecord,
        durability_policy: DurabilityPolicy,
        membership: Option<&ClusterMembership>,
        apply_domain: F,
    ) -> Result<(), ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &CommittedRecord) -> Result<(), LmdbError>,
    {
        validate_record_hash(
            record.leader_epoch,
            record.index,
            record.previous_hash,
            record.record_hash,
            record.writer_replica_id,
            &record.payload,
        )?;
        validate_commit_proof_with_policy(
            &record.proof,
            record.leader_epoch,
            record.index,
            record.record_hash,
            record.writer_replica_id,
            durability_policy,
            membership,
        )?;

        let target_watermark = SyncWatermark {
            leader_epoch: record.leader_epoch,
            committed_index: record.index,
            applied_index: record.index,
            last_applied_hash: record.record_hash,
        };
        let staged_key = staged_meta_key(record.index);
        let log_key = record.index.to_be_bytes();
        let encoded_record =
            encode_committed_frame(&RecordFields::from_committed(record), &record.proof)?;
        let passive_readiness = passive.readiness();
        let passive_wm = passive.watermark();

        if !is_passive_apply_eligible(passive_readiness) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: passive_readiness,
            }
            .into());
        }

        let mut apply_domain = Some(apply_domain);
        let mut entered_apply = false;
        let mut applied_new = false;
        let mut needs_sync = false;
        let mut record_is_current_epoch = false;
        let mut meta_wm_after = SyncWatermark::default();

        let result = self
            .store
            .write_transaction_with_err::<(), ReplicationStoreError, _>(|txn| {
                let apply_ctx = {
                    let wtxn = self.borrow_wtxn(txn)?;
                    let meta = self.read_meta(wtxn)?;
                    meta_wm_after = meta.watermark;
                    if let Some(readiness) = meta.readiness.as_replica_readiness() {
                        return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
                    }
                    if meta.watermark != passive_wm {
                        return Err(ReplicationError::WatermarkDiverged {
                            local_index: meta.watermark.committed_index,
                            remote_index: passive_wm.committed_index,
                        }
                        .into());
                    }
                    let effective_epoch = meta.effective_epoch();
                    record_is_current_epoch = record.leader_epoch >= effective_epoch;
                    match self
                        .meta_db
                        .get(wtxn, &staged_key)
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed reading staged proposal {}", record.index),
                            source,
                        })? {
                        Some(raw) => {
                            if record.leader_epoch < effective_epoch {
                                return Err(ReplicationError::LeaderEpochRegression {
                                    previous: effective_epoch,
                                    actual: record.leader_epoch,
                                }
                                .into());
                            }
                            let staged = decode_prepared_record(raw, Some(record.index))?;
                            if !staged.matches_committed(record) {
                                return Err(ReplicationError::ConflictingRecord {
                                    index: record.index,
                                }
                                .into());
                            }
                            let expected_index = next_fresh_index(passive_wm)?;
                            validate_record_link(
                                record.leader_epoch,
                                record.index,
                                record.previous_hash,
                                record.record_hash,
                                record.writer_replica_id,
                                &record.payload,
                                expected_index,
                                passive_wm.leader_epoch,
                                passive_wm.last_applied_hash,
                            )?;
                            let pre_guard = self.capture_internal_db_guard(wtxn)?;
                            Some((meta, pre_guard))
                        }
                        None => {
                            needs_sync = self.confirm_idempotent_existing_rw(
                                wtxn,
                                meta,
                                effective_epoch,
                                record,
                                &log_key,
                                &encoded_record,
                            )?;
                            None
                        }
                    }
                };

                if let Some((pre_meta, pre_guard)) = apply_ctx {
                    entered_apply = true;
                    if let Some(f) = apply_domain.take() {
                        f(txn, record)?;
                    }
                    let wtxn = self.borrow_wtxn(txn)?;
                    let post_guard = self.capture_internal_db_guard(wtxn)?;
                    ensure_internal_dbs_unchanged(pre_guard, post_guard)?;
                    self.log_db
                        .put(wtxn, &log_key, &encoded_record)
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed promoting committed record {}", record.index),
                            source,
                        })?;
                    self.clear_staged_in_range_rw(wtxn, None, Some(record.index))?;
                    self.clear_discarded_in_range_rw(wtxn, None, Some(record.index))?;
                    self.bump_highest_fenced_epoch_rw(
                        wtxn,
                        pre_meta.highest_fenced_epoch,
                        target_watermark.leader_epoch,
                    )?;
                    self.write_watermark_rw(wtxn, target_watermark)?;
                    meta_wm_after = target_watermark;
                    applied_new = true;
                    needs_sync = true;
                }
                Ok(())
            });
        if let Err(err) = result {
            if entered_apply && passive.readiness() == ReplicaReadiness::FreshReadReplica {
                passive.commit_persisted_state(passive.watermark(), ReplicaReadiness::Stale);
            }
            return Err(err);
        }

        Self::reconcile_confirm_sync(
            passive,
            applied_new,
            needs_sync,
            record_is_current_epoch,
            target_watermark,
            meta_wm_after,
            || self.sync_if_needed(),
        )
    }

    fn confirm_idempotent_existing_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        meta: PersistedReplicationMeta,
        effective_epoch: LeaderEpoch,
        record: &CommittedRecord,
        log_key: &[u8; 8],
        encoded_record: &[u8],
    ) -> Result<bool, ReplicationStoreError> {
        let mut existing = self.read_log_record_txn(wtxn, record.index)?;
        if let Some(ref mut existing) = existing
            && same_record_identity(existing, record)
        {
            let mut mutated = false;
            let epoch_candidate = effective_epoch.max(record.leader_epoch);
            if epoch_candidate > meta.highest_fenced_epoch {
                self.write_highest_fenced_epoch_rw(wtxn, epoch_candidate)?;
                mutated = true;
            }
            if merge_commit_proof_acks(&mut existing.proof, &record.proof.ack_replicas)? {
                let owned;
                let bytes = if existing.proof.ack_replicas == record.proof.ack_replicas {
                    encoded_record
                } else {
                    owned = encode_committed_frame(
                        &RecordFields::from_committed(record),
                        &existing.proof,
                    )?;
                    &owned
                };
                self.log_db
                    .put(wtxn, log_key, bytes)
                    .map_err(|source| LmdbError::Heed {
                        context: format!(
                            "failed merging acks into committed record {}",
                            record.index
                        ),
                        source,
                    })?;
                mutated = true;
            }
            return Ok(mutated);
        }
        if record.leader_epoch < effective_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: effective_epoch,
                actual: record.leader_epoch,
            }
            .into());
        }
        if existing.is_some() {
            return Err(ReplicationError::ConflictingRecord {
                index: record.index,
            }
            .into());
        }
        if record.index < meta.min_retained_index && record.index <= meta.watermark.committed_index
        {
            return Err(LmdbError::Validation(format!(
                "cannot idempotently verify committed record {}: compacted below min_retained_index {}",
                record.index, meta.min_retained_index
            ))
            .into());
        }
        Err(LmdbError::Validation(format!(
            "no staged prepared record found for index {}",
            record.index
        ))
        .into())
    }

    fn reconcile_confirm_sync<F>(
        passive: &mut PassiveReplicaState,
        applied_new: bool,
        needs_sync: bool,
        record_is_current_epoch: bool,
        target_watermark: SyncWatermark,
        meta_wm_after: SyncWatermark,
        sync_fn: F,
    ) -> Result<(), ReplicationStoreError>
    where
        F: FnOnce() -> Result<(), LmdbError>,
    {
        if applied_new {
            Self::reconcile_passive_sync(passive, target_watermark, sync_fn())?;
            passive.commit_persisted_state(target_watermark, ReplicaReadiness::FreshReadReplica);
        } else if target_watermark == meta_wm_after
            && record_is_current_epoch
            && passive.watermark() == meta_wm_after
            && matches!(
                passive.readiness(),
                ReplicaReadiness::Stale | ReplicaReadiness::NotReady
            )
        {
            Self::reconcile_passive_sync(passive, meta_wm_after, sync_fn())?;
            passive.commit_persisted_state(meta_wm_after, ReplicaReadiness::FreshReadReplica);
        } else if needs_sync {
            if passive.watermark() == meta_wm_after {
                Self::reconcile_passive_sync(passive, meta_wm_after, sync_fn())?;
            } else {
                sync_fn().map_err(|source| ReplicationStoreError::SyncAfterCommit {
                    committed_watermark: meta_wm_after,
                    source,
                })?;
            }
        }
        Ok(())
    }

    /// Atomically applies a validated [`CommittedBatch`] to a passive replica:
    /// runs `apply_domain`, writes all [`CommittedRecord`]s to
    /// [`REPL_LOG_DB_NAME`], clears stale staged entries `<= target_watermark`,
    /// and advances the persisted [`SyncWatermark`] in one LMDB write transaction,
    /// calls `force_sync()` when `durability != DurabilityMode::Sync`, and updates
    /// `passive` to [`ReplicaReadiness::FreshReadReplica`].
    pub fn apply_committed_batch_atomic<F>(
        &self,
        passive: &mut PassiveReplicaState,
        batch: &CommittedBatch,
        durability_policy: DurabilityPolicy,
        membership: Option<&ClusterMembership>,
        apply_domain: F,
    ) -> Result<ValidatedBatch, ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &[CommittedRecord]) -> Result<(), LmdbError>,
    {
        if !is_passive_apply_eligible(passive.readiness()) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: passive.readiness(),
            }
            .into());
        }
        let plan = match membership {
            Some(m) => validate_committed_batch_with_membership(
                passive.watermark(),
                batch,
                durability_policy,
                m,
            )?,
            None => validate_committed_batch(passive.watermark(), batch, durability_policy)?,
        };
        let encoded_records = batch
            .records
            .iter()
            .map(|r| {
                Ok((
                    r.index,
                    encode_committed_frame(&RecordFields::from_committed(r), &r.proof)?,
                ))
            })
            .collect::<Result<Vec<_>, LmdbError>>()?;
        let passive_wm = passive.watermark();
        let first_epoch = batch.records.first().map(|r| r.leader_epoch);

        let mut entered_apply = false;
        let result = self.run_repl_write_txn(
            |wtxn| {
                let meta = self.read_meta(wtxn)?;
                if let Some(readiness) = meta.readiness.as_replica_readiness() {
                    return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
                }
                if meta.watermark != passive_wm {
                    return Err(ReplicationError::WatermarkDiverged {
                        local_index: meta.watermark.committed_index,
                        remote_index: passive_wm.committed_index,
                    }
                    .into());
                }
                let effective_epoch = meta.effective_epoch();
                if let Some(epoch) = first_epoch
                    && epoch < effective_epoch
                {
                    return Err(ReplicationError::LeaderEpochRegression {
                        previous: effective_epoch,
                        actual: epoch,
                    }
                    .into());
                }
                self.check_batch_against_staged_and_discarded(wtxn, &batch.records)?;
                Ok(())
            },
            |txn| {
                entered_apply = true;
                apply_domain(txn, &batch.records)
            },
            |wtxn, pre_meta| {
                for (index, encoded) in &encoded_records {
                    let log_key = index.to_be_bytes();
                    self.log_db
                        .put(wtxn, &log_key, encoded)
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed writing batch log record {index}"),
                            source,
                        })?;
                }
                self.clear_staged_in_range_rw(
                    wtxn,
                    None,
                    Some(plan.target_watermark.committed_index),
                )?;
                self.clear_discarded_in_range_rw(
                    wtxn,
                    None,
                    Some(plan.target_watermark.committed_index),
                )?;
                self.bump_highest_fenced_epoch_rw(
                    wtxn,
                    pre_meta.highest_fenced_epoch,
                    plan.target_watermark.leader_epoch,
                )?;
                self.write_watermark_rw(wtxn, plan.target_watermark)
            },
        );
        if let Err(err) = result {
            if entered_apply && passive.readiness() == ReplicaReadiness::FreshReadReplica {
                passive.commit_persisted_state(passive.watermark(), ReplicaReadiness::Stale);
            }
            return Err(err);
        }

        self.sync_passive_after_commit(passive, plan.target_watermark)?;
        passive.commit_persisted_state(plan.target_watermark, ReplicaReadiness::FreshReadReplica);
        Ok(plan)
    }

    /// Compacts committed log records with indices strictly below
    /// `min_retained_index` (clamped to `watermark.committed_index + 1`) in one
    /// atomic LMDB write transaction, returning the number of deleted entries.
    ///
    /// Fails closed when persisted readiness is not [`PersistedReadiness::Normal`]
    /// so compaction cannot destroy forensic logs on `Diverged` or
    /// `OperatorRecoveryRequired` nodes.
    pub fn trim_log_before(&self, min_retained_index: LogIndex) -> Result<usize, LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open trim_log_before write txn".to_string(),
            source,
        })?;
        let meta = self.read_meta(&wtxn)?;
        if meta.readiness != PersistedReadiness::Normal {
            return Err(LmdbError::Validation(format!(
                "cannot compact replication log while persisted readiness is {:?}",
                meta.readiness
            )));
        }
        let max_allowed = meta.watermark.committed_index.saturating_add(1);
        let clamped = min_retained_index.min(max_allowed);
        let new_min_retained = meta.min_retained_index.max(clamped);

        let deleted = if new_min_retained > 0 {
            let end_key = new_min_retained.to_be_bytes();
            let range = (
                Bound::<&[u8]>::Unbounded,
                Bound::Excluded(end_key.as_slice()),
            );
            delete_range_in_db(
                self.log_db,
                &mut wtxn,
                &range,
                None,
                "log compaction",
                |key| {
                    if key.len() != 8 {
                        return Err(LmdbError::Validation(format!(
                            "corrupt log key length {} during compaction",
                            key.len()
                        )));
                    }
                    Ok(RangeDeleteAction::Delete)
                },
            )?
            .0
        } else {
            0
        };

        self.write_min_retained_index_rw(&mut wtxn, new_min_retained)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit log compaction".to_string(),
            source,
        })?;
        self.sync_if_needed()?;
        Ok(deleted)
    }

    /// Atomically installs an external snapshot: executes `apply_snapshot`,
    /// clears stale committed log and staged entries, updates the persisted
    /// [`SyncWatermark`] and compaction boundary, and clears any sticky
    /// [`PersistedReadiness::Diverged`] marker in one LMDB write transaction.
    ///
    /// Calls `force_sync()` when `durability != DurabilityMode::Sync` and
    /// transitions `passive` to [`ReplicaReadiness::Stale`] via
    /// [`PassiveReplicaState::install_snapshot`].
    pub fn install_snapshot_atomic<F>(
        &self,
        passive: &mut PassiveReplicaState,
        snapshot_watermark: SyncWatermark,
        apply_snapshot: F,
    ) -> Result<(), ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>) -> Result<(), LmdbError>,
    {
        // Pre-validate passive state transition before touching LMDB.
        passive.validate_install_snapshot(snapshot_watermark)?;
        let passive_is_diverged = passive.readiness() == ReplicaReadiness::Diverged;

        let mut entered_apply = false;
        let result = self.run_repl_write_txn(
            |wtxn| {
                self.validate_snapshot_against_meta_rw(
                    wtxn,
                    snapshot_watermark,
                    passive_is_diverged,
                )
            },
            |txn| {
                entered_apply = true;
                apply_snapshot(txn)
            },
            |wtxn, _| self.finalize_snapshot_meta_rw(wtxn, snapshot_watermark),
        );
        if let Err(err) = result {
            if entered_apply && passive.readiness() == ReplicaReadiness::FreshReadReplica {
                passive.commit_persisted_state(passive.watermark(), ReplicaReadiness::Stale);
            }
            return Err(err);
        }

        self.sync_passive_after_commit(passive, snapshot_watermark)?;
        passive.commit_persisted_state(snapshot_watermark, ReplicaReadiness::Stale);
        Ok(())
    }

    /// Wraps [`LmdbMultiDbStore::install_snapshot_from_db`] so clearing and
    /// repopulating destination user databases, clearing stale log/staged
    /// entries, updating the persisted [`SyncWatermark`] and compaction
    /// boundary, and clearing [`PersistedReadiness::Diverged`] all commit in
    /// one atomic LMDB write transaction.
    ///
    /// Calls `force_sync()` when `durability != DurabilityMode::Sync` and
    /// transitions `passive` to [`ReplicaReadiness::Stale`].
    pub fn install_snapshot_from_db_atomic<ApplyRow>(
        &self,
        passive: &mut PassiveReplicaState,
        snapshot_watermark: SyncWatermark,
        source_db_name: &str,
        destination_db_names: &[&str],
        mut apply_row: ApplyRow,
    ) -> Result<(), ReplicationStoreError>
    where
        ApplyRow: FnMut(&mut LmdbMultiDbWriteTxn<'_>, &[u8], &[u8]) -> Result<(), LmdbError>,
    {
        passive.validate_install_snapshot(snapshot_watermark)?;
        let passive_is_diverged = passive.readiness() == ReplicaReadiness::Diverged;
        let pre_guard = std::cell::Cell::new(None);
        let mut entered_apply = false;

        let result = self
            .store
            .install_snapshot_from_db_checked::<(), ReplicationStoreError, _, _, _>(
                source_db_name,
                destination_db_names,
                |txn| {
                    let wtxn = self.borrow_wtxn(txn)?;
                    self.validate_snapshot_against_meta_rw(
                        wtxn,
                        snapshot_watermark,
                        passive_is_diverged,
                    )?;
                    pre_guard.set(Some(self.capture_internal_db_guard(wtxn)?));
                    entered_apply = true;
                    Ok(())
                },
                |txn, key, value| apply_row(txn, key, value).map_err(Into::into),
                |txn| {
                    let wtxn = self.borrow_wtxn(txn)?;
                    let expected = pre_guard.get().ok_or_else(|| {
                        LmdbError::Validation(
                            "missing internal db integrity snapshot before snapshot finalize"
                                .to_string(),
                        )
                    })?;
                    let post_guard = self.capture_internal_db_guard(wtxn)?;
                    ensure_internal_dbs_unchanged(expected, post_guard)?;
                    self.finalize_snapshot_meta_rw(wtxn, snapshot_watermark)
                        .map_err(Into::into)
                },
            );
        if let Err(err) = result {
            if entered_apply && passive.readiness() == ReplicaReadiness::FreshReadReplica {
                passive.commit_persisted_state(passive.watermark(), ReplicaReadiness::Stale);
            }
            return Err(err);
        }
        self.sync_passive_after_commit(passive, snapshot_watermark)?;
        passive.commit_persisted_state(snapshot_watermark, ReplicaReadiness::Stale);
        Ok(())
    }

    /// Fetches up to `max_records` committed records strictly after `watermark`,
    /// bounded by `max_bytes` (always returning at least one record when
    /// available so oversized single records still make forward progress).
    pub fn fetch_after_with_byte_limit(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
        max_bytes: usize,
    ) -> Result<FetchOutcome, ReplicationStoreError> {
        let rtxn = self.open_read_txn("failed to open replication transport read txn")?;
        let meta = self.read_meta(&rtxn)?;
        if let Some(readiness) = meta.readiness.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }

        let retained = if watermark.committed_index > 0 {
            self.read_log_record_txn(&rtxn, watermark.committed_index)?
        } else {
            None
        };
        validate_fetch_watermark(watermark, meta.watermark, retained.as_ref())?;

        let earliest_available_index = self.earliest_available_index(&rtxn, meta)?;
        let (start, next_record) = match resolve_fetch_start(
            watermark,
            meta.watermark,
            earliest_available_index,
            |start| {
                self.read_log_record_txn(&rtxn, start)
                    .map_err(ReplicationStoreError::from)
            },
        )? {
            FetchStart::Outcome(outcome) => return Ok(outcome),
            FetchStart::Ready { start, next_record } => (start, next_record),
        };
        if let Some(next_record) = next_record {
            if next_record.index > meta.watermark.committed_index {
                return Err(LmdbError::Validation(format!(
                    "corrupt replication log: orphan record at index {} exceeds committed_index {}",
                    next_record.index, meta.watermark.committed_index
                ))
                .into());
            }
            validate_fetch_next_link(watermark, meta.watermark, &next_record)?;
        } else if watermark.committed_index < meta.watermark.committed_index {
            return Err(LmdbError::Validation(format!(
                "corrupt replication log: missing record at index {start} (committed_index is {})",
                meta.watermark.committed_index
            ))
            .into());
        }
        if max_records == 0 {
            return Ok(FetchOutcome::Batch(CommittedBatch::empty()));
        }

        let start_key = start.to_be_bytes();
        let iter = self
            .log_db
            .range(
                &rtxn,
                &(Bound::Included(start_key.as_slice()), Bound::Unbounded),
            )
            .map_err(|source| LmdbError::Heed {
                context: format!("failed opening replication log range from {start}"),
                source,
            })?;
        let mut records = Vec::with_capacity((max_records as usize).min(1024));
        let mut expected_index = start;
        let mut expected_epoch = watermark.leader_epoch;
        let mut expected_prev_hash = watermark.last_applied_hash;
        let mut total_bytes = 0usize;
        let mut stopped_early = false;
        let mut last_seen_index = watermark.committed_index;
        for row in iter {
            if records.len() >= max_records as usize {
                stopped_early = true;
                break;
            }
            let (key, val) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading replication log row".to_string(),
                source,
            })?;
            if !records.is_empty() && total_bytes.saturating_add(val.len()) > max_bytes {
                stopped_early = true;
                break;
            }
            let index = decode_log_key(key)?;
            let record = decode_committed_record(val, Some(index))?;
            if record.index > meta.watermark.committed_index {
                return Err(LmdbError::Validation(format!(
                    "corrupt replication log: orphan record at index {} exceeds committed_index {}",
                    record.index, meta.watermark.committed_index
                ))
                .into());
            }
            if record.index != expected_index {
                return Err(LmdbError::Validation(format!(
                    "replication log gap while fetching: expected index {expected_index}, got {}",
                    record.index
                ))
                .into());
            }
            if record.leader_epoch < expected_epoch {
                return Err(ReplicationError::LeaderEpochRegression {
                    previous: expected_epoch,
                    actual: record.leader_epoch,
                }
                .into());
            }
            if record.previous_hash != expected_prev_hash {
                return Err(LmdbError::Validation(format!(
                    "replication log hash chain break at index {}",
                    record.index
                ))
                .into());
            }
            expected_epoch = record.leader_epoch;
            expected_prev_hash = record.record_hash;
            total_bytes = total_bytes.saturating_add(val.len());
            last_seen_index = record.index;
            expected_index = match expected_index.checked_add(1) {
                Some(next) => next,
                None => {
                    records.push(record);
                    break;
                }
            };
            records.push(record);
        }
        if !stopped_early && last_seen_index < meta.watermark.committed_index {
            return Err(LmdbError::Validation(format!(
                "corrupt replication log: missing tail record after index {last_seen_index} (committed_index is {})",
                meta.watermark.committed_index
            ))
            .into());
        }
        if !stopped_early
            && meta.watermark.committed_index > 0
            && (last_seen_index != meta.watermark.committed_index
                || expected_prev_hash != meta.watermark.last_applied_hash
                || expected_epoch != meta.watermark.leader_epoch)
        {
            return Err(LmdbError::Validation(format!(
                "corrupt replication log: tail at index {last_seen_index} (epoch {expected_epoch}) does not match watermark (committed_index {}, epoch {})",
                meta.watermark.committed_index, meta.watermark.leader_epoch
            ))
            .into());
        }
        Ok(FetchOutcome::Batch(CommittedBatch { records }))
    }

    fn sync_active_after_commit(
        &self,
        active: &mut ActiveReplicatorState,
        committed_watermark: SyncWatermark,
    ) -> Result<(), ReplicationStoreError> {
        Self::reconcile_active_sync(active, committed_watermark, self.sync_if_needed())
    }

    fn sync_passive_after_commit(
        &self,
        passive: &mut PassiveReplicaState,
        committed_watermark: SyncWatermark,
    ) -> Result<(), ReplicationStoreError> {
        Self::reconcile_passive_sync(passive, committed_watermark, self.sync_if_needed())
    }

    fn reconcile_active_sync(
        active: &mut ActiveReplicatorState,
        committed_watermark: SyncWatermark,
        sync_res: Result<(), LmdbError>,
    ) -> Result<(), ReplicationStoreError> {
        if let Err(source) = sync_res {
            active.set_watermark_after_commit(committed_watermark);
            return Err(ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                source,
            });
        }
        Ok(())
    }

    fn reconcile_passive_sync(
        passive: &mut PassiveReplicaState,
        committed_watermark: SyncWatermark,
        sync_res: Result<(), LmdbError>,
    ) -> Result<(), ReplicationStoreError> {
        if let Err(source) = sync_res {
            passive.commit_persisted_state(committed_watermark, ReplicaReadiness::Stale);
            return Err(ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                source,
            });
        }
        Ok(())
    }

    fn run_repl_write_txn<Pre, Domain, Post>(
        &self,
        pre_check: Pre,
        domain_op: Domain,
        post_write: Post,
    ) -> Result<(), ReplicationStoreError>
    where
        Pre: FnOnce(&heed::RwTxn<'_>) -> Result<(), ReplicationStoreError>,
        Domain: FnOnce(&mut LmdbMultiDbWriteTxn<'_>) -> Result<(), LmdbError>,
        Post: FnOnce(&mut heed::RwTxn<'_>, PersistedReplicationMeta) -> Result<(), LmdbError>,
    {
        self.store.write_transaction_with_err(|txn| {
            let (pre_meta, pre_guard) = {
                let wtxn = self.borrow_wtxn(txn)?;
                pre_check(wtxn)?;
                let meta = self.read_meta(wtxn)?;
                let guard = self.capture_internal_db_guard(wtxn)?;
                (meta, guard)
            };
            domain_op(txn)?;
            let wtxn = self.borrow_wtxn(txn)?;
            let post_guard = self.capture_internal_db_guard(wtxn)?;
            ensure_internal_dbs_unchanged(pre_guard, post_guard)?;
            post_write(wtxn, pre_meta).map_err(Into::into)
        })
    }

    fn capture_internal_db_guard(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<InternalDbGuard, LmdbError> {
        let meta_digest = hash_full_db(self.meta_db, txn, REPL_META_DB_NAME)?;
        let raw_stat = self.log_db.stat(txn).map_err(|source| LmdbError::Heed {
            context: format!("failed reading {REPL_LOG_DB_NAME} stat"),
            source,
        })?;
        let stat = DbStatFingerprint {
            entries: raw_stat.entries,
            depth: raw_stat.depth,
            branch_pages: raw_stat.branch_pages,
            leaf_pages: raw_stat.leaf_pages,
            overflow_pages: raw_stat.overflow_pages,
        };
        let head_digest = self
            .log_db
            .first(txn)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading {REPL_LOG_DB_NAME} first entry"),
                source,
            })?
            .map(|(k, v)| hash_single_kv(k, v));
        let tail_digest = self
            .log_db
            .last(txn)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading {REPL_LOG_DB_NAME} last entry"),
                source,
            })?
            .map(|(k, v)| hash_single_kv(k, v));
        let full_digest = if raw_stat.entries <= LOG_FULL_DIGEST_ENTRY_LIMIT {
            Some(hash_full_db(self.log_db, txn, REPL_LOG_DB_NAME)?)
        } else {
            None
        };
        Ok(InternalDbGuard {
            meta_digest,
            log_guard: LogDbGuard {
                stat,
                head_digest,
                tail_digest,
                full_digest,
            },
        })
    }

    fn validate_snapshot_against_meta_rw(
        &self,
        wtxn: &heed::RwTxn<'_>,
        snapshot_watermark: SyncWatermark,
        passive_is_diverged: bool,
    ) -> Result<(), ReplicationStoreError> {
        let meta = self.read_meta(wtxn)?;
        if meta.readiness == PersistedReadiness::OperatorRecoveryRequired {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::OperatorRecoveryRequired,
            }
            .into());
        }
        validate_snapshot_watermark(
            meta.effective_epoch(),
            meta.watermark.applied_index,
            snapshot_watermark,
        )?;
        let reject_same_epoch_conflict =
            meta.readiness == PersistedReadiness::Normal && !passive_is_diverged;
        if reject_same_epoch_conflict
            && snapshot_watermark.applied_index > 0
            && meta.watermark.applied_index == snapshot_watermark.applied_index
            && meta.watermark.leader_epoch == snapshot_watermark.leader_epoch
            && meta.watermark.last_applied_hash != snapshot_watermark.last_applied_hash
        {
            return Err(ReplicationError::ConflictingRecord {
                index: snapshot_watermark.applied_index,
            }
            .into());
        }
        let check_entry = |idx: LogIndex, entry_epoch: LeaderEpoch, entry_hash: LogHash| {
            if entry_epoch > snapshot_watermark.leader_epoch {
                return Err(ReplicationStoreError::Replication(
                    ReplicationError::LeaderEpochRegression {
                        previous: entry_epoch,
                        actual: snapshot_watermark.leader_epoch,
                    },
                ));
            }
            if reject_same_epoch_conflict
                && snapshot_watermark.applied_index > 0
                && idx == snapshot_watermark.applied_index
                && entry_epoch == snapshot_watermark.leader_epoch
                && entry_hash != snapshot_watermark.last_applied_hash
            {
                return Err(ReplicationStoreError::Replication(
                    ReplicationError::ConflictingRecord { index: idx },
                ));
            }
            Ok(())
        };
        let staged_range = staged_prefix_range();
        let staged_iter =
            self.meta_db
                .range(wtxn, &staged_range)
                .map_err(|source| LmdbError::Heed {
                    context: "failed scanning staged proposals on snapshot install".to_string(),
                    source,
                })?;
        for row in staged_iter {
            let (key, raw) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading staged proposal on snapshot install".to_string(),
                source,
            })?;
            let idx = decode_staged_meta_key(key)?;
            let staged = decode_prepared_record(raw, Some(idx))?;
            check_entry(idx, staged.leader_epoch, staged.record_hash)?;
        }
        let discarded_range = (
            Bound::Included(META_PREFIX_DISCARDED),
            Bound::Excluded(META_PREFIX_DISCARDED_UPPER),
        );
        let discarded_iter = self
            .meta_db
            .range(wtxn, &discarded_range)
            .map_err(|source| LmdbError::Heed {
                context: "failed scanning discarded tombstones on snapshot install".to_string(),
                source,
            })?;
        for row in discarded_iter {
            let (key, raw) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading discarded tombstone on snapshot install".to_string(),
                source,
            })?;
            let idx = decode_discarded_meta_key(key)?;
            let (disc_epoch, disc_hash) = decode_discarded_entry(raw)?;
            check_entry(idx, disc_epoch, disc_hash)?;
        }
        Ok(())
    }

    fn check_staged_proposal_txn(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
        record: &RecordFields<'_>,
        reject_lower_epoch_as_conflict: bool,
    ) -> Result<StagedProposalCheck, ReplicationStoreError> {
        let staged_key = staged_meta_key(record.index);
        let Some(raw) = self
            .meta_db
            .get(txn, &staged_key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading staged proposal {}", record.index),
                source,
            })?
        else {
            return Ok(StagedProposalCheck::None);
        };
        let staged = decode_prepared_record(raw, Some(record.index))?;
        if record.matches_prepared(&staged) {
            return Ok(StagedProposalCheck::Identical);
        }
        if record.leader_epoch < staged.leader_epoch {
            if reject_lower_epoch_as_conflict {
                return Err(ReplicationError::ConflictingRecord {
                    index: record.index,
                }
                .into());
            }
            return Err(ReplicationError::LeaderEpochRegression {
                previous: staged.leader_epoch,
                actual: record.leader_epoch,
            }
            .into());
        }
        if record.leader_epoch == staged.leader_epoch {
            return Err(ReplicationError::ConflictingRecord {
                index: record.index,
            }
            .into());
        }
        Ok(StagedProposalCheck::Supersedes)
    }

    fn check_discarded_tombstone_txn(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
        record: &RecordFields<'_>,
    ) -> Result<bool, ReplicationStoreError> {
        let discarded_key = discarded_meta_key(record.index);
        let Some(raw_disc) =
            self.meta_db
                .get(txn, &discarded_key)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed reading discarded stage tombstone {}", record.index),
                    source,
                })?
        else {
            return Ok(false);
        };
        let (disc_epoch, disc_hash) = decode_discarded_entry(raw_disc)?;
        if record.leader_epoch < disc_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: disc_epoch,
                actual: record.leader_epoch,
            }
            .into());
        }
        if record.leader_epoch == disc_epoch && record.record_hash != disc_hash {
            return Err(ReplicationError::ConflictingRecord {
                index: record.index,
            }
            .into());
        }
        Ok(true)
    }

    fn check_record_against_staged_and_discarded_rw(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
        record: &RecordFields<'_>,
    ) -> Result<(), ReplicationStoreError> {
        let _ = self.check_staged_proposal_txn(txn, record, false)?;
        let _ = self.check_discarded_tombstone_txn(txn, record)?;
        Ok(())
    }

    fn check_batch_against_staged_and_discarded(
        &self,
        wtxn: &heed::RwTxn<'_>,
        records: &[CommittedRecord],
    ) -> Result<(), ReplicationStoreError> {
        for r in records {
            self.check_record_against_staged_and_discarded_rw(
                wtxn,
                &RecordFields::from_committed(r),
            )?;
        }
        Ok(())
    }

    fn tombstone_and_delete_staged_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        min_index: LogIndex,
        min_tombstone_epoch: LeaderEpoch,
    ) -> Result<usize, LmdbError> {
        let start_key = staged_meta_key(min_index);
        let range = (
            Bound::Included(start_key.as_slice()),
            Bound::Excluded(META_PREFIX_STAGED_UPPER),
        );
        let mut to_discard = Vec::new();
        {
            let iter = self
                .meta_db
                .range(wtxn, &range)
                .map_err(|source| LmdbError::Heed {
                    context: "failed opening staged discard cursor".to_string(),
                    source,
                })?;
            for row in iter {
                let (key, val) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading staged proposal during discard".to_string(),
                    source,
                })?;
                if !key.starts_with(META_PREFIX_STAGED) {
                    break;
                }
                let index = decode_staged_meta_key(key)?;
                let prepared = decode_prepared_record(val, Some(index))?;
                let mut write_tombstone = prepared.leader_epoch >= min_tombstone_epoch;
                if write_tombstone
                    && let Some(raw_disc) = self
                        .meta_db
                        .get(wtxn, &discarded_meta_key(index))
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed reading discarded stage tombstone {index}"),
                            source,
                        })?
                {
                    let (existing_epoch, existing_hash) = decode_discarded_entry(raw_disc)?;
                    if existing_epoch > prepared.leader_epoch {
                        write_tombstone = false;
                    } else if existing_epoch == prepared.leader_epoch {
                        if existing_hash != prepared.record_hash {
                            return Err(LmdbError::Validation(format!(
                                "corrupt replication metadata: staged proposal {index} conflicts with existing discarded tombstone at epoch {}",
                                prepared.leader_epoch
                            )));
                        }
                        write_tombstone = false;
                    }
                }
                to_discard.push((
                    index,
                    prepared.leader_epoch,
                    prepared.record_hash,
                    write_tombstone,
                ));
            }
        }
        for &(index, epoch, record_hash, write_tombstone) in &to_discard {
            let staged_key = staged_meta_key(index);
            let _ = self
                .meta_db
                .delete(wtxn, &staged_key)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed deleting staged proposal {index}"),
                    source,
                })?;
            if write_tombstone {
                let discarded_key = discarded_meta_key(index);
                let encoded_tombstone = encode_discarded_entry(epoch, record_hash);
                self.meta_db
                    .put(wtxn, &discarded_key, &encoded_tombstone)
                    .map_err(|source| LmdbError::Heed {
                        context: format!("failed writing discarded stage tombstone {index}"),
                        source,
                    })?;
            }
        }
        Ok(to_discard.len())
    }

    fn finalize_snapshot_meta_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        snapshot_watermark: SyncWatermark,
    ) -> Result<(), LmdbError> {
        self.log_db.clear(wtxn).map_err(|source| LmdbError::Heed {
            context: "failed clearing stale replication log on snapshot install".to_string(),
            source,
        })?;
        if let Some(after_snapshot) = snapshot_watermark.applied_index.checked_add(1) {
            let _ = self.tombstone_and_delete_staged_rw(
                wtxn,
                after_snapshot,
                snapshot_watermark.leader_epoch,
            )?;
        }
        let _ = self.clear_staged_in_range_rw(wtxn, None, None)?;
        let _ =
            self.clear_discarded_in_range_rw(wtxn, None, Some(snapshot_watermark.applied_index))?;
        self.prune_stale_epoch_discarded_rw(wtxn, snapshot_watermark.leader_epoch)?;
        let current_highest = self.read_highest_fenced_epoch(wtxn)?;
        self.bump_highest_fenced_epoch_rw(wtxn, current_highest, snapshot_watermark.leader_epoch)?;
        self.write_watermark_rw(wtxn, snapshot_watermark)?;
        self.write_min_retained_index_rw(wtxn, snapshot_watermark.applied_index.saturating_add(1))?;
        self.write_readiness_rw(wtxn, PersistedReadiness::Normal)?;
        Ok(())
    }

    fn prune_stale_epoch_discarded_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        min_epoch: LeaderEpoch,
    ) -> Result<(), LmdbError> {
        let range = (
            Bound::Included(META_PREFIX_DISCARDED),
            Bound::Excluded(META_PREFIX_DISCARDED_UPPER),
        );
        let mut stale_keys = Vec::new();
        {
            let iter = self
                .meta_db
                .range(wtxn, &range)
                .map_err(|source| LmdbError::Heed {
                    context: "failed scanning discarded tombstones on snapshot install".to_string(),
                    source,
                })?;
            for row in iter {
                let (key, val) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading discarded tombstone on snapshot install".to_string(),
                    source,
                })?;
                if !key.starts_with(META_PREFIX_DISCARDED) {
                    break;
                }
                let index = decode_discarded_meta_key(key)?;
                let (disc_epoch, _) = decode_discarded_entry(val)?;
                if disc_epoch < min_epoch {
                    stale_keys.push(discarded_meta_key(index));
                }
            }
        }
        for key in stale_keys {
            let _ = self
                .meta_db
                .delete(wtxn, &key)
                .map_err(|source| LmdbError::Heed {
                    context: "failed deleting stale-epoch discarded tombstone".to_string(),
                    source,
                })?;
        }
        Ok(())
    }

    fn clear_staged_in_range_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        min_index: Option<LogIndex>,
        max_index: Option<LogIndex>,
    ) -> Result<usize, LmdbError> {
        let start_key = min_index.map(staged_meta_key);
        let end_key = max_index.map(staged_meta_key);
        self.clear_prefixed_in_range_rw(
            wtxn,
            META_PREFIX_STAGED,
            META_PREFIX_STAGED_UPPER,
            start_key.as_ref().map(|k| k.as_slice()),
            end_key.as_ref().map(|k| k.as_slice()),
            "staged cleanup",
        )
    }

    fn clear_discarded_in_range_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        min_index: Option<LogIndex>,
        max_index: Option<LogIndex>,
    ) -> Result<usize, LmdbError> {
        let start_key = min_index.map(discarded_meta_key);
        let end_key = max_index.map(discarded_meta_key);
        self.clear_prefixed_in_range_rw(
            wtxn,
            META_PREFIX_DISCARDED,
            META_PREFIX_DISCARDED_UPPER,
            start_key.as_ref().map(|k| k.as_slice()),
            end_key.as_ref().map(|k| k.as_slice()),
            "discarded tombstone cleanup",
        )
    }

    fn clear_prefixed_in_range_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        prefix: &'static [u8],
        upper: &'static [u8],
        start_key: Option<&[u8]>,
        end_key: Option<&[u8]>,
        context: &str,
    ) -> Result<usize, LmdbError> {
        let start_bound = match start_key {
            Some(k) => Bound::Included(k),
            None => Bound::Included(prefix),
        };
        let end_bound = match end_key {
            Some(k) => Bound::Included(k),
            None => Bound::Excluded(upper),
        };
        let range = (start_bound, end_bound);
        Ok(
            delete_range_in_db(self.meta_db, wtxn, &range, None, context, |key| {
                Ok(if key.starts_with(prefix) {
                    RangeDeleteAction::Delete
                } else {
                    RangeDeleteAction::Stop
                })
            })?
            .0,
        )
    }

    fn first_staged_index_txn(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<Option<LogIndex>, LmdbError> {
        let range = staged_prefix_range();
        let mut iter = self
            .meta_db
            .range(txn, &range)
            .map_err(|source| LmdbError::Heed {
                context: "failed checking pending staged proposals".to_string(),
                source,
            })?;
        match iter.next() {
            Some(row) => {
                let (key, _) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading pending staged proposal key".to_string(),
                    source,
                })?;
                if !key.starts_with(META_PREFIX_STAGED) {
                    return Ok(None);
                }
                Ok(Some(decode_staged_meta_key(key)?))
            }
            None => Ok(None),
        }
    }

    fn open_read_txn(&self, context: &str) -> Result<heed::RoTxn<'_, heed::WithoutTls>, LmdbError> {
        self.env().read_txn().map_err(|source| LmdbError::Heed {
            context: context.to_string(),
            source,
        })
    }

    fn borrow_wtxn<'a, 'env>(
        &self,
        txn: &'a mut LmdbMultiDbWriteTxn<'env>,
    ) -> Result<&'a mut heed::RwTxn<'env>, LmdbError> {
        txn.write_txn_for_env_id(self.store.env_identity(), self.store.env_path())
            .ok_or_else(|| {
                LmdbError::Validation(
                    "write transaction does not belong to ReplicatedLmdbStore environment"
                        .to_string(),
                )
            })
    }

    fn read_meta_key<T>(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
        key: &[u8],
        context: &str,
        default: T,
        decode: fn(&[u8]) -> Result<T, LmdbError>,
    ) -> Result<T, LmdbError> {
        match self
            .meta_db
            .get(txn, key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading {context}"),
                source,
            })? {
            Some(raw) => decode(raw),
            None => Ok(default),
        }
    }

    fn write_meta_key(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        key: &[u8],
        context: &str,
        encoded: &[u8],
    ) -> Result<(), LmdbError> {
        self.meta_db
            .put(wtxn, key, encoded)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed writing {context}"),
                source,
            })
    }

    fn read_highest_fenced_epoch(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<LeaderEpoch, LmdbError> {
        self.read_meta_key(
            txn,
            META_KEY_HIGHEST_FENCED_EPOCH,
            "highest_fenced_epoch",
            0,
            |raw| decode_u64_framed(MAGIC_EPOCH, raw),
        )
    }

    fn read_watermark(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<SyncWatermark, LmdbError> {
        self.read_meta_key(
            txn,
            META_KEY_WATERMARK,
            "replication watermark",
            SyncWatermark::default(),
            decode_watermark,
        )
    }

    fn read_readiness(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<PersistedReadiness, LmdbError> {
        self.read_meta_key(
            txn,
            META_KEY_READINESS,
            "replication readiness",
            PersistedReadiness::Normal,
            decode_readiness,
        )
    }

    fn read_min_retained_index(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<LogIndex, LmdbError> {
        self.read_meta_key(
            txn,
            META_KEY_MIN_RETAINED_INDEX,
            "min_retained_index",
            0,
            |raw| decode_u64_framed(MAGIC_MIN_RETAINED, raw),
        )
    }

    fn read_meta(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<PersistedReplicationMeta, LmdbError> {
        Ok(PersistedReplicationMeta {
            highest_fenced_epoch: self.read_highest_fenced_epoch(txn)?,
            watermark: self.read_watermark(txn)?,
            readiness: self.read_readiness(txn)?,
            min_retained_index: self.read_min_retained_index(txn)?,
        })
    }

    fn bump_highest_fenced_epoch_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        current_highest: LeaderEpoch,
        candidate: LeaderEpoch,
    ) -> Result<(), LmdbError> {
        if candidate > current_highest {
            self.write_highest_fenced_epoch_rw(wtxn, candidate)?;
        }
        Ok(())
    }

    fn write_highest_fenced_epoch_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        epoch: LeaderEpoch,
    ) -> Result<(), LmdbError> {
        self.write_meta_key(
            wtxn,
            META_KEY_HIGHEST_FENCED_EPOCH,
            "highest_fenced_epoch",
            &encode_u64_framed(MAGIC_EPOCH, epoch),
        )
    }

    fn write_watermark_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        watermark: SyncWatermark,
    ) -> Result<(), LmdbError> {
        self.write_meta_key(
            wtxn,
            META_KEY_WATERMARK,
            "replication watermark",
            &encode_watermark(watermark),
        )
    }

    fn write_readiness_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        readiness: PersistedReadiness,
    ) -> Result<(), LmdbError> {
        self.write_meta_key(
            wtxn,
            META_KEY_READINESS,
            "replication readiness",
            &encode_readiness(readiness),
        )
    }

    fn write_min_retained_index_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        min_retained_index: LogIndex,
    ) -> Result<(), LmdbError> {
        self.write_meta_key(
            wtxn,
            META_KEY_MIN_RETAINED_INDEX,
            "min_retained_index",
            &encode_u64_framed(MAGIC_MIN_RETAINED, min_retained_index),
        )
    }

    fn read_log_record_txn(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
        index: LogIndex,
    ) -> Result<Option<CommittedRecord>, LmdbError> {
        let key = index.to_be_bytes();
        match self
            .log_db
            .get(txn, &key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading committed log record {index}"),
                source,
            })? {
            Some(raw) => Ok(Some(decode_committed_record(raw, Some(index))?)),
            None => Ok(None),
        }
    }

    fn earliest_available_index(
        &self,
        txn: &heed::RoTxn<'_, heed::WithoutTls>,
        meta: PersistedReplicationMeta,
    ) -> Result<LogIndex, LmdbError> {
        let key_only = self.log_db.remap_data_type::<DecodeIgnore>();
        let full_range = (Bound::<&[u8]>::Unbounded, Bound::<&[u8]>::Unbounded);
        if let Some(last_row) = key_only
            .rev_range(txn, &full_range)
            .map_err(|source| LmdbError::Heed {
                context: "failed opening reverse replication log iter".to_string(),
                source,
            })?
            .next()
        {
            let (last_key, ()) = last_row.map_err(|source| LmdbError::Heed {
                context: "failed reading latest replication log key".to_string(),
                source,
            })?;
            let last_index = decode_log_key(last_key)?;
            if last_index > meta.watermark.committed_index {
                return Err(LmdbError::Validation(format!(
                    "corrupt replication log: orphan record at index {last_index} exceeds committed_index {}",
                    meta.watermark.committed_index
                )));
            }
            if last_index < meta.watermark.committed_index {
                return Err(LmdbError::Validation(format!(
                    "corrupt replication log: missing tail record after index {last_index} (committed_index is {})",
                    meta.watermark.committed_index
                )));
            }
        }

        let mut iter = key_only.iter(txn).map_err(|source| LmdbError::Heed {
            context: "failed opening replication log iter".to_string(),
            source,
        })?;
        match iter.next() {
            Some(row) => {
                let (key, ()) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading earliest replication log key".to_string(),
                    source,
                })?;
                let first_index = decode_log_key(key)?;
                if first_index == 0 {
                    return Err(LmdbError::Validation(
                        "corrupt replication log: invalid record index 0".to_string(),
                    ));
                }
                if meta.min_retained_index > 0 && first_index < meta.min_retained_index {
                    return Err(LmdbError::Validation(format!(
                        "corrupt replication log: uncompacted record at index {first_index} is below min_retained_index {}",
                        meta.min_retained_index
                    )));
                }
                let expected_floor = meta.min_retained_index.max(1);
                if first_index > expected_floor && meta.watermark.committed_index >= first_index {
                    return Err(LmdbError::Validation(format!(
                        "corrupt replication log: missing head record at index {expected_floor} (earliest present is {first_index})"
                    )));
                }
                Ok(first_index)
            }
            None => {
                let expected_floor = meta.min_retained_index.max(1);
                if (meta.watermark.committed_index < LogIndex::MAX
                    && expected_floor <= meta.watermark.committed_index)
                    || meta.min_retained_index < meta.watermark.committed_index
                {
                    return Err(LmdbError::Validation(format!(
                        "corrupt replication log: log is empty while committed_index is {} and min_retained_index is {}",
                        meta.watermark.committed_index, meta.min_retained_index
                    )));
                }
                Ok(meta
                    .min_retained_index
                    .max(meta.watermark.committed_index.saturating_add(1)))
            }
        }
    }
}

impl ReplicationTransport for ReplicatedLmdbStore {
    type Error = ReplicationStoreError;

    fn fetch_after(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
    ) -> Result<FetchOutcome, Self::Error> {
        self.fetch_after_with_byte_limit(watermark, max_records, DEFAULT_MAX_FETCH_BATCH_BYTES)
    }
}

const LOG_FULL_DIGEST_ENTRY_LIMIT: usize = 4096;

enum StagedProposalCheck {
    None,
    Identical,
    Supersedes,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct DbStatFingerprint {
    entries: usize,
    depth: u32,
    branch_pages: usize,
    leaf_pages: usize,
    overflow_pages: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct LogDbGuard {
    stat: DbStatFingerprint,
    head_digest: Option<[u8; 32]>,
    tail_digest: Option<[u8; 32]>,
    full_digest: Option<[u8; 32]>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct InternalDbGuard {
    meta_digest: [u8; 32],
    log_guard: LogDbGuard,
}

fn update_kv_hash(hasher: &mut blake3::Hasher, key: &[u8], val: &[u8]) {
    hasher.update(&(key.len() as u64).to_le_bytes());
    hasher.update(key);
    hasher.update(&(val.len() as u64).to_le_bytes());
    hasher.update(val);
}

fn hash_single_kv(key: &[u8], val: &[u8]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    update_kv_hash(&mut hasher, key, val);
    *hasher.finalize().as_bytes()
}

fn hash_full_db(
    db: heed::Database<Bytes, Bytes>,
    txn: &heed::RoTxn<'_, heed::WithoutTls>,
    context: &str,
) -> Result<[u8; 32], LmdbError> {
    let mut hasher = blake3::Hasher::new();
    let iter = db.iter(txn).map_err(|source| LmdbError::Heed {
        context: format!("failed opening {context} integrity cursor"),
        source,
    })?;
    for row in iter {
        let (key, val) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {context} integrity entry"),
            source,
        })?;
        update_kv_hash(&mut hasher, key, val);
    }
    Ok(*hasher.finalize().as_bytes())
}

fn ensure_internal_dbs_unchanged(
    pre: InternalDbGuard,
    post: InternalDbGuard,
) -> Result<(), LmdbError> {
    if post.meta_digest != pre.meta_digest {
        return Err(LmdbError::Validation(format!(
            "domain callback must not mutate internal {REPL_META_DB_NAME} database"
        )));
    }
    if post.log_guard != pre.log_guard {
        return Err(LmdbError::Validation(format!(
            "domain callback must not mutate internal {REPL_LOG_DB_NAME} database"
        )));
    }
    Ok(())
}

fn staged_meta_key(index: LogIndex) -> [u8; 15] {
    let mut key = [0_u8; 15];
    key[0..7].copy_from_slice(META_PREFIX_STAGED);
    key[7..15].copy_from_slice(&index.to_be_bytes());
    key
}

fn decode_staged_meta_key(key: &[u8]) -> Result<LogIndex, LmdbError> {
    if key.len() != 15 || !key.starts_with(META_PREFIX_STAGED) {
        return Err(LmdbError::Validation(format!(
            "corrupt staged proposal key length {}",
            key.len()
        )));
    }
    Ok(u64::from_be_bytes(key[7..15].try_into().unwrap()))
}

fn discarded_meta_key(index: LogIndex) -> [u8; 18] {
    let mut key = [0_u8; 18];
    key[0..10].copy_from_slice(META_PREFIX_DISCARDED);
    key[10..18].copy_from_slice(&index.to_be_bytes());
    key
}

fn decode_discarded_meta_key(key: &[u8]) -> Result<LogIndex, LmdbError> {
    if key.len() != 18 || !key.starts_with(META_PREFIX_DISCARDED) {
        return Err(LmdbError::Validation(format!(
            "corrupt discarded tombstone key length {}",
            key.len()
        )));
    }
    Ok(u64::from_be_bytes(key[10..18].try_into().unwrap()))
}

fn decode_log_key(key: &[u8]) -> Result<LogIndex, LmdbError> {
    if key.len() != 8 {
        return Err(LmdbError::Validation(format!(
            "corrupt replication log key length {}",
            key.len()
        )));
    }
    Ok(u64::from_be_bytes(key.try_into().unwrap()))
}

fn staged_prefix_range() -> (Bound<&'static [u8]>, Bound<&'static [u8]>) {
    (
        Bound::Included(META_PREFIX_STAGED),
        Bound::Excluded(META_PREFIX_STAGED_UPPER),
    )
}

struct FrameEncoder {
    buf: Vec<u8>,
}

impl FrameEncoder {
    fn new(magic: [u8; 4], body_capacity: usize) -> Self {
        let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + body_capacity + FRAME_HASH_LEN);
        buf.extend_from_slice(&magic);
        buf.push(FORMAT_VERSION);
        Self { buf }
    }

    fn write_u16(&mut self, value: u16) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn write_u32(&mut self, value: u32) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn write_u64(&mut self, value: u64) {
        self.buf.extend_from_slice(&value.to_le_bytes());
    }

    fn write_bytes(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    fn finish(mut self) -> Vec<u8> {
        let digest = blake3::hash(&self.buf);
        self.buf.extend_from_slice(digest.as_bytes());
        self.buf
    }
}

fn decode_framed(expected_magic: [u8; 4], raw: &[u8]) -> Result<&[u8], LmdbError> {
    let min_len = FRAME_HEADER_LEN + FRAME_HASH_LEN;
    if raw.len() < min_len {
        return Err(LmdbError::Validation(format!(
            "truncated framed replication record ({} bytes)",
            raw.len()
        )));
    }
    if raw[0..4] != expected_magic {
        return Err(LmdbError::Validation(
            "replication record magic mismatch".to_string(),
        ));
    }
    if raw[4] != FORMAT_VERSION {
        return Err(LmdbError::Validation(format!(
            "unsupported replication record format version {}",
            raw[4]
        )));
    }
    let payload_end = raw.len() - FRAME_HASH_LEN;
    let stored_hash = &raw[payload_end..];
    let computed_hash = blake3::hash(&raw[..payload_end]);
    if stored_hash != computed_hash.as_bytes() {
        return Err(LmdbError::Validation(
            "replication record BLAKE3 integrity checksum mismatch".to_string(),
        ));
    }
    Ok(&raw[FRAME_HEADER_LEN..payload_end])
}

fn encode_u64_framed(magic: [u8; 4], value: u64) -> Vec<u8> {
    let mut enc = FrameEncoder::new(magic, 8);
    enc.write_u64(value);
    enc.finish()
}

fn decode_u64_framed(magic: [u8; 4], raw: &[u8]) -> Result<u64, LmdbError> {
    let body = decode_framed(magic, raw)?;
    if body.len() != 8 {
        return Err(LmdbError::Validation(format!(
            "invalid u64 replication metadata length {}",
            body.len()
        )));
    }
    Ok(u64::from_le_bytes(body.try_into().unwrap()))
}

fn encode_watermark(wm: SyncWatermark) -> Vec<u8> {
    let mut enc = FrameEncoder::new(MAGIC_WATERMARK, 56);
    enc.write_u64(wm.leader_epoch);
    enc.write_u64(wm.committed_index);
    enc.write_u64(wm.applied_index);
    enc.write_bytes(&wm.last_applied_hash);
    enc.finish()
}

fn decode_watermark(raw: &[u8]) -> Result<SyncWatermark, LmdbError> {
    let body = decode_framed(MAGIC_WATERMARK, raw)?;
    if body.len() != 56 {
        return Err(LmdbError::Validation(format!(
            "invalid replication watermark length {}",
            body.len()
        )));
    }
    let wm = SyncWatermark {
        leader_epoch: u64::from_le_bytes(body[0..8].try_into().unwrap()),
        committed_index: u64::from_le_bytes(body[8..16].try_into().unwrap()),
        applied_index: u64::from_le_bytes(body[16..24].try_into().unwrap()),
        last_applied_hash: body[24..56].try_into().unwrap(),
    };
    validate_watermark_invariants(wm)
        .map_err(|err| LmdbError::Validation(format!("corrupt persisted watermark: {err}")))?;
    Ok(wm)
}

fn encode_discarded_entry(leader_epoch: LeaderEpoch, record_hash: LogHash) -> Vec<u8> {
    let mut enc = FrameEncoder::new(MAGIC_DISCARDED, 40);
    enc.write_u64(leader_epoch);
    enc.write_bytes(&record_hash);
    enc.finish()
}

fn decode_discarded_entry(raw: &[u8]) -> Result<(LeaderEpoch, LogHash), LmdbError> {
    let body = decode_framed(MAGIC_DISCARDED, raw)?;
    if body.len() != 40 {
        return Err(LmdbError::Validation(format!(
            "invalid discarded stage tombstone length {}",
            body.len()
        )));
    }
    let epoch = u64::from_le_bytes(body[0..8].try_into().unwrap());
    if epoch == 0 {
        return Err(LmdbError::Validation(
            "invalid discarded stage tombstone leader_epoch 0".to_string(),
        ));
    }
    let hash: LogHash = body[8..40].try_into().unwrap();
    Ok((epoch, hash))
}

fn encode_readiness(readiness: PersistedReadiness) -> Vec<u8> {
    let mut enc = FrameEncoder::new(MAGIC_READINESS, 1);
    enc.write_bytes(&[readiness as u8]);
    enc.finish()
}

fn decode_readiness(raw: &[u8]) -> Result<PersistedReadiness, LmdbError> {
    let body = decode_framed(MAGIC_READINESS, raw)?;
    if body.len() != 1 {
        return Err(LmdbError::Validation(format!(
            "invalid replication readiness length {}",
            body.len()
        )));
    }
    PersistedReadiness::from_tag(body[0])
}

fn write_record_header(enc: &mut FrameEncoder, fields: &RecordFields<'_>, payload_len: u32) {
    enc.write_u64(fields.leader_epoch);
    enc.write_u64(fields.index);
    enc.write_bytes(&fields.previous_hash);
    enc.write_bytes(&fields.record_hash);
    enc.write_u16(fields.writer_replica_id);
    enc.write_u32(payload_len);
    enc.write_bytes(fields.payload);
}

fn read_record_header_raw<'a>(cursor: &mut ByteCursor<'a>) -> Result<RecordFields<'a>, LmdbError> {
    let leader_epoch = cursor.read_u64()?;
    let index = cursor.read_u64()?;
    let previous_hash = cursor.read_hash()?;
    let record_hash = cursor.read_hash()?;
    let writer_replica_id = cursor.read_u16()?;
    let payload_len = cursor.read_u32()? as usize;
    let payload = cursor.read_bytes(payload_len)?;
    Ok(RecordFields {
        leader_epoch,
        index,
        previous_hash,
        record_hash,
        writer_replica_id,
        payload,
    })
}

fn validate_record_header(
    header: &RecordFields<'_>,
    label: &str,
    expected_index: Option<LogIndex>,
) -> Result<(), LmdbError> {
    if let Some(expected) = expected_index
        && header.index != expected
    {
        return Err(LmdbError::Validation(format!(
            "{label} index {} does not match key index {expected}",
            header.index
        )));
    }
    validate_record_hash(
        header.leader_epoch,
        header.index,
        header.previous_hash,
        header.record_hash,
        header.writer_replica_id,
        header.payload,
    )
    .map_err(|err| LmdbError::Validation(format!("invalid {label}: {err}")))
}

fn encode_payload_len(label: &str, payload: &[u8]) -> Result<u32, LmdbError> {
    u32::try_from(payload.len()).map_err(|_| {
        LmdbError::Validation(format!(
            "{label} payload length {} exceeds u32::MAX",
            payload.len()
        ))
    })
}

fn encode_prepared_record(prepared: &PreparedRecord) -> Result<Vec<u8>, LmdbError> {
    let fields = RecordFields::from_prepared(prepared);
    let payload_len = encode_payload_len("prepared record", fields.payload)?;
    let mut enc = FrameEncoder::new(
        MAGIC_PREPARED,
        RECORD_HEADER_BODY_LEN + fields.payload.len(),
    );
    write_record_header(&mut enc, &fields, payload_len);
    Ok(enc.finish())
}

fn decode_prepared_record(
    raw: &[u8],
    expected_index: Option<LogIndex>,
) -> Result<PreparedRecord, LmdbError> {
    let mut cursor = ByteCursor::new(decode_framed(MAGIC_PREPARED, raw)?, "replication record");
    let header = read_record_header_raw(&mut cursor)?;
    cursor.ensure_eof()?;
    validate_record_header(&header, "staged prepared record", expected_index)?;
    Ok(PreparedRecord {
        leader_epoch: header.leader_epoch,
        index: header.index,
        previous_hash: header.previous_hash,
        record_hash: header.record_hash,
        writer_replica_id: header.writer_replica_id,
        payload: header.payload.to_vec(),
    })
}

fn encode_committed_frame(
    fields: &RecordFields<'_>,
    proof: &CommitProof,
) -> Result<Vec<u8>, LmdbError> {
    let payload_len = encode_payload_len("committed record", fields.payload)?;
    let ack_len = u16::try_from(proof.ack_replicas.len()).map_err(|_| {
        LmdbError::Validation(format!(
            "committed record ack replica count {} exceeds u16::MAX",
            proof.ack_replicas.len()
        ))
    })?;
    let mut enc = FrameEncoder::new(
        MAGIC_COMMITTED,
        RECORD_HEADER_BODY_LEN
            + fields.payload.len()
            + PROOF_HEADER_BODY_LEN
            + (ack_len as usize * 2),
    );
    write_record_header(&mut enc, fields, payload_len);
    enc.write_u64(proof.leader_epoch);
    enc.write_u64(proof.index);
    enc.write_bytes(&proof.record_hash);
    enc.write_u16(proof.durable_ack_count);
    enc.write_u16(ack_len);
    for &replica_id in &proof.ack_replicas {
        enc.write_u16(replica_id);
    }
    Ok(enc.finish())
}

fn decode_committed_record(
    raw: &[u8],
    expected_index: Option<LogIndex>,
) -> Result<CommittedRecord, LmdbError> {
    let mut cursor = ByteCursor::new(decode_framed(MAGIC_COMMITTED, raw)?, "replication record");
    let header = read_record_header_raw(&mut cursor)?;
    let proof_epoch = cursor.read_u64()?;
    let proof_index = cursor.read_u64()?;
    let proof_hash = cursor.read_hash()?;
    let durable_ack_count = cursor.read_u16()?;
    let ack_len = cursor.read_u16()? as usize;
    let mut ack_replicas = BTreeSet::new();
    for _ in 0..ack_len {
        let replica_id = cursor.read_u16()?;
        if !ack_replicas.insert(replica_id) {
            return Err(LmdbError::Validation(format!(
                "duplicate replica id {replica_id} in persisted commit proof at index {}",
                header.index
            )));
        }
    }
    cursor.ensure_eof()?;

    validate_record_header(&header, "committed log record", expected_index)?;
    let proof = CommitProof {
        leader_epoch: proof_epoch,
        index: proof_index,
        record_hash: proof_hash,
        ack_replicas,
        durable_ack_count,
    };
    validate_commit_proof(
        &proof,
        header.leader_epoch,
        header.index,
        header.record_hash,
    )
    .map_err(|err| {
        LmdbError::Validation(format!(
            "corrupt commit proof binding or count at index {}: {err}",
            header.index
        ))
    })?;
    Ok(CommittedRecord {
        leader_epoch: header.leader_epoch,
        index: header.index,
        previous_hash: header.previous_hash,
        record_hash: header.record_hash,
        writer_replica_id: header.writer_replica_id,
        payload: header.payload.to_vec(),
        proof,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replication::compute_record_hash;
    use tempfile::TempDir;

    #[test]
    fn corrupt_metadata_frames_fail_closed() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::Sync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "meta-corrupt").unwrap();

        type MetaCase<'a> = (
            &'a [u8],
            Vec<u8>,
            fn(&ReplicatedLmdbStore) -> Result<(), LmdbError>,
        );
        let cases: &[MetaCase<'_>] = &[
            (
                META_KEY_HIGHEST_FENCED_EPOCH,
                encode_u64_framed(MAGIC_EPOCH, 5),
                |s| s.highest_fenced_epoch().map(|_| ()),
            ),
            (
                META_KEY_WATERMARK,
                encode_watermark(SyncWatermark {
                    leader_epoch: 1,
                    committed_index: 1,
                    applied_index: 1,
                    last_applied_hash: [0x11; 32],
                }),
                |s| s.watermark().map(|_| ()),
            ),
            (
                META_KEY_READINESS,
                encode_readiness(PersistedReadiness::Diverged),
                |s| s.persisted_readiness().map(|_| ()),
            ),
            (
                META_KEY_MIN_RETAINED_INDEX,
                encode_u64_framed(MAGIC_MIN_RETAINED, 3),
                |s| s.min_retained_index().map(|_| ()),
            ),
        ];

        for (key, valid_frame, reader) in cases {
            let mut bad = valid_frame.clone();
            let flip_idx = bad.len() - 1;
            bad[flip_idx] ^= 0x55;
            let mut wtxn = store.env().write_txn().unwrap();
            store.meta_db.put(&mut wtxn, key, &bad).unwrap();
            wtxn.commit().unwrap();
            let err = reader(&store).unwrap_err();
            assert!(
                err.to_string().contains("BLAKE3"),
                "expected BLAKE3 error for {key:?}, got {err}"
            );
            // Restore valid frame so next case starts clean.
            let mut wtxn = store.env().write_txn().unwrap();
            store.meta_db.put(&mut wtxn, key, valid_frame).unwrap();
            wtxn.commit().unwrap();
            reader(&store).unwrap();
        }

        // Corrupt staged proposal frame (RLPR).
        let prepared_hash = compute_record_hash(1, 1, [0; 32], 1, b"abc");
        let mut bad_prepared = encode_prepared_record(&PreparedRecord {
            leader_epoch: 1,
            index: 1,
            previous_hash: [0; 32],
            record_hash: prepared_hash,
            writer_replica_id: 1,
            payload: b"abc".to_vec(),
        })
        .unwrap();
        let last = bad_prepared.len() - 1;
        bad_prepared[last] ^= 0xAA;
        let mut wtxn = store.env().write_txn().unwrap();
        store
            .meta_db
            .put(&mut wtxn, &staged_meta_key(1), &bad_prepared)
            .unwrap();
        wtxn.commit().unwrap();
        assert!(
            store
                .read_staged_prepared(1)
                .unwrap_err()
                .to_string()
                .contains("BLAKE3")
        );

        // Watermark semantic invariants (P2-7) reject corrupt frames even with valid checksums.
        let invalid_wms = [
            SyncWatermark {
                leader_epoch: 1,
                committed_index: 2,
                applied_index: 3, // applied > committed
                last_applied_hash: [1; 32],
            },
            SyncWatermark {
                leader_epoch: 1, // genesis with non-zero epoch
                committed_index: 0,
                applied_index: 0,
                last_applied_hash: [0; 32],
            },
            SyncWatermark {
                leader_epoch: 0,
                committed_index: 0,
                applied_index: 0,
                last_applied_hash: [2; 32], // genesis with non-zero hash
            },
            SyncWatermark {
                leader_epoch: 0, // non-genesis with epoch 0
                committed_index: 1,
                applied_index: 1,
                last_applied_hash: [3; 32],
            },
        ];
        for bad_wm in invalid_wms {
            let encoded = encode_watermark(bad_wm);
            assert!(
                decode_watermark(&encoded).is_err(),
                "expected decode_watermark to reject {bad_wm:?}"
            );
        }
    }

    #[test]
    fn sync_after_commit_reconciles_active_and_passive_state() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "sync-reconcile").unwrap();
        let wm = SyncWatermark {
            leader_epoch: 2,
            committed_index: 4,
            applied_index: 4,
            last_applied_hash: [0x44; 32],
        };

        let mut active = ActiveReplicatorState::fenced(
            1,
            2,
            SyncWatermark::default(),
            DurabilityPolicy::LocalOnly,
        )
        .unwrap();
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
        passive
            .commit_persisted_state(SyncWatermark::default(), ReplicaReadiness::FreshReadReplica);

        let active_err = ReplicatedLmdbStore::reconcile_active_sync(
            &mut active,
            wm,
            Err(LmdbError::Validation("disk sync failed".to_string())),
        )
        .unwrap_err();
        assert!(matches!(
            active_err,
            ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                ..
            } if committed_watermark == wm
        ));
        assert_eq!(active.watermark(), wm);

        let passive_err = ReplicatedLmdbStore::reconcile_passive_sync(
            &mut passive,
            wm,
            Err(LmdbError::Validation("disk sync failed".to_string())),
        )
        .unwrap_err();
        assert!(matches!(
            passive_err,
            ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                ..
            } if committed_watermark == wm
        ));
        assert_eq!(passive.watermark(), wm);
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);

        // Verify mark_diverged and mark_operator_recovery_required update state before returning.
        store.mark_diverged(Some(&mut passive)).unwrap();
        assert_eq!(passive.readiness(), ReplicaReadiness::Diverged);
        store
            .mark_operator_recovery_required(Some(&mut passive))
            .unwrap();
        assert_eq!(
            passive.readiness(),
            ReplicaReadiness::OperatorRecoveryRequired
        );
    }

    #[test]
    fn meta_watermark_epoch_blocks_snapshot_and_deposed_commit_when_fenced_epoch_lags() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "lagging-fenced-epoch").unwrap();

        // Simulate a pre-fix persisted store where watermark reached epoch 5 at index 5
        // while highest_fenced_epoch remained 2.
        let wm5 = SyncWatermark {
            leader_epoch: 5,
            committed_index: 5,
            applied_index: 5,
            last_applied_hash: [0x55; 32],
        };
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store.write_highest_fenced_epoch_rw(&mut wtxn, 2).unwrap();
            store.write_watermark_rw(&mut wtxn, wm5).unwrap();
            wtxn.commit().unwrap();
        }

        // 1. Fresh PassiveReplicaState attempting to install a stale epoch-2 snapshot at index 6
        // MUST be rejected with LeaderEpochRegression { previous: 5, actual: 2 }.
        let mut fresh_passive = PassiveReplicaState::new(2, SyncWatermark::default());
        let stale_snap = SyncWatermark {
            leader_epoch: 2,
            committed_index: 6,
            applied_index: 6,
            last_applied_hash: [0x22; 32],
        };
        assert!(matches!(
            store.install_snapshot_atomic(&mut fresh_passive, stale_snap, |_| Ok(())),
            Err(ReplicationStoreError::Replication(
                ReplicationError::LeaderEpochRegression {
                    previous: 5,
                    actual: 2,
                }
            ))
        ));
        assert_eq!(store.watermark().unwrap(), wm5);

        // 2. Deposed active writer fenced at epoch 2 attempting to commit index 6 MUST be rejected
        // with StaleFence { current_epoch: 5, requested_epoch: 2 }.
        let wm_epoch1_idx5 = SyncWatermark {
            leader_epoch: 1,
            committed_index: 5,
            applied_index: 5,
            last_applied_hash: [0x55; 32],
        };
        let mut deposed_active =
            ActiveReplicatorState::fenced(1, 2, wm_epoch1_idx5, DurabilityPolicy::LocalOnly)
                .unwrap();
        let prep6 = deposed_active.prepare_payload(b"stale".to_vec()).unwrap();
        let proof6 = CommitProof::local_only(2, 6, prep6.record_hash);
        assert!(matches!(
            store.commit_prepared_atomic(&mut deposed_active, prep6, proof6, |_, _| Ok(())),
            Err(ReplicationStoreError::Replication(
                ReplicationError::StaleFence {
                    current_epoch: 5,
                    requested_epoch: 2,
                }
            ))
        ));

        // 3. Valid epoch-5 snapshot install heals highest_fenced_epoch up to 5.
        store
            .install_snapshot_atomic(&mut fresh_passive, wm5, |_| Ok(()))
            .unwrap();
        assert_eq!(store.highest_fenced_epoch().unwrap(), 5);
    }

    #[test]
    fn confirm_ack_merge_sync_failure_returns_sync_after_commit_and_downgrades() {
        let wm = SyncWatermark {
            leader_epoch: 2,
            committed_index: 3,
            applied_index: 3,
            last_applied_hash: [0x33; 32],
        };
        let mut passive = PassiveReplicaState::new(2, wm);
        passive.commit_persisted_state(wm, ReplicaReadiness::FreshReadReplica);

        let err = ReplicatedLmdbStore::reconcile_confirm_sync(
            &mut passive,
            false,
            true,
            true,
            wm,
            wm,
            || Err(LmdbError::Validation("ack-merge fsync failed".to_string())),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                ..
            } if committed_watermark == wm
        ));
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);

        // When passive is ahead at wm4 while merging acks for earlier index 3,
        // SyncAfterCommit is still returned without clobbering passive's newer watermark.
        let wm4 = SyncWatermark {
            leader_epoch: 2,
            committed_index: 4,
            applied_index: 4,
            last_applied_hash: [0x44; 32],
        };
        let mut ahead_passive = PassiveReplicaState::new(2, wm4);
        ahead_passive.commit_persisted_state(wm4, ReplicaReadiness::FreshReadReplica);
        let err_ahead = ReplicatedLmdbStore::reconcile_confirm_sync(
            &mut ahead_passive,
            false,
            true,
            true,
            wm,
            wm,
            || Err(LmdbError::Validation("ack-merge fsync failed".to_string())),
        )
        .unwrap_err();
        assert!(matches!(
            err_ahead,
            ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                ..
            } if committed_watermark == wm
        ));
        assert_eq!(ahead_passive.watermark(), wm4);
        assert_eq!(
            ahead_passive.readiness(),
            ReplicaReadiness::FreshReadReplica
        );

        // When passive is NotReady at meta_wm_after on idempotent confirm,
        // sync_fn() must run and promote passive to FreshReadReplica.
        let mut not_ready = PassiveReplicaState::new(2, wm);
        assert_eq!(not_ready.readiness(), ReplicaReadiness::NotReady);
        let mut synced = false;
        ReplicatedLmdbStore::reconcile_confirm_sync(
            &mut not_ready,
            false,
            false,
            true,
            wm,
            wm,
            || {
                synced = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(
            synced,
            "NotReady passive must invoke sync_fn on idempotent confirm"
        );
        assert_eq!(not_ready.readiness(), ReplicaReadiness::FreshReadReplica);

        // If that sync_fn fails, NotReady downgrades to Stale and returns SyncAfterCommit.
        let mut not_ready_fail = PassiveReplicaState::new(2, wm);
        let err_nr = ReplicatedLmdbStore::reconcile_confirm_sync(
            &mut not_ready_fail,
            false,
            false,
            true,
            wm,
            wm,
            || Err(LmdbError::Validation("not-ready fsync failed".to_string())),
        )
        .unwrap_err();
        assert!(matches!(
            err_nr,
            ReplicationStoreError::SyncAfterCommit {
                committed_watermark,
                ..
            } if committed_watermark == wm
        ));
        assert_eq!(not_ready_fail.readiness(), ReplicaReadiness::Stale);
    }

    #[test]
    fn discard_staged_from_fails_closed_on_corrupt_staged_entry() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "corrupt-discard").unwrap();
        let passive = store.restore_passive_state(2).unwrap();

        let hash1 = compute_record_hash(1, 1, [0; 32], 1, b"v1");
        let prep1 = PreparedRecord {
            leader_epoch: 1,
            index: 1,
            previous_hash: [0; 32],
            record_hash: hash1,
            writer_replica_id: 1,
            payload: b"v1".to_vec(),
        };
        store.stage_prepared_atomic(&passive, &prep1, None).unwrap();

        // Corrupt staged:1 frame in meta_db.
        {
            let mut wtxn = store.env().write_txn().unwrap();
            let key = staged_meta_key(1);
            let mut raw = store.meta_db.get(&wtxn, &key).unwrap().unwrap().to_vec();
            let last = raw.len() - 1;
            raw[last] ^= 0xFF;
            store.meta_db.put(&mut wtxn, &key, &raw).unwrap();
            wtxn.commit().unwrap();
        }

        let err = store.discard_staged_from(1).unwrap_err();
        assert!(err.to_string().contains("BLAKE3"), "got {err}");
        // Corrupt staged key must remain untouched (not silently wiped without tombstone).
        let rtxn = store.env().read_txn().unwrap();
        assert!(
            store
                .meta_db
                .get(&rtxn, &staged_meta_key(1))
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .meta_db
                .get(&rtxn, &discarded_meta_key(1))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn snapshot_install_fails_closed_on_corrupt_staged_entry_above_watermark() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "corrupt-snap-stage").unwrap();
        let mut passive = store.restore_passive_state(2).unwrap();

        let h1 = compute_record_hash(2, 1, [0; 32], 1, b"r1");
        let wm1 = SyncWatermark {
            leader_epoch: 2,
            committed_index: 1,
            applied_index: 1,
            last_applied_hash: h1,
        };
        store
            .install_snapshot_atomic(&mut passive, wm1, |_| Ok(()))
            .unwrap();

        // Corrupt staged:2 above snapshot_watermark.applied_index == 1.
        let h2 = compute_record_hash(2, 2, h1, 1, b"r2");
        let mut bad = encode_prepared_record(&PreparedRecord {
            leader_epoch: 2,
            index: 2,
            previous_hash: h1,
            record_hash: h2,
            writer_replica_id: 1,
            payload: b"r2".to_vec(),
        })
        .unwrap();
        let last = bad.len() - 1;
        bad[last] ^= 0xAA;
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(2), &bad)
                .unwrap();
            wtxn.commit().unwrap();
        }

        let err = store
            .install_snapshot_atomic(&mut passive, wm1, |_| Ok(()))
            .expect_err("corrupt staged entry above snapshot watermark must fail closed");
        assert!(err.to_string().contains("BLAKE3"), "got {err}");
        let rtxn = store.env().read_txn().unwrap();
        assert!(
            store
                .meta_db
                .get(&rtxn, &staged_meta_key(2))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn apply_committed_batch_rejects_epoch_regression_against_staged_and_discarded() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "batch-epoch-reg").unwrap();
        let mut passive = store.restore_passive_state(2).unwrap();

        let h_e3 = compute_record_hash(3, 1, [0; 32], 1, b"e3");
        let staged_e3 = encode_prepared_record(&PreparedRecord {
            leader_epoch: 3,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h_e3,
            writer_replica_id: 1,
            payload: b"e3".to_vec(),
        })
        .unwrap();
        // Inject staged:1 at epoch 3 while highest_fenced_epoch remains 0 so we test
        // the per-record staged/discarded epoch check directly.
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(1), &staged_e3)
                .unwrap();
            wtxn.commit().unwrap();
        }

        let h_e2 = compute_record_hash(2, 1, [0; 32], 1, b"e2");
        let rec_e2 = CommittedRecord {
            leader_epoch: 2,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h_e2,
            writer_replica_id: 1,
            payload: b"e2".to_vec(),
            proof: CommitProof::local_only(2, 1, h_e2),
        };
        let err_s = store
            .apply_committed_batch_atomic(
                &mut passive,
                &CommittedBatch {
                    records: vec![rec_e2.clone()],
                },
                DurabilityPolicy::LocalOnly,
                None,
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert!(
            matches!(
                err_s,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 3,
                    actual: 2,
                })
            ),
            "expected LeaderEpochRegression(3 -> 2) against staged:1, got {err_s:?}"
        );

        // Move staged:1 to discarded:1 at epoch 3 (still with highest_fenced_epoch == 0).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &staged_meta_key(1))
                .unwrap();
            store
                .meta_db
                .put(
                    &mut wtxn,
                    &discarded_meta_key(1),
                    &encode_discarded_entry(3, h_e3),
                )
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err_d = store
            .apply_committed_batch_atomic(
                &mut passive,
                &CommittedBatch {
                    records: vec![rec_e2],
                },
                DurabilityPolicy::LocalOnly,
                None,
                |_, _| Ok(()),
            )
            .unwrap_err();
        assert!(
            matches!(
                err_d,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 3,
                    actual: 2,
                })
            ),
            "expected LeaderEpochRegression(3 -> 2) against discarded:1, got {err_d:?}"
        );
    }

    #[test]
    fn fetch_after_validates_tail_watermark_hash_and_epoch() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "tail-wm-check").unwrap();
        let mut active = store
            .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let rec1 = store
            .execute_active_write(&mut active, b"v1".to_vec(), |_, _| Ok(()))
            .unwrap();
        let rec2 = store
            .execute_active_write(&mut active, b"v2".to_vec(), |_, _| Ok(()))
            .unwrap();

        // Corrupt watermark last_applied_hash while keeping valid BLAKE3 framing.
        let bad_hash_wm = SyncWatermark {
            leader_epoch: rec2.leader_epoch,
            committed_index: rec2.index,
            applied_index: rec2.index,
            last_applied_hash: [0xEE; 32],
        };
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store.write_watermark_rw(&mut wtxn, bad_hash_wm).unwrap();
            wtxn.commit().unwrap();
        }
        let err_hash = store
            .fetch_after_with_byte_limit(SyncWatermark::default(), 10, 64 * 1024)
            .expect_err("mismatched tail hash against watermark must fail closed");
        assert!(err_hash.to_string().contains("tail"), "got {err_hash}");

        // Corrupt watermark leader_epoch while keeping valid hash & index.
        let bad_epoch_wm = SyncWatermark {
            leader_epoch: rec2.leader_epoch + 1,
            committed_index: rec2.index,
            applied_index: rec2.index,
            last_applied_hash: rec2.record_hash,
        };
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store.write_watermark_rw(&mut wtxn, bad_epoch_wm).unwrap();
            wtxn.commit().unwrap();
        }
        let err_epoch = store
            .fetch_after_with_byte_limit(
                SyncWatermark {
                    leader_epoch: rec1.leader_epoch,
                    committed_index: rec1.index,
                    applied_index: rec1.index,
                    last_applied_hash: rec1.record_hash,
                },
                10,
                64 * 1024,
            )
            .expect_err("mismatched tail epoch against watermark must fail closed");
        assert!(err_epoch.to_string().contains("tail"), "got {err_epoch}");
    }

    #[test]
    fn install_snapshot_from_db_rejects_meta_mutation_in_apply_row() {
        let dir = TempDir::new().unwrap();
        let mut config =
            MultiDbStoreConfig::new(["kv", "snap_src"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 2;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "snap-db-meta-guard").unwrap();
        store
            .store()
            .write_transaction(|txn| txn.put("snap_src", b"k1", b"v1"))
            .unwrap();
        let mut passive = store.restore_passive_state(2).unwrap();
        let wm1 = SyncWatermark {
            leader_epoch: 1,
            committed_index: 1,
            applied_index: 1,
            last_applied_hash: [0x11; 32],
        };

        let err = store
            .install_snapshot_from_db_atomic(
                &mut passive,
                wm1,
                "snap_src",
                &["kv"],
                |txn, _k, _v| {
                    let wtxn = store.borrow_wtxn(txn)?;
                    store.write_highest_fenced_epoch_rw(wtxn, 99)
                },
            )
            .expect_err("mutating repl meta inside apply_row must fail closed");
        assert!(
            err.to_string().contains(REPL_META_DB_NAME),
            "expected meta mutation validation error, got {err}"
        );
        assert_eq!(store.highest_fenced_epoch().unwrap(), 0);
        assert_eq!(store.watermark().unwrap(), SyncWatermark::default());
    }

    #[test]
    fn reads_use_single_snapshot_against_concurrent_diverged_commit() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::thread;

        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = Arc::new(ReplicatedLmdbStore::open(dir.path(), config, "read-toctou").unwrap());
        let mut passive = store.restore_passive_state(2).unwrap();
        passive
            .commit_persisted_state(SyncWatermark::default(), ReplicaReadiness::FreshReadReplica);

        let kv_db = {
            let rtxn = store.env().read_txn().unwrap();
            store
                .env()
                .open_database::<Bytes, Bytes>(&rtxn, Some("kv"))
                .unwrap()
                .unwrap()
        };
        {
            let mut wtxn = store.env().write_txn().unwrap();
            kv_db.put(&mut wtxn, b"k", b"clean").unwrap();
            store
                .write_readiness_rw(&mut wtxn, PersistedReadiness::Normal)
                .unwrap();
            wtxn.commit().unwrap();
        }

        let stop = Arc::new(AtomicBool::new(false));
        let stop_w = Arc::clone(&stop);
        let store_w = Arc::clone(&store);
        let writer = thread::spawn(move || {
            let mut diverged = false;
            while !stop_w.load(Ordering::Relaxed) {
                diverged = !diverged;
                let mut wtxn = store_w.env().write_txn().unwrap();
                if diverged {
                    kv_db.put(&mut wtxn, b"k", b"after-diverged").unwrap();
                    store_w
                        .write_readiness_rw(&mut wtxn, PersistedReadiness::Diverged)
                        .unwrap();
                } else {
                    kv_db.put(&mut wtxn, b"k", b"clean").unwrap();
                    store_w
                        .write_readiness_rw(&mut wtxn, PersistedReadiness::Normal)
                        .unwrap();
                }
                wtxn.commit().unwrap();
            }
        });

        for i in 0..8_000 {
            let res = match i % 4 {
                0 => store.read("kv", b"k"),
                1 => store.read_transaction(|txn| txn.get("kv", b"k")),
                2 => store.read_as_passive(&passive, "kv", b"k"),
                _ => store.read_transaction_as_passive(&passive, |txn| txn.get("kv", b"k")),
            };
            if let Ok(val) = res {
                assert_ne!(
                    val.as_deref(),
                    Some(b"after-diverged".as_slice()),
                    "TOCTOU violated at iter {i}: read saw data committed with PersistedReadiness::Diverged"
                );
            }
        }

        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
    }

    #[test]
    fn tombstone_and_delete_staged_preserves_higher_epoch_discarded_and_rejects_same_epoch_mismatch()
     {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "tombstone-epoch-guard").unwrap();

        let h_e2 = compute_record_hash(2, 1, [0; 32], 1, b"e2");
        let h_e3 = compute_record_hash(3, 1, [0; 32], 1, b"e3");
        let staged_e2 = encode_prepared_record(&PreparedRecord {
            leader_epoch: 2,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h_e2,
            writer_replica_id: 1,
            payload: b"e2".to_vec(),
        })
        .unwrap();

        // Case 1: existing discarded:1 at epoch=3 must NOT be downgraded by staged:1 at epoch=2.
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(1), &staged_e2)
                .unwrap();
            store
                .meta_db
                .put(
                    &mut wtxn,
                    &discarded_meta_key(1),
                    &encode_discarded_entry(3, h_e3),
                )
                .unwrap();
            let count = store
                .tombstone_and_delete_staged_rw(&mut wtxn, 1, 0)
                .expect("lower-epoch staged entry must keep higher-epoch discarded tombstone");
            assert_eq!(count, 1);
            wtxn.commit().unwrap();
        }
        {
            let rtxn = store.env().read_txn().unwrap();
            assert!(
                store
                    .meta_db
                    .get(&rtxn, &staged_meta_key(1))
                    .unwrap()
                    .is_none()
            );
            let raw_disc = store
                .meta_db
                .get(&rtxn, &discarded_meta_key(1))
                .unwrap()
                .expect("higher-epoch discarded tombstone must remain");
            assert_eq!(decode_discarded_entry(raw_disc).unwrap(), (3, h_e3));
        }

        // Case 2: same-epoch hash mismatch between staged:1 and discarded:1 must fail closed.
        let h_e2_other = compute_record_hash(2, 1, [0; 32], 2, b"e2-other");
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(1), &staged_e2)
                .unwrap();
            store
                .meta_db
                .put(
                    &mut wtxn,
                    &discarded_meta_key(1),
                    &encode_discarded_entry(2, h_e2_other),
                )
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err = {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .tombstone_and_delete_staged_rw(&mut wtxn, 1, 0)
                .expect_err("same-epoch hash mismatch in discarded:1 must fail closed")
        };
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "expected LmdbError::Validation, got {err:?}"
        );
        {
            let rtxn = store.env().read_txn().unwrap();
            assert!(
                store
                    .meta_db
                    .get(&rtxn, &staged_meta_key(1))
                    .unwrap()
                    .is_some()
            );
            let raw_disc = store
                .meta_db
                .get(&rtxn, &discarded_meta_key(1))
                .unwrap()
                .unwrap();
            assert_eq!(decode_discarded_entry(raw_disc).unwrap(), (2, h_e2_other));
        }
    }

    #[test]
    fn earliest_available_index_and_fetch_after_fail_closed_on_corrupt_log_key_zero_at_genesis() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "corrupt-key-zero").unwrap();

        // Inject invalid key 0 into log_db while meta is still at genesis (0, 0).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .log_db
                .put(&mut wtxn, &0_u64.to_be_bytes(), b"corrupt")
                .unwrap();
            wtxn.commit().unwrap();
        }

        let err = {
            let rtxn = store.env().read_txn().unwrap();
            let meta = store.read_meta(&rtxn).unwrap();
            assert_eq!(meta.watermark.committed_index, 0);
            assert_eq!(meta.min_retained_index, 0);
            store
                .earliest_available_index(&rtxn, meta)
                .expect_err("log key 0 at genesis must fail closed")
        };
        assert!(
            matches!(err, LmdbError::Validation(ref msg) if msg == "corrupt replication log: invalid record index 0"),
            "unexpected error: {err:?}"
        );

        let fetch_err = store
            .fetch_after(SyncWatermark::default(), 10)
            .expect_err("fetch_after must fail closed on corrupt log key 0 at genesis");
        assert!(
            fetch_err
                .to_string()
                .contains("corrupt replication log: invalid record index 0"),
            "unexpected fetch_after error: {fetch_err}"
        );
    }

    #[test]
    fn commit_prepared_rejects_epoch_regression_against_staged_and_discarded() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "active-epoch-reg").unwrap();
        let mut active = store
            .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
            .unwrap();

        let h_e3 = compute_record_hash(3, 1, [0; 32], 1, b"e3");
        let staged_e3 = encode_prepared_record(&PreparedRecord {
            leader_epoch: 3,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h_e3,
            writer_replica_id: 1,
            payload: b"e3".to_vec(),
        })
        .unwrap();
        // Inject staged:1 at epoch 3 while highest_fenced_epoch stays 2.
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(1), &staged_e3)
                .unwrap();
            wtxn.commit().unwrap();
        }

        let err_s = store
            .execute_active_write(&mut active, b"e2".to_vec(), |_, _| Ok(()))
            .expect_err("active write at epoch 2 must reject staged:1 at epoch 3");
        assert!(
            matches!(
                err_s,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 3,
                    actual: 2,
                })
            ),
            "expected LeaderEpochRegression(3 -> 2) against staged:1, got {err_s:?}"
        );

        // Move staged:1 to discarded:1 at epoch 3 (still with highest_fenced_epoch == 2).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &staged_meta_key(1))
                .unwrap();
            store
                .meta_db
                .put(
                    &mut wtxn,
                    &discarded_meta_key(1),
                    &encode_discarded_entry(3, h_e3),
                )
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err_d = store
            .execute_active_write(&mut active, b"e2".to_vec(), |_, _| Ok(()))
            .expect_err("active write at epoch 2 must reject discarded:1 at epoch 3");
        assert!(
            matches!(
                err_d,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 3,
                    actual: 2,
                })
            ),
            "expected LeaderEpochRegression(3 -> 2) against discarded:1, got {err_d:?}"
        );
    }

    #[test]
    fn domain_callbacks_cannot_tamper_with_meta_subkeys_or_log_entries() {
        let dir = TempDir::new().unwrap();
        let mut config =
            MultiDbStoreConfig::new(["kv", "snap_src"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 2;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "internal-db-guard").unwrap();
        let mut active = store
            .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
            .unwrap();

        // Populate 3 committed records so index 2 is an interior log entry.
        for i in 1..=3_u64 {
            let k = format!("k{i}");
            let v = format!("v{i}");
            store
                .execute_active_write(&mut active, v.as_bytes().to_vec(), |txn, _| {
                    txn.put("kv", k.as_bytes(), v.as_bytes())
                })
                .unwrap();
        }

        // Plant a discarded tombstone at index 30 so deletion tampering can be tested.
        let disc_key = discarded_meta_key(30);
        let disc_val = encode_discarded_entry(1, [0xAA; 32]);
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store.meta_db.put(&mut wtxn, &disc_key, &disc_val).unwrap();
            wtxn.commit().unwrap();
        }
        let log_key_2 = 2_u64.to_be_bytes();
        let orig_log_2 = {
            let rtxn = store.env().read_txn().unwrap();
            store
                .log_db
                .get(&rtxn, &log_key_2)
                .unwrap()
                .unwrap()
                .to_vec()
        };

        let read_kv = |k: &[u8]| {
            store
                .store()
                .read_transaction(|txn| txn.get("kv", k))
                .unwrap()
        };

        // 1. Forging `staged:42` in `REPL_META_DB_NAME` inside `execute_active_write` fails closed.
        let err = store
            .execute_active_write(&mut active, b"v4".to_vec(), |txn, _| {
                txn.put("kv", b"k4", b"v4")?;
                let wtxn = txn.write_txn_for(store.env()).expect("same env");
                store
                    .meta_db
                    .put(wtxn, &staged_meta_key(42), b"forged-staged")
                    .map_err(|source| LmdbError::Heed {
                        context: "inject staged".to_string(),
                        source,
                    })
            })
            .expect_err("forging staged:42 must fail closed");
        assert!(
            err.to_string().contains(REPL_META_DB_NAME),
            "expected REPL_META_DB_NAME error, got {err}"
        );
        assert_eq!(read_kv(b"k4"), None);
        assert!(store.list_staged_prepared().unwrap().is_empty());

        // 2. Deleting `discarded:30` inside `execute_active_write` fails closed and rolls back.
        let err = store
            .execute_active_write(&mut active, b"v4".to_vec(), |txn, _| {
                txn.put("kv", b"k4", b"v4")?;
                let wtxn = txn.write_txn_for(store.env()).expect("same env");
                store
                    .meta_db
                    .delete(wtxn, &disc_key)
                    .map(|_| ())
                    .map_err(|source| LmdbError::Heed {
                        context: "delete discarded".to_string(),
                        source,
                    })
            })
            .expect_err("deleting discarded tombstone must fail closed");
        assert!(
            err.to_string().contains(REPL_META_DB_NAME),
            "expected REPL_META_DB_NAME error, got {err}"
        );
        {
            let rtxn = store.env().read_txn().unwrap();
            assert_eq!(
                store.meta_db.get(&rtxn, &disc_key).unwrap(),
                Some(disc_val.as_slice())
            );
        }

        // 3. Injecting `REPL_LOG_DB_NAME[999]` inside `execute_active_write` fails closed.
        let err = store
            .execute_active_write(&mut active, b"v4".to_vec(), |txn, _| {
                txn.put("kv", b"k4", b"v4")?;
                let wtxn = txn.write_txn_for(store.env()).expect("same env");
                store
                    .log_db
                    .put(wtxn, &999_u64.to_be_bytes(), b"rogue-log-entry")
                    .map_err(|source| LmdbError::Heed {
                        context: "inject log".to_string(),
                        source,
                    })
            })
            .expect_err("injecting log[999] must fail closed");
        assert!(
            err.to_string().contains(REPL_LOG_DB_NAME),
            "expected REPL_LOG_DB_NAME error, got {err}"
        );
        assert_eq!(read_kv(b"k4"), None);
        {
            let rtxn = store.env().read_txn().unwrap();
            assert_eq!(
                store.log_db.get(&rtxn, &999_u64.to_be_bytes()).unwrap(),
                None
            );
        }

        // 4. Same-length in-place bit-flip of interior `REPL_LOG_DB_NAME[2]` fails closed.
        let mut flipped_log_2 = orig_log_2.clone();
        *flipped_log_2.last_mut().unwrap() ^= 0x01;
        let err = store
            .execute_active_write(&mut active, b"v4".to_vec(), |txn, _| {
                txn.put("kv", b"k4", b"v4")?;
                let wtxn = txn.write_txn_for(store.env()).expect("same env");
                store
                    .log_db
                    .put(wtxn, &log_key_2, &flipped_log_2)
                    .map_err(|source| LmdbError::Heed {
                        context: "flip interior log".to_string(),
                        source,
                    })
            })
            .expect_err("in-place overwrite of interior log[2] must fail closed");
        assert!(
            err.to_string().contains(REPL_LOG_DB_NAME),
            "expected REPL_LOG_DB_NAME error, got {err}"
        );
        {
            let rtxn = store.env().read_txn().unwrap();
            assert_eq!(
                store.log_db.get(&rtxn, &log_key_2).unwrap(),
                Some(orig_log_2.as_slice())
            );
        }

        // 5. Passive `apply_committed_batch_atomic`, `confirm_staged_committed_atomic`, and
        //    `install_snapshot_from_db_atomic` also reject meta/log tampering and roll back.
        let mut passive = store.restore_passive_state(2).unwrap();
        let wm3 = store.watermark().unwrap();
        let p4_hash = compute_record_hash(1, 4, wm3.last_applied_hash, 1, b"v4");
        let p4 = PreparedRecord {
            leader_epoch: 1,
            index: 4,
            previous_hash: wm3.last_applied_hash,
            record_hash: p4_hash,
            writer_replica_id: 1,
            payload: b"v4".to_vec(),
        };
        let c4 = p4
            .clone()
            .into_committed(CommitProof::from_ack_replicas(1, 4, p4_hash, [1, 2]));
        let batch = CommittedBatch {
            records: vec![c4.clone()],
        };

        let err = store
            .apply_committed_batch_atomic(
                &mut passive,
                &batch,
                DurabilityPolicy::LocalOnly,
                None,
                |txn, _| {
                    txn.put("kv", b"k4", b"v4")?;
                    let wtxn = txn.write_txn_for(store.env()).expect("same env");
                    store
                        .log_db
                        .put(wtxn, &log_key_2, &flipped_log_2)
                        .map_err(|source| LmdbError::Heed {
                            context: "flip interior log in batch".to_string(),
                            source,
                        })
                },
            )
            .expect_err("batch apply tampering log[2] must fail closed");
        assert!(err.to_string().contains(REPL_LOG_DB_NAME), "got {err}");
        assert_eq!(read_kv(b"k4"), None);

        store.stage_prepared_atomic(&passive, &p4, None).unwrap();
        let err = store
            .confirm_staged_committed_atomic(
                &mut passive,
                &c4,
                DurabilityPolicy::LocalOnly,
                None,
                |txn, _| {
                    txn.put("kv", b"k4", b"v4")?;
                    let wtxn = txn.write_txn_for(store.env()).expect("same env");
                    store
                        .meta_db
                        .delete(wtxn, &disc_key)
                        .map(|_| ())
                        .map_err(|source| LmdbError::Heed {
                            context: "delete discarded in confirm".to_string(),
                            source,
                        })
                },
            )
            .expect_err("confirm_staged deleting discarded:30 must fail closed");
        assert!(err.to_string().contains(REPL_META_DB_NAME), "got {err}");
        assert_eq!(read_kv(b"k4"), None);

        store
            .store()
            .write_transaction(|txn| txn.put("snap_src", b"sk1", b"sv1"))
            .unwrap();
        let wm5 = SyncWatermark {
            leader_epoch: 2,
            committed_index: 5,
            applied_index: 5,
            last_applied_hash: [0x55; 32],
        };
        let err = store
            .install_snapshot_from_db_atomic(&mut passive, wm5, "snap_src", &["kv"], |txn, k, v| {
                txn.put("kv", k, v)?;
                let wtxn = txn.write_txn_for(store.env()).expect("same env");
                store
                    .log_db
                    .put(wtxn, &999_u64.to_be_bytes(), b"rogue-snap-log")
                    .map_err(|source| LmdbError::Heed {
                        context: "inject log in snap_from_db".to_string(),
                        source,
                    })
            })
            .expect_err("install_snapshot_from_db mutating log must fail closed");
        assert!(err.to_string().contains(REPL_LOG_DB_NAME), "got {err}");
        assert_eq!(read_kv(b"sk1"), None);
        assert_eq!(store.watermark().unwrap(), wm3);
    }

    #[test]
    fn confirm_staged_merges_historical_acks_across_epochs_without_regressing_fence() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "historical-ack-merge").unwrap();
        let membership = ClusterMembership::new([1, 2, 3]).unwrap();
        let mut passive = store.restore_passive_state(2).unwrap();

        // Stage and commit record 1 at epoch 1 with acks {1, 2}.
        let h1 = compute_record_hash(1, 1, [0; 32], 1, b"v1");
        let p1 = PreparedRecord {
            leader_epoch: 1,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h1,
            writer_replica_id: 1,
            payload: b"v1".to_vec(),
        };
        store
            .stage_prepared_atomic(&passive, &p1, Some(&membership))
            .unwrap();
        let c1_initial =
            p1.clone()
                .into_committed(CommitProof::from_ack_replicas(1, 1, h1, [1, 2]));
        store
            .confirm_staged_committed_atomic(
                &mut passive,
                &c1_initial,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
                Some(&membership),
                |txn, _| txn.put("kv", b"k1", b"v1"),
            )
            .unwrap();
        assert_eq!(store.highest_fenced_epoch().unwrap(), 1);

        // Fence the node to epoch 3 (highest_fenced_epoch == 3 > c1.leader_epoch == 1).
        let _active = store
            .fence_active(1, 3, DurabilityPolicy::LocalOnly, Some(membership.clone()))
            .unwrap();
        assert_eq!(store.highest_fenced_epoch().unwrap(), 3);
        let mut passive_after_fence = store.restore_passive_state(2).unwrap();

        // Deliver the same already-committed record from epoch 1 with additional ack replica 3.
        let c1_more_acks =
            p1.clone()
                .into_committed(CommitProof::from_ack_replicas(1, 1, h1, [1, 2, 3]));
        let domain_invoked = AtomicBool::new(false);
        store
            .confirm_staged_committed_atomic(
                &mut passive_after_fence,
                &c1_more_acks,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
                Some(&membership),
                |_, _| {
                    domain_invoked.store(true, Ordering::SeqCst);
                    Ok(())
                },
            )
            .expect("historical ack merge for identical already-committed record must succeed");
        assert!(
            !domain_invoked.load(Ordering::SeqCst),
            "idempotent historical ack merge must not re-run apply_domain"
        );
        assert_eq!(
            store.highest_fenced_epoch().unwrap(),
            3,
            "historical ack merge must never regress highest_fenced_epoch"
        );
        let stored = store.read_log_record(1).unwrap().expect("record 1 present");
        assert_eq!(stored.proof.ack_replicas, BTreeSet::from([1, 2, 3]));
        assert_eq!(stored.proof.durable_ack_count, 3);

        // A conflicting record at index 1 from fenced epoch 1 must still return LeaderEpochRegression.
        let bad_hash = compute_record_hash(1, 1, [0; 32], 1, b"conflicting-v1");
        let bad_record = PreparedRecord {
            leader_epoch: 1,
            index: 1,
            previous_hash: [0; 32],
            record_hash: bad_hash,
            writer_replica_id: 1,
            payload: b"conflicting-v1".to_vec(),
        }
        .into_committed(CommitProof::from_ack_replicas(1, 1, bad_hash, [1, 2]));
        let err = store
            .confirm_staged_committed_atomic(
                &mut passive_after_fence,
                &bad_record,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
                Some(&membership),
                |_, _| Ok(()),
            )
            .expect_err(
                "conflicting record from fenced epoch must fail with LeaderEpochRegression",
            );
        assert!(
            matches!(
                err,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 3,
                    actual: 1,
                })
            ),
            "expected LeaderEpochRegression(3 -> 1), got {err:?}"
        );
    }

    #[test]
    fn install_snapshot_scans_all_staged_and_discarded_entries_for_epoch_and_corruption() {
        let dir = TempDir::new().unwrap();
        let mut config =
            MultiDbStoreConfig::new(["kv", "snap_src"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 2;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "snap-scan-all-entries").unwrap();
        store
            .store()
            .write_transaction(|txn| txn.put("snap_src", b"sk", b"sv"))
            .unwrap();
        let mut passive = store.restore_passive_state(2).unwrap();

        let wm0 = SyncWatermark::default();
        let wm2_e3 = SyncWatermark {
            leader_epoch: 3,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: [0x22; 32],
        };

        let h1_e5 = compute_record_hash(5, 1, [0; 32], 1, b"s1");
        let staged_1_e5 = encode_prepared_record(&PreparedRecord {
            leader_epoch: 5,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h1_e5,
            writer_replica_id: 1,
            payload: b"s1".to_vec(),
        })
        .unwrap();
        let h3_e5 = compute_record_hash(5, 3, [0x11; 32], 1, b"s3");
        let staged_3_e5 = encode_prepared_record(&PreparedRecord {
            leader_epoch: 5,
            index: 3,
            previous_hash: [0x11; 32],
            record_hash: h3_e5,
            writer_replica_id: 1,
            payload: b"s3".to_vec(),
        })
        .unwrap();

        // 1a. staged:1 at epoch 5 blocks both genesis (epoch=0, idx=0) and (epoch=3, idx=2).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(1), &staged_1_e5)
                .unwrap();
            wtxn.commit().unwrap();
        }
        assert_eq!(store.highest_fenced_epoch().unwrap(), 0);
        assert_eq!(store.watermark().unwrap(), wm0);
        for target in [wm0, wm2_e3] {
            let err = store
                .install_snapshot_atomic(&mut passive, target, |_| Ok(()))
                .expect_err("staged:1 at epoch 5 must block lower-epoch snapshot");
            assert!(
                matches!(
                    err,
                    ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                        previous: 5,
                        actual,
                    }) if actual == target.leader_epoch
                ),
                "expected LeaderEpochRegression(5 -> {}), got {err:?}",
                target.leader_epoch
            );
        }
        {
            let rtxn = store.env().read_txn().unwrap();
            assert!(
                store
                    .meta_db
                    .get(&rtxn, &staged_meta_key(1))
                    .unwrap()
                    .is_some()
            );
        }

        // 1b. discarded:1 at epoch 5 blocks both genesis (epoch=0, idx=0) and (epoch=3, idx=2).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &staged_meta_key(1))
                .unwrap();
            store
                .meta_db
                .put(
                    &mut wtxn,
                    &discarded_meta_key(1),
                    &encode_discarded_entry(5, h1_e5),
                )
                .unwrap();
            wtxn.commit().unwrap();
        }
        for target in [wm0, wm2_e3] {
            let err = store
                .install_snapshot_atomic(&mut passive, target, |_| Ok(()))
                .expect_err("discarded:1 at epoch 5 must block lower-epoch snapshot");
            assert!(
                matches!(
                    err,
                    ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                        previous: 5,
                        actual,
                    }) if actual == target.leader_epoch
                ),
                "expected LeaderEpochRegression(5 -> {}), got {err:?}",
                target.leader_epoch
            );
        }
        {
            let rtxn = store.env().read_txn().unwrap();
            assert!(
                store
                    .meta_db
                    .get(&rtxn, &discarded_meta_key(1))
                    .unwrap()
                    .is_some()
            );
        }

        // 2a. staged:3 at epoch 5 blocks snapshot at (epoch=3, idx=2).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &discarded_meta_key(1))
                .unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(3), &staged_3_e5)
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err = store
            .install_snapshot_atomic(&mut passive, wm2_e3, |_| Ok(()))
            .expect_err("staged:3 at epoch 5 must block snapshot at (3, 2)");
        assert!(
            matches!(
                err,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 5,
                    actual: 3,
                })
            ),
            "expected LeaderEpochRegression(5 -> 3), got {err:?}"
        );

        // 2b. discarded:3 at epoch 5 blocks snapshot at (epoch=3, idx=2).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &staged_meta_key(3))
                .unwrap();
            store
                .meta_db
                .put(
                    &mut wtxn,
                    &discarded_meta_key(3),
                    &encode_discarded_entry(5, h3_e5),
                )
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err = store
            .install_snapshot_atomic(&mut passive, wm2_e3, |_| Ok(()))
            .expect_err("discarded:3 at epoch 5 must block snapshot at (3, 2)");
        assert!(
            matches!(
                err,
                ReplicationStoreError::Replication(ReplicationError::LeaderEpochRegression {
                    previous: 5,
                    actual: 3,
                })
            ),
            "expected LeaderEpochRegression(5 -> 3), got {err:?}"
        );

        // 3a. Corrupt staged:1 BLAKE3 checksum fails closed for both snapshot entrypoints at (epoch=2, idx=2).
        let wm2_e2 = SyncWatermark {
            leader_epoch: 2,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: [0x22; 32],
        };
        let mut corrupt_staged_1 = staged_1_e5;
        let last = corrupt_staged_1.len() - 1;
        corrupt_staged_1[last] ^= 0x5A;
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &discarded_meta_key(3))
                .unwrap();
            store
                .meta_db
                .put(&mut wtxn, &staged_meta_key(1), &corrupt_staged_1)
                .unwrap();
            wtxn.commit().unwrap();
        }
        for err in [
            store
                .install_snapshot_atomic(&mut passive, wm2_e2, |_| Ok(()))
                .expect_err("install_snapshot_atomic must reject corrupt staged:1"),
            store
                .install_snapshot_from_db_atomic(
                    &mut passive,
                    wm2_e2,
                    "snap_src",
                    &["kv"],
                    |txn, k, v| txn.put("kv", k, v),
                )
                .expect_err("install_snapshot_from_db_atomic must reject corrupt staged:1"),
        ] {
            assert!(
                matches!(err, ReplicationStoreError::Lmdb(LmdbError::Validation(_))),
                "expected Validation error, got {err:?}"
            );
        }
        {
            let rtxn = store.env().read_txn().unwrap();
            assert!(
                store
                    .meta_db
                    .get(&rtxn, &staged_meta_key(1))
                    .unwrap()
                    .is_some()
            );
        }

        // 3b. Corrupt discarded:1 BLAKE3 checksum fails closed for both snapshot entrypoints at (epoch=2, idx=2).
        let mut corrupt_disc_1 = encode_discarded_entry(2, [0xAA; 32]);
        let last = corrupt_disc_1.len() - 1;
        corrupt_disc_1[last] ^= 0x5A;
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .meta_db
                .delete(&mut wtxn, &staged_meta_key(1))
                .unwrap();
            store
                .meta_db
                .put(&mut wtxn, &discarded_meta_key(1), &corrupt_disc_1)
                .unwrap();
            wtxn.commit().unwrap();
        }
        for err in [
            store
                .install_snapshot_atomic(&mut passive, wm2_e2, |_| Ok(()))
                .expect_err("install_snapshot_atomic must reject corrupt discarded:1"),
            store
                .install_snapshot_from_db_atomic(
                    &mut passive,
                    wm2_e2,
                    "snap_src",
                    &["kv"],
                    |txn, k, v| txn.put("kv", k, v),
                )
                .expect_err("install_snapshot_from_db_atomic must reject corrupt discarded:1"),
        ] {
            assert!(
                matches!(err, ReplicationStoreError::Lmdb(LmdbError::Validation(_))),
                "expected Validation error, got {err:?}"
            );
        }
        {
            let rtxn = store.env().read_txn().unwrap();
            assert!(
                store
                    .meta_db
                    .get(&rtxn, &discarded_meta_key(1))
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    fn fetch_after_detects_missing_tail_record_below_committed_index() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store = ReplicatedLmdbStore::open(dir.path(), config, "missing-tail-record").unwrap();
        let mut active = store
            .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        for i in 1_u8..=3 {
            store
                .execute_active_write(&mut active, vec![i], |txn, _| txn.put("kv", &[i], &[i]))
                .unwrap();
        }
        assert_eq!(store.watermark().unwrap().committed_index, 3);

        // Delete record 3 directly from log_db so last_index (2) < committed_index (3).
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .log_db
                .delete(&mut wtxn, &3_u64.to_be_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }

        for max_records in [0_u16, 1_u16] {
            let err = store
                .fetch_after_with_byte_limit(SyncWatermark::default(), max_records, 64 * 1024)
                .expect_err("fetch_after must fail closed on missing tail record");
            assert!(
                matches!(
                    &err,
                    ReplicationStoreError::Lmdb(LmdbError::Validation(msg))
                        if msg.contains("missing tail record")
                ),
                "max_records={max_records}: expected Validation containing 'missing tail record', got {err:?}"
            );
        }
    }

    #[test]
    fn fetch_after_max_records_zero_detects_missing_interior_record() {
        let dir = TempDir::new().unwrap();
        let mut config = MultiDbStoreConfig::new(["kv"]).with_durability(DurabilityMode::NoSync);
        config.max_dbs = 1;
        let store =
            ReplicatedLmdbStore::open(dir.path(), config, "missing-interior-record").unwrap();
        let mut active = store
            .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let rec1 = store
            .execute_active_write(&mut active, vec![1], |txn, _| txn.put("kv", &[1], &[1]))
            .unwrap();
        for i in 2_u8..=3 {
            store
                .execute_active_write(&mut active, vec![i], |txn, _| txn.put("kv", &[i], &[i]))
                .unwrap();
        }
        let wm1 = SyncWatermark {
            leader_epoch: rec1.leader_epoch,
            committed_index: rec1.index,
            applied_index: rec1.index,
            last_applied_hash: rec1.record_hash,
        };

        // Delete interior record 2 from log_db.
        {
            let mut wtxn = store.env().write_txn().unwrap();
            store
                .log_db
                .delete(&mut wtxn, &2_u64.to_be_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }

        let err = store
            .fetch_after_with_byte_limit(wm1, 0, 64 * 1024)
            .expect_err("fetch_after(wm1, 0) must fail closed on missing interior record 2");
        assert!(
            matches!(
                &err,
                ReplicationStoreError::Lmdb(LmdbError::Validation(msg))
                    if msg.contains("missing record at index 2")
            ),
            "expected Validation containing 'missing record at index 2', got {err:?}"
        );
    }
}
