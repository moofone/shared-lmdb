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

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::Path;

use heed::types::{Bytes, DecodeIgnore};
use thiserror::Error;

use crate::replication::{
    ActiveReplicatorState, ClusterMembership, CommitProof, CommittedBatch, CommittedRecord,
    DEFAULT_MAX_FETCH_BATCH_BYTES, DurabilityPolicy, FetchOutcome, InFlightCommitGuard,
    LeaderEpoch, LogHash, LogIndex, PassiveReplicaState, PreparedRecord, ReplicaAck, ReplicaId,
    ReplicaReadiness, ReplicationError, ReplicationTransport, SyncWatermark, ValidatedBatch,
    compute_record_hash, is_passive_apply_eligible, same_record_identity,
    validate_commit_proof_with_policy, validate_committed_batch,
    validate_committed_batch_with_membership, validate_fetch_next_link, validate_fetch_watermark,
    validate_membership_durability, validate_record_hash, validate_record_link,
    validate_watermark_invariants,
};
use crate::{
    DurabilityMode, LmdbError, LmdbMultiDbReadTxn, LmdbMultiDbStore, LmdbMultiDbWriteTxn,
    MultiDbStoreConfig,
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

const MAGIC_EPOCH: [u8; 4] = *b"RLEP";
const MAGIC_WATERMARK: [u8; 4] = *b"RLWM";
const MAGIC_READINESS: [u8; 4] = *b"RLRD";
const MAGIC_MIN_RETAINED: [u8; 4] = *b"RLMR";
const MAGIC_COMMITTED: [u8; 4] = *b"RLCR";
const MAGIC_PREPARED: [u8; 4] = *b"RLPR";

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
        self.ensure_read_eligible()?;
        Ok(self.store.read(db_name, key)?)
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
        self.ensure_read_eligible()?;
        Ok(self.store.read_transaction(f)?)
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
        self.ensure_passive_read_eligible(passive)?;
        Ok(self.store.read(db_name, key)?)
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
        self.ensure_passive_read_eligible(passive)?;
        Ok(self.store.read_transaction(f)?)
    }

    fn ensure_passive_read_eligible(
        &self,
        passive: &PassiveReplicaState,
    ) -> Result<(), ReplicationStoreError> {
        let readiness = self.effective_passive_readiness(passive)?;
        if readiness != ReplicaReadiness::FreshReadReplica {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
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
    /// error state (`Diverged` / `OperatorRecoveryRequired`) onto `passive`.
    pub fn effective_passive_readiness(
        &self,
        passive: &PassiveReplicaState,
    ) -> Result<ReplicaReadiness, LmdbError> {
        Ok(self
            .persisted_readiness()?
            .as_replica_readiness()
            .unwrap_or_else(|| passive.readiness()))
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
        self.persist_readiness(PersistedReadiness::Diverged, || {
            if let Some(state) = passive {
                state.mark_diverged();
            }
        })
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
        let current_epoch = meta.highest_fenced_epoch.max(meta.watermark.leader_epoch);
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
    /// one atomic LMDB write transaction, calls `sync_if_needed()`, and returns
    /// the number of deleted entries.
    pub fn discard_staged_from(&self, min_index: LogIndex) -> Result<usize, LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open discard_staged_from write txn".to_string(),
            source,
        })?;
        let deleted = self.clear_staged_in_range_rw(&mut wtxn, Some(min_index), None)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit discard_staged_from".to_string(),
            source,
        })?;
        self.sync_if_needed()?;
        Ok(deleted)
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
                if meta.highest_fenced_epoch > active_epoch {
                    return Err(ReplicationError::StaleFence {
                        current_epoch: meta.highest_fenced_epoch,
                        requested_epoch: active_epoch,
                    }
                    .into());
                }
                if meta.watermark.committed_index != active_wm.committed_index
                    || meta.watermark.applied_index != active_wm.applied_index
                    || meta.watermark.last_applied_hash != active_wm.last_applied_hash
                {
                    return Err(ReplicationError::WatermarkDiverged {
                        local_index: meta.watermark.committed_index,
                        remote_index: active_wm.committed_index,
                    }
                    .into());
                }
                Ok(())
            },
            |txn| apply_domain(txn, &prepared),
            |wtxn| {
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
        if prepared.leader_epoch < meta.highest_fenced_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: meta.highest_fenced_epoch,
                actual: prepared.leader_epoch,
            }
            .into());
        }

        let needs_epoch_update = prepared.leader_epoch > meta.highest_fenced_epoch;
        if let Some(raw) =
            self.meta_db
                .get(&wtxn, &staged_key)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed reading existing staged proposal {}", prepared.index),
                    source,
                })?
        {
            let existing = decode_prepared_record(raw, Some(prepared.index))?;
            if existing == *prepared {
                if needs_epoch_update {
                    self.write_highest_fenced_epoch_rw(&mut wtxn, prepared.leader_epoch)?;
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
            if prepared.leader_epoch <= existing.leader_epoch {
                return Err(ReplicationError::ConflictingRecord {
                    index: prepared.index,
                }
                .into());
            }
        }

        if needs_epoch_update {
            self.write_highest_fenced_epoch_rw(&mut wtxn, prepared.leader_epoch)?;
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

        let mut apply_domain = Some(apply_domain);
        let mut applied_new = false;
        let mut needs_sync = false;
        let mut meta_wm_after = SyncWatermark::default();

        self.store
            .write_transaction_with_err::<(), ReplicationStoreError, _>(|txn| {
                let (pre_meta, pre_staged) = {
                    let wtxn = self.borrow_wtxn(txn)?;
                    let meta = self.read_meta(wtxn)?;
                    meta_wm_after = meta.watermark;
                    if let Some(readiness) = meta.readiness.as_replica_readiness() {
                        return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
                    }
                    if record.leader_epoch < meta.highest_fenced_epoch {
                        return Err(ReplicationError::LeaderEpochRegression {
                            previous: meta.highest_fenced_epoch,
                            actual: record.leader_epoch,
                        }
                        .into());
                    }
                    let pre_staged = match self
                        .meta_db
                        .get(wtxn, &staged_key)
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed reading staged proposal {}", record.index),
                            source,
                        })? {
                        Some(raw) => {
                            let staged = decode_prepared_record(raw, Some(record.index))?;
                            if !staged.matches_committed(record) {
                                return Err(ReplicationError::ConflictingRecord {
                                    index: record.index,
                                }
                                .into());
                            }
                            if !is_passive_apply_eligible(passive_readiness) {
                                return Err(ReplicationError::ReplicaNotEligible {
                                    readiness: passive_readiness,
                                }
                                .into());
                            }
                            if !passive_wm.is_fresh() {
                                return Err(ReplicationError::StaleLocalWatermark {
                                    committed_index: passive_wm.committed_index,
                                    applied_index: passive_wm.applied_index,
                                }
                                .into());
                            }
                            if meta.watermark != passive_wm {
                                return Err(ReplicationError::WatermarkDiverged {
                                    local_index: meta.watermark.committed_index,
                                    remote_index: passive_wm.committed_index,
                                }
                                .into());
                            }
                            let expected_index = passive_wm.committed_index.checked_add(1).ok_or(
                                ReplicationError::LogIndexOverflow {
                                    index: passive_wm.committed_index,
                                },
                            )?;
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
                            Some(raw.to_vec())
                        }
                        None => {
                            if !is_passive_apply_eligible(passive_readiness) {
                                return Err(ReplicationError::ReplicaNotEligible {
                                    readiness: passive_readiness,
                                }
                                .into());
                            }
                            let Some(existing) = self.read_log_record_txn(wtxn, record.index)?
                            else {
                                if record.index < meta.min_retained_index
                                    && record.index <= meta.watermark.committed_index
                                {
                                    return Err(LmdbError::Validation(format!(
                                        "cannot idempotently verify committed record {}: compacted below min_retained_index {}",
                                        record.index, meta.min_retained_index
                                    ))
                                    .into());
                                }
                                return Err(LmdbError::Validation(format!(
                                    "no staged prepared record found for index {}",
                                    record.index
                                ))
                                .into());
                            };
                            if !same_record_identity(&existing, record) {
                                return Err(ReplicationError::ConflictingRecord {
                                    index: record.index,
                                }
                                .into());
                            }
                            let merged_owned = if existing
                                .proof
                                .ack_replicas
                                .is_superset(&record.proof.ack_replicas)
                            {
                                None
                            } else if record
                                .proof
                                .ack_replicas
                                .is_superset(&existing.proof.ack_replicas)
                            {
                                Some(None)
                            } else {
                                let new_count = record
                                    .proof
                                    .ack_replicas
                                    .difference(&existing.proof.ack_replicas)
                                    .count();
                                let merged_len = existing.proof.ack_replicas.len() + new_count;
                                if u16::try_from(merged_len).is_err() {
                                    return Err(ReplicationError::InvalidCommitProof {
                                        index: record.index,
                                        declared_count: u16::MAX,
                                        actual_count: merged_len,
                                    }
                                    .into());
                                }
                                let mut merged_set = existing.proof.ack_replicas;
                                merged_set.extend(&record.proof.ack_replicas);
                                let merged_proof = CommitProof::try_from_replica_set(
                                    record.leader_epoch,
                                    record.index,
                                    record.record_hash,
                                    merged_set,
                                )?;
                                Some(Some(encode_committed_frame(
                                    &RecordFields::from_committed(record),
                                    &merged_proof,
                                )?))
                            };
                            if let Some(maybe_owned) = merged_owned {
                                let bytes = maybe_owned.as_deref().unwrap_or(&encoded_record);
                                self.log_db.put(wtxn, &log_key, bytes).map_err(|source| {
                                    LmdbError::Heed {
                                        context: format!(
                                            "failed merging acks into committed record {}",
                                            record.index
                                        ),
                                        source,
                                    }
                                })?;
                                needs_sync = true;
                            }
                            None
                        }
                    };
                    (meta, pre_staged)
                };

                if let Some(expected_staged) = pre_staged {
                    if let Some(f) = apply_domain.take() {
                        f(txn, record)?;
                    }
                    let wtxn = self.borrow_wtxn(txn)?;
                    let post_meta = self.read_meta(wtxn)?;
                    let post_staged =
                        self.meta_db
                            .get(wtxn, &staged_key)
                            .map_err(|source| LmdbError::Heed {
                                context: format!(
                                    "failed verifying staged proposal {} after domain apply",
                                    record.index
                                ),
                                source,
                            })?;
                    if post_meta != pre_meta || post_staged != Some(expected_staged.as_slice()) {
                        return Err(LmdbError::Validation(format!(
                            "domain callback must not mutate internal {REPL_META_DB_NAME} database"
                        ))
                        .into());
                    }
                    self.log_db
                        .put(wtxn, &log_key, &encoded_record)
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed promoting committed record {}", record.index),
                            source,
                        })?;
                    self.clear_staged_in_range_rw(wtxn, None, Some(record.index))?;
                    self.write_watermark_rw(wtxn, target_watermark)?;
                    meta_wm_after = target_watermark;
                    applied_new = true;
                    needs_sync = true;
                }
                Ok(())
            })?;

        if applied_new {
            self.sync_passive_after_commit(passive, target_watermark)?;
            passive.commit_persisted_state(target_watermark, ReplicaReadiness::FreshReadReplica);
        } else if passive.watermark() == meta_wm_after
            && passive.readiness() == ReplicaReadiness::Stale
        {
            self.sync_passive_after_commit(passive, meta_wm_after)?;
            passive.commit_persisted_state(meta_wm_after, ReplicaReadiness::FreshReadReplica);
        } else if needs_sync {
            self.sync_if_needed()?;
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

        self.run_repl_write_txn(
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
                if let Some(epoch) = first_epoch
                    && epoch < meta.highest_fenced_epoch
                {
                    return Err(ReplicationError::LeaderEpochRegression {
                        previous: meta.highest_fenced_epoch,
                        actual: epoch,
                    }
                    .into());
                }
                Ok(())
            },
            |txn| apply_domain(txn, &batch.records),
            |wtxn| {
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
                self.write_watermark_rw(wtxn, plan.target_watermark)
            },
        )?;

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
            delete_range_with_guard(self.log_db, &mut wtxn, &range, "log compaction", |key| {
                if key.len() != 8 {
                    return Err(LmdbError::Validation(format!(
                        "corrupt log key length {} during compaction",
                        key.len()
                    )));
                }
                Ok(true)
            })?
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
        let mut dry_run = passive.clone();
        dry_run.install_snapshot(snapshot_watermark)?;

        self.run_repl_write_txn(
            |wtxn| self.validate_snapshot_against_meta_rw(wtxn, snapshot_watermark),
            apply_snapshot,
            |wtxn| self.finalize_snapshot_meta_rw(wtxn, snapshot_watermark),
        )?;

        self.sync_passive_after_commit(passive, snapshot_watermark)?;
        passive.install_snapshot(snapshot_watermark)?;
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
        let mut dry_run = passive.clone();
        dry_run.install_snapshot(snapshot_watermark)?;

        self.store.install_snapshot_from_db_checked(
            source_db_name,
            destination_db_names,
            |txn| {
                let wtxn = self.borrow_wtxn(txn)?;
                self.validate_snapshot_against_meta_rw(wtxn, snapshot_watermark)
            },
            |txn, key, value| apply_row(txn, key, value).map_err(Into::into),
            |txn| {
                let wtxn = self.borrow_wtxn(txn)?;
                self.finalize_snapshot_meta_rw(wtxn, snapshot_watermark)
                    .map_err(Into::into)
            },
        )?;
        self.sync_passive_after_commit(passive, snapshot_watermark)?;
        passive.install_snapshot(snapshot_watermark)?;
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

        let retained = if watermark.committed_index > 0 {
            self.read_log_record_txn(&rtxn, watermark.committed_index)?
        } else {
            None
        };
        validate_fetch_watermark(watermark, meta.watermark, retained.as_ref())?;

        let earliest_available_index = self.earliest_available_index(&rtxn, meta)?;
        let Some(start) = watermark.committed_index.checked_add(1) else {
            return Ok(FetchOutcome::Batch(CommittedBatch::empty()));
        };
        if start < earliest_available_index
            && watermark.committed_index < meta.watermark.committed_index
        {
            return Ok(FetchOutcome::SnapshotRequired {
                earliest_available_index,
                latest_watermark: meta.watermark,
            });
        }
        if let Some(next_record) = self.read_log_record_txn(&rtxn, start)? {
            validate_fetch_next_link(watermark, meta.watermark, &next_record)?;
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
        for row in iter {
            if records.len() >= max_records as usize {
                break;
            }
            let (key, val) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading replication log row".to_string(),
                source,
            })?;
            if !records.is_empty() && total_bytes.saturating_add(val.len()) > max_bytes {
                break;
            }
            let index = decode_log_key(key)?;
            let record = decode_committed_record(val, Some(index))?;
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
            expected_index = match expected_index.checked_add(1) {
                Some(next) => next,
                None => {
                    records.push(record);
                    break;
                }
            };
            records.push(record);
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
        Post: FnOnce(&mut heed::RwTxn<'_>) -> Result<(), LmdbError>,
    {
        self.store.write_transaction_with_err(|txn| {
            let pre_meta = {
                let wtxn = self.borrow_wtxn(txn)?;
                pre_check(wtxn)?;
                self.read_meta(wtxn)?
            };
            domain_op(txn)?;
            let wtxn = self.borrow_wtxn(txn)?;
            let post_meta = self.read_meta(wtxn)?;
            if post_meta != pre_meta {
                return Err(LmdbError::Validation(format!(
                    "domain callback must not mutate internal {REPL_META_DB_NAME} database"
                ))
                .into());
            }
            post_write(wtxn).map_err(Into::into)
        })
    }

    fn validate_snapshot_against_meta_rw(
        &self,
        wtxn: &heed::RwTxn<'_>,
        snapshot_watermark: SyncWatermark,
    ) -> Result<(), ReplicationStoreError> {
        let meta = self.read_meta(wtxn)?;
        if meta.readiness == PersistedReadiness::OperatorRecoveryRequired {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::OperatorRecoveryRequired,
            }
            .into());
        }
        if !snapshot_watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: snapshot_watermark.committed_index,
                applied_index: snapshot_watermark.applied_index,
            }
            .into());
        }
        validate_watermark_invariants(snapshot_watermark)?;
        if snapshot_watermark.leader_epoch < meta.highest_fenced_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: meta.highest_fenced_epoch,
                actual: snapshot_watermark.leader_epoch,
            }
            .into());
        }
        if snapshot_watermark.applied_index < meta.watermark.applied_index {
            return Err(ReplicationError::SnapshotIndexRegression {
                current_index: meta.watermark.applied_index,
                snapshot_index: snapshot_watermark.applied_index,
            }
            .into());
        }
        Ok(())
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
        let _ = self.clear_staged_in_range_rw(wtxn, None, None)?;
        self.write_watermark_rw(wtxn, snapshot_watermark)?;
        self.write_min_retained_index_rw(wtxn, snapshot_watermark.applied_index.saturating_add(1))?;
        self.write_readiness_rw(wtxn, PersistedReadiness::Normal)?;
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
        let start_bound = match start_key.as_ref() {
            Some(k) => Bound::Included(k.as_slice()),
            None => Bound::Included(META_PREFIX_STAGED),
        };
        let end_bound = match end_key.as_ref() {
            Some(k) => Bound::Included(k.as_slice()),
            None => Bound::Excluded(META_PREFIX_STAGED_UPPER),
        };
        let range = (start_bound, end_bound);
        delete_range_with_guard(self.meta_db, wtxn, &range, "staged cleanup", |key| {
            Ok(key.starts_with(META_PREFIX_STAGED))
        })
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
        let mut iter = self.log_db.iter(txn).map_err(|source| LmdbError::Heed {
            context: "failed opening replication log iter".to_string(),
            source,
        })?;
        match iter.next() {
            Some(row) => {
                let (key, _) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading earliest replication log key".to_string(),
                    source,
                })?;
                let first_index = decode_log_key(key)?;
                let expected_floor = meta.min_retained_index.max(1);
                if first_index > expected_floor && meta.watermark.committed_index >= first_index {
                    return Err(LmdbError::Validation(format!(
                        "corrupt replication log: missing head record at index {expected_floor} (earliest present is {first_index})"
                    )));
                }
                Ok(first_index)
            }
            None => Ok(meta
                .min_retained_index
                .max(meta.watermark.committed_index.saturating_add(1))),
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

fn delete_range_with_guard<G>(
    db: heed::Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    range: &(Bound<&[u8]>, Bound<&[u8]>),
    context: &str,
    mut guard: G,
) -> Result<usize, LmdbError>
where
    G: FnMut(&[u8]) -> Result<bool, LmdbError>,
{
    let mut iter = db
        .remap_data_type::<DecodeIgnore>()
        .range_mut(wtxn, range)
        .map_err(|source| LmdbError::Heed {
            context: format!("failed opening {context} cursor"),
            source,
        })?;
    let mut deleted = 0usize;
    while let Some(row) = iter.next() {
        let (key, ()) = row.map_err(|source| LmdbError::Heed {
            context: format!("failed reading {context} entry"),
            source,
        })?;
        if !guard(key)? {
            break;
        }
        // SAFETY: `key` is not referenced after `del_current`.
        if unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
            context: format!("failed deleting {context} entry"),
            source,
        })? {
            deleted += 1;
        }
    }
    Ok(deleted)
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

struct RecordFields<'a> {
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    previous_hash: LogHash,
    record_hash: LogHash,
    writer_replica_id: ReplicaId,
    payload: &'a [u8],
}

impl<'a> RecordFields<'a> {
    fn from_prepared(prepared: &'a PreparedRecord) -> Self {
        Self {
            leader_epoch: prepared.leader_epoch,
            index: prepared.index,
            previous_hash: prepared.previous_hash,
            record_hash: prepared.record_hash,
            writer_replica_id: prepared.writer_replica_id,
            payload: &prepared.payload,
        }
    }

    fn from_committed(record: &'a CommittedRecord) -> Self {
        Self {
            leader_epoch: record.leader_epoch,
            index: record.index,
            previous_hash: record.previous_hash,
            record_hash: record.record_hash,
            writer_replica_id: record.writer_replica_id,
            payload: &record.payload,
        }
    }
}

fn write_record_header(enc: &mut FrameEncoder, fields: &RecordFields<'_>) {
    enc.write_u64(fields.leader_epoch);
    enc.write_u64(fields.index);
    enc.write_bytes(&fields.previous_hash);
    enc.write_bytes(&fields.record_hash);
    enc.write_u16(fields.writer_replica_id);
    enc.write_u32(fields.payload.len() as u32);
    enc.write_bytes(fields.payload);
}

fn read_record_header_raw<'a>(cursor: &mut Cursor<'a>) -> Result<RecordFields<'a>, LmdbError> {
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
    if header.index == 0 || header.leader_epoch == 0 {
        return Err(LmdbError::Validation(format!(
            "invalid {label} header (epoch={}, index={})",
            header.leader_epoch, header.index
        )));
    }
    let computed = compute_record_hash(
        header.leader_epoch,
        header.index,
        header.previous_hash,
        header.writer_replica_id,
        header.payload,
    );
    if header.record_hash != computed {
        return Err(LmdbError::Validation(format!(
            "{label} hash mismatch at index {}",
            header.index
        )));
    }
    Ok(())
}

fn encode_payload_len(label: &str, payload: &[u8]) -> Result<(), LmdbError> {
    u32::try_from(payload.len()).map_err(|_| {
        LmdbError::Validation(format!(
            "{label} payload length {} exceeds u32::MAX",
            payload.len()
        ))
    })?;
    Ok(())
}

fn encode_prepared_record(prepared: &PreparedRecord) -> Result<Vec<u8>, LmdbError> {
    let fields = RecordFields::from_prepared(prepared);
    encode_payload_len("prepared record", fields.payload)?;
    let mut enc = FrameEncoder::new(
        MAGIC_PREPARED,
        RECORD_HEADER_BODY_LEN + fields.payload.len(),
    );
    write_record_header(&mut enc, &fields);
    Ok(enc.finish())
}

fn decode_prepared_record(
    raw: &[u8],
    expected_index: Option<LogIndex>,
) -> Result<PreparedRecord, LmdbError> {
    let mut cursor = Cursor::new(decode_framed(MAGIC_PREPARED, raw)?);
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
    encode_payload_len("committed record", fields.payload)?;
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
    write_record_header(&mut enc, fields);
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
    let mut cursor = Cursor::new(decode_framed(MAGIC_COMMITTED, raw)?);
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
    if !proof.matches_record(header.leader_epoch, header.index, header.record_hash)
        || usize::from(proof.durable_ack_count) != proof.ack_replicas.len()
    {
        return Err(LmdbError::Validation(format!(
            "corrupt commit proof binding or count at index {}",
            header.index
        )));
    }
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

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], LmdbError> {
        let end = self.pos.checked_add(len).ok_or_else(|| {
            LmdbError::Validation("replication record decode length overflow".to_string())
        })?;
        if end > self.data.len() {
            return Err(LmdbError::Validation(
                "replication record unexpectedly truncated".to_string(),
            ));
        }
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_u16(&mut self) -> Result<u16, LmdbError> {
        Ok(u16::from_le_bytes(self.read_bytes(2)?.try_into().unwrap()))
    }

    fn read_u32(&mut self) -> Result<u32, LmdbError> {
        Ok(u32::from_le_bytes(self.read_bytes(4)?.try_into().unwrap()))
    }

    fn read_u64(&mut self) -> Result<u64, LmdbError> {
        Ok(u64::from_le_bytes(self.read_bytes(8)?.try_into().unwrap()))
    }

    fn read_hash(&mut self) -> Result<LogHash, LmdbError> {
        Ok(self.read_bytes(32)?.try_into().unwrap())
    }

    fn ensure_eof(&self) -> Result<(), LmdbError> {
        if self.pos != self.data.len() {
            return Err(LmdbError::Validation(format!(
                "unexpected {} trailing bytes in replication record",
                self.data.len() - self.pos
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
