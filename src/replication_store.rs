//! Crash-safe LMDB-persisted replication adapter built on [`LmdbMultiDbStore`].
//!
//! [`ReplicatedLmdbStore`] stores replication fencing epochs, watermarks, sticky
//! readiness tags, compaction boundaries, staged two-phase proposals, and
//! committed log records in two reserved internal LMDB databases:
//! - [`REPL_META_DB_NAME`] (`__shared_lmdb_repl_meta`)
//! - [`REPL_LOG_DB_NAME`] (`__shared_lmdb_repl_log`)
//!
//! Because both databases live inside the same LMDB environment as user domain
//! databases, every write shares a single atomic LMDB write transaction with
//! domain mutations, rolling back cleanly on domain errors, panics, or
//! `MDB_MAP_FULL`. Under non-`Sync` durability modes (including the default
//! [`DurabilityMode::NoSync`]), [`ReplicatedLmdbStore`] calls `force_sync()`
//! before returning fencing handles, passive acknowledgements, or active commit
//! confirmations.

use std::collections::BTreeSet;
use std::ops::Bound;
use std::path::Path;

use heed::types::{Bytes, DecodeIgnore};
use thiserror::Error;

use crate::replication::{
    ActiveReplicatorState, ClusterMembership, CommitProof, CommittedBatch, CommittedRecord,
    DurabilityPolicy, FetchOutcome, LeaderEpoch, LogHash, LogIndex, PassiveReplicaState,
    PreparedRecord, ReplicaAck, ReplicaId, ReplicaReadiness, ReplicatedLmdbDomain,
    ReplicationError, ReplicationTransport, SyncWatermark, ValidatedBatch, compute_record_hash,
    validate_committed_batch, validate_committed_batch_with_membership,
};
use crate::{DurabilityMode, LmdbError, LmdbMultiDbStore, LmdbMultiDbWriteTxn, MultiDbStoreConfig};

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

const MAGIC_EPOCH: [u8; 4] = *b"RLEP";
const MAGIC_WATERMARK: [u8; 4] = *b"RLWM";
const MAGIC_READINESS: [u8; 4] = *b"RLRD";
const MAGIC_MIN_RETAINED: [u8; 4] = *b"RLMR";
const MAGIC_COMMITTED: [u8; 4] = *b"RLCR";
const MAGIC_PREPARED: [u8; 4] = *b"RLPR";

const FORMAT_VERSION: u8 = 1;
const FRAME_HEADER_LEN: usize = 5; // 4-byte magic + 1-byte version
const FRAME_HASH_LEN: usize = 32; // trailing BLAKE3 digest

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
    /// Note: [`LmdbMultiDbStore::open`] reserves `INTERNAL_RESERVED_DBS` (`2`)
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
    pub fn store(&self) -> &LmdbMultiDbStore {
        &self.store
    }

    /// Unwraps and returns the underlying [`LmdbMultiDbStore`].
    pub fn into_store(self) -> LmdbMultiDbStore {
        self.store
    }

    /// Returns a shared reference to the underlying LMDB environment.
    pub fn env(&self) -> &heed::Env<heed::WithoutTls> {
        self.store.env()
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
        let rtxn = self.env().read_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open replication meta read txn".to_string(),
            source,
        })?;
        self.read_meta_ro(&rtxn)
    }

    /// Returns the highest durably persisted fencing epoch.
    pub fn highest_fenced_epoch(&self) -> Result<LeaderEpoch, LmdbError> {
        Ok(self.load_meta()?.highest_fenced_epoch)
    }

    /// Returns the durably persisted replication watermark.
    pub fn watermark(&self) -> Result<SyncWatermark, LmdbError> {
        Ok(self.load_meta()?.watermark)
    }

    /// Returns the sticky persisted readiness state.
    pub fn persisted_readiness(&self) -> Result<PersistedReadiness, LmdbError> {
        Ok(self.load_meta()?.readiness)
    }

    /// Returns the minimum retained committed log index after compaction.
    pub fn min_retained_index(&self) -> Result<LogIndex, LmdbError> {
        Ok(self.load_meta()?.min_retained_index)
    }

    /// Reads and integrity-verifies a single committed log record by `index`.
    pub fn read_log_record(&self, index: LogIndex) -> Result<Option<CommittedRecord>, LmdbError> {
        let rtxn = self.env().read_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open replication log read txn".to_string(),
            source,
        })?;
        self.read_log_record_ro(&rtxn, index)
    }

    /// Reads and integrity-verifies a staged two-phase [`PreparedRecord`] by `index`.
    pub fn read_staged_prepared(
        &self,
        index: LogIndex,
    ) -> Result<Option<PreparedRecord>, LmdbError> {
        let rtxn = self.env().read_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open staged proposal read txn".to_string(),
            source,
        })?;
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
        let rtxn = self.env().read_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open staged proposal list read txn".to_string(),
            source,
        })?;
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
    /// sticky [`PersistedReadiness::Diverged`] across restarts.
    ///
    /// Callers must additionally check [`Self::persisted_readiness`] or
    /// [`Self::effective_passive_readiness`] before serving reads so
    /// [`PersistedReadiness::OperatorRecoveryRequired`] is never masked.
    pub fn restore_passive_state(
        &self,
        replica_id: ReplicaId,
    ) -> Result<PassiveReplicaState, LmdbError> {
        let meta = self.load_meta()?;
        let mut state = PassiveReplicaState::new(replica_id, meta.watermark);
        if meta.readiness == PersistedReadiness::Diverged {
            state.mark_diverged();
        }
        Ok(state)
    }

    /// Durably marks this replica as [`PersistedReadiness::Diverged`] and syncs
    /// when `durability != DurabilityMode::Sync`.
    pub fn mark_diverged(
        &self,
        passive: Option<&mut PassiveReplicaState>,
    ) -> Result<(), LmdbError> {
        self.persist_readiness(PersistedReadiness::Diverged)?;
        if let Some(state) = passive {
            state.mark_diverged();
        }
        Ok(())
    }

    /// Durably marks this replica as [`PersistedReadiness::OperatorRecoveryRequired`]
    /// and syncs when `durability != DurabilityMode::Sync`.
    pub fn mark_operator_recovery_required(&self) -> Result<(), LmdbError> {
        self.persist_readiness(PersistedReadiness::OperatorRecoveryRequired)
    }

    /// Explicit operator action clearing a sticky persisted readiness error back
    /// to [`PersistedReadiness::Normal`].
    pub fn clear_persisted_readiness(&self) -> Result<(), LmdbError> {
        self.persist_readiness(PersistedReadiness::Normal)
    }

    fn persist_readiness(&self, readiness: PersistedReadiness) -> Result<(), LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open readiness write txn".to_string(),
            source,
        })?;
        self.write_readiness_rw(&mut wtxn, readiness)?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: "failed to commit readiness update".to_string(),
            source,
        })?;
        self.sync_if_needed()
    }

    /// Durably fences this node as an active writer for `new_epoch`.
    ///
    /// Persists `highest_fenced_epoch = new_epoch` into [`REPL_META_DB_NAME`]
    /// and calls `force_sync()` (when `durability != DurabilityMode::Sync`)
    /// **before** returning the active handle, ensuring a crash/reopen with zero
    /// committed writes cannot re-fence at an equal or lower epoch.
    pub fn fence_active(
        &self,
        replica_id: ReplicaId,
        new_epoch: LeaderEpoch,
        durability_policy: DurabilityPolicy,
        membership: Option<ClusterMembership>,
    ) -> Result<ActiveReplicatorState, ReplicationStoreError> {
        durability_policy.validate()?;

        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open fence_active write txn".to_string(),
            source,
        })?;
        let meta = self.read_meta_rw(&wtxn)?;
        if let Some(readiness) = meta.readiness.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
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

    /// Executes a single-transaction [`DurabilityPolicy::LocalOnly`] write:
    ///
    /// 1. Acquires an RAII [`InFlightCommitGuard`](crate::replication::InFlightCommitGuard).
    /// 2. Calls non-mutating [`ActiveReplicatorState::prepare_payload`].
    /// 3. Runs `apply_domain`, appends the [`CommittedRecord`] to
    ///    [`REPL_LOG_DB_NAME`], and updates the persisted [`SyncWatermark`] in
    ///    **one atomic LMDB write transaction**.
    /// 4. Calls `force_sync()` when `durability != DurabilityMode::Sync`.
    /// 5. Only then finalizes `active`'s in-memory watermark via
    ///    [`ActiveReplicatorState::finalize_prepared`].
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
        self.commit_prepared_with_guard(active, guard, prepared, proof, apply_domain)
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
    /// when `durability != DurabilityMode::Sync`, and only then advances `active`.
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
        self.commit_prepared_with_guard(active, guard, prepared, proof, apply_domain)
    }

    fn commit_prepared_with_guard<F>(
        &self,
        active: &mut ActiveReplicatorState,
        _guard: crate::replication::InFlightCommitGuard,
        prepared: PreparedRecord,
        proof: CommitProof,
        apply_domain: F,
    ) -> Result<CommittedRecord, ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &PreparedRecord) -> Result<(), LmdbError>,
    {
        // Reuse ActiveReplicatorState::finalize_prepared on a clone first so invalid
        // proofs, mismatched prepared records, or insufficient durability fail
        // without opening or mutating an LMDB write transaction.
        let mut dry_run = active.clone();
        let committed_preview = dry_run.finalize_prepared(prepared.clone(), proof.clone())?;
        let target_watermark = dry_run.watermark();
        let encoded_record = encode_committed_record(&committed_preview)?;
        let log_key = committed_preview.index.to_be_bytes();
        let staged_key = staged_meta_key(committed_preview.index);

        let store_res: Result<(), ReplicationStoreError> = (|| {
            let mut deferred_repl_err: Option<ReplicationError> = None;
            let txn_res = self.store.write_transaction(|txn| {
                {
                    let wtxn = self.borrow_wtxn(txn)?;
                    let meta = self.read_meta_rw(wtxn)?;
                    if let Some(readiness) = meta.readiness.as_replica_readiness() {
                        deferred_repl_err =
                            Some(ReplicationError::ReplicaNotEligible { readiness });
                        return Err(LmdbError::Conflict(
                            "persisted readiness blocks active commit".to_string(),
                        ));
                    }
                    if meta.highest_fenced_epoch > active.leader_epoch() {
                        deferred_repl_err = Some(ReplicationError::StaleFence {
                            current_epoch: meta.highest_fenced_epoch,
                            requested_epoch: active.leader_epoch(),
                        });
                        return Err(LmdbError::Conflict(
                            "stale active leader epoch vs persisted fence".to_string(),
                        ));
                    }
                    if meta.watermark.committed_index != active.watermark().committed_index
                        || meta.watermark.applied_index != active.watermark().applied_index
                        || meta.watermark.last_applied_hash != active.watermark().last_applied_hash
                    {
                        deferred_repl_err = Some(ReplicationError::WatermarkDiverged {
                            local_index: meta.watermark.committed_index,
                            remote_index: active.watermark().committed_index,
                        });
                        return Err(LmdbError::Conflict(
                            "active watermark disagrees with persisted LMDB watermark".to_string(),
                        ));
                    }
                }

                apply_domain(txn, &prepared)?;

                let wtxn = self.borrow_wtxn(txn)?;
                self.log_db
                    .put(wtxn, &log_key, &encoded_record)
                    .map_err(|source| LmdbError::Heed {
                        context: format!(
                            "failed writing committed log record {}",
                            committed_preview.index
                        ),
                        source,
                    })?;
                let _ =
                    self.meta_db
                        .delete(wtxn, &staged_key)
                        .map_err(|source| LmdbError::Heed {
                            context: format!(
                                "failed removing staged key for index {}",
                                committed_preview.index
                            ),
                            source,
                        })?;
                self.write_watermark_rw(wtxn, target_watermark)?;
                Ok(())
            });

            if let Some(repl_err) = deferred_repl_err {
                return Err(repl_err.into());
            }
            txn_res?;
            self.sync_if_needed()?;
            Ok(())
        })();

        store_res?;
        Ok(active.finalize_prepared(prepared, proof)?)
    }

    /// Passive phase 1 of two-phase replication: validates `prepared`, applies
    /// `apply_domain` + persists the staged [`PreparedRecord`] + updates the
    /// persisted [`SyncWatermark`] in one atomic LMDB write transaction, calls
    /// `force_sync()` when `durability != DurabilityMode::Sync`, and emits a
    /// bound [`ReplicaAck`].
    pub fn apply_prepared_atomic<F>(
        &self,
        passive: &mut PassiveReplicaState,
        prepared: &PreparedRecord,
        apply_domain: F,
    ) -> Result<ReplicaAck, ReplicationStoreError>
    where
        F: FnOnce(&mut LmdbMultiDbWriteTxn<'_>, &PreparedRecord) -> Result<(), LmdbError>,
    {
        validate_prepared_against_watermark(passive.readiness(), passive.watermark(), prepared)?;
        let target_watermark = SyncWatermark {
            leader_epoch: prepared.leader_epoch,
            committed_index: prepared.index,
            applied_index: prepared.index,
            last_applied_hash: prepared.record_hash,
        };
        let staged_key = staged_meta_key(prepared.index);
        let encoded_prepared = encode_prepared_record(prepared)?;

        let mut deferred_repl_err: Option<ReplicationError> = None;
        let txn_res = self.store.write_transaction(|txn| {
            {
                let wtxn = self.borrow_wtxn(txn)?;
                let meta = self.read_meta_rw(wtxn)?;
                if let Some(readiness) = meta.readiness.as_replica_readiness() {
                    deferred_repl_err = Some(ReplicationError::ReplicaNotEligible { readiness });
                    return Err(LmdbError::Conflict(
                        "persisted readiness blocks apply_prepared".to_string(),
                    ));
                }
                if meta.watermark != passive.watermark() {
                    deferred_repl_err = Some(ReplicationError::WatermarkDiverged {
                        local_index: meta.watermark.committed_index,
                        remote_index: passive.watermark().committed_index,
                    });
                    return Err(LmdbError::Conflict(
                        "passive watermark disagrees with persisted LMDB watermark".to_string(),
                    ));
                }
                if prepared.leader_epoch < meta.highest_fenced_epoch {
                    deferred_repl_err = Some(ReplicationError::LeaderEpochRegression {
                        previous: meta.highest_fenced_epoch,
                        actual: prepared.leader_epoch,
                    });
                    return Err(LmdbError::Conflict(
                        "prepared epoch regressed below persisted fenced epoch".to_string(),
                    ));
                }
            }

            apply_domain(txn, prepared)?;

            let wtxn = self.borrow_wtxn(txn)?;
            self.meta_db
                .put(wtxn, &staged_key, &encoded_prepared)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed staging prepared record {}", prepared.index),
                    source,
                })?;
            self.write_watermark_rw(wtxn, target_watermark)?;
            Ok(())
        });

        if let Some(repl_err) = deferred_repl_err {
            return Err(repl_err.into());
        }
        txn_res?;
        self.sync_if_needed()?;

        let mut domain = PreCommittedDomain { target_watermark };
        Ok(passive.apply_prepared(&mut domain, prepared)?)
    }

    /// Confirms a previously staged [`PreparedRecord`] on a passive replica by
    /// verifying `record` matches the staged proposal and satisfies durability
    /// policy (and optional cluster membership), then atomically promoting it
    /// into [`REPL_LOG_DB_NAME`] and syncing when `durability != DurabilityMode::Sync`.
    pub fn confirm_staged_committed_atomic(
        &self,
        record: &CommittedRecord,
        durability_policy: DurabilityPolicy,
        membership: Option<&ClusterMembership>,
    ) -> Result<(), ReplicationStoreError> {
        durability_policy.validate()?;
        if record.index == 0 {
            return Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 0,
            }
            .into());
        }
        if record.leader_epoch == 0 {
            return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 }.into());
        }
        let expected_hash = compute_record_hash(
            record.leader_epoch,
            record.index,
            record.previous_hash,
            record.writer_replica_id,
            &record.payload,
        );
        if record.record_hash != expected_hash {
            return Err(ReplicationError::RecordHashMismatch {
                index: record.index,
                expected: expected_hash,
                actual: record.record_hash,
            }
            .into());
        }
        validate_committed_proof(record, durability_policy, membership)?;

        let staged_key = staged_meta_key(record.index);
        let log_key = record.index.to_be_bytes();
        let encoded_record = encode_committed_record(record)?;

        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open confirm_staged_committed write txn".to_string(),
            source,
        })?;
        let meta = self.read_meta_rw(&wtxn)?;
        if let Some(readiness) = meta.readiness.as_replica_readiness() {
            return Err(ReplicationError::ReplicaNotEligible { readiness }.into());
        }
        let raw_staged =
            self.meta_db
                .get(&wtxn, &staged_key)
                .map_err(|source| LmdbError::Heed {
                    context: format!("failed reading staged proposal {}", record.index),
                    source,
                })?;
        match raw_staged {
            Some(raw) => {
                let staged = decode_prepared_record(raw, Some(record.index))?;
                if staged.leader_epoch != record.leader_epoch
                    || staged.index != record.index
                    || staged.previous_hash != record.previous_hash
                    || staged.record_hash != record.record_hash
                    || staged.writer_replica_id != record.writer_replica_id
                    || staged.payload != record.payload
                {
                    return Err(ReplicationError::ConflictingRecord {
                        index: record.index,
                    }
                    .into());
                }
            }
            None => {
                // Idempotent confirmation if already promoted with identical record.
                if let Some(existing) = self.read_log_record_rw(&wtxn, record.index)? {
                    if !same_record_identity(&existing, record) {
                        return Err(ReplicationError::ConflictingRecord {
                            index: record.index,
                        }
                        .into());
                    }
                    return Ok(());
                }
                return Err(LmdbError::Validation(format!(
                    "no staged prepared record found for index {}",
                    record.index
                ))
                .into());
            }
        }

        self.log_db
            .put(&mut wtxn, &log_key, &encoded_record)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed promoting committed record {}", record.index),
                source,
            })?;
        self.meta_db
            .delete(&mut wtxn, &staged_key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed deleting promoted staged key {}", record.index),
                source,
            })?;
        wtxn.commit().map_err(|source| LmdbError::Heed {
            context: format!("failed committing promoted record {}", record.index),
            source,
        })?;
        self.sync_if_needed()?;
        Ok(())
    }

    /// Atomically applies a validated [`CommittedBatch`] to a passive replica:
    /// runs `apply_domain`, writes all [`CommittedRecord`]s to
    /// [`REPL_LOG_DB_NAME`], clears matching staged keys, and advances the
    /// persisted [`SyncWatermark`] in one LMDB write transaction, calls
    /// `force_sync()` when `durability != DurabilityMode::Sync`, and updates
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
            .map(|r| Ok((r.index, encode_committed_record(r)?)))
            .collect::<Result<Vec<_>, LmdbError>>()?;

        let mut deferred_repl_err: Option<ReplicationError> = None;
        let txn_res = self.store.write_transaction(|txn| {
            {
                let wtxn = self.borrow_wtxn(txn)?;
                let meta = self.read_meta_rw(wtxn)?;
                if let Some(readiness) = meta.readiness.as_replica_readiness() {
                    deferred_repl_err = Some(ReplicationError::ReplicaNotEligible { readiness });
                    return Err(LmdbError::Conflict(
                        "persisted readiness blocks apply_committed_batch".to_string(),
                    ));
                }
                if meta.watermark != passive.watermark() {
                    deferred_repl_err = Some(ReplicationError::WatermarkDiverged {
                        local_index: meta.watermark.committed_index,
                        remote_index: passive.watermark().committed_index,
                    });
                    return Err(LmdbError::Conflict(
                        "passive watermark disagrees with persisted LMDB watermark".to_string(),
                    ));
                }
                if let Some(first) = batch.records.first()
                    && first.leader_epoch < meta.highest_fenced_epoch
                {
                    deferred_repl_err = Some(ReplicationError::LeaderEpochRegression {
                        previous: meta.highest_fenced_epoch,
                        actual: first.leader_epoch,
                    });
                    return Err(LmdbError::Conflict(
                        "batch epoch regressed below persisted fenced epoch".to_string(),
                    ));
                }
            }

            apply_domain(txn, &batch.records)?;

            let wtxn = self.borrow_wtxn(txn)?;
            for (index, encoded) in &encoded_records {
                let log_key = index.to_be_bytes();
                self.log_db
                    .put(wtxn, &log_key, encoded)
                    .map_err(|source| LmdbError::Heed {
                        context: format!("failed writing batch log record {index}"),
                        source,
                    })?;
                let staged_key = staged_meta_key(*index);
                let _ =
                    self.meta_db
                        .delete(wtxn, &staged_key)
                        .map_err(|source| LmdbError::Heed {
                            context: format!("failed clearing staged record {index}"),
                            source,
                        })?;
            }
            self.write_watermark_rw(wtxn, plan.target_watermark)?;
            Ok(())
        });

        if let Some(repl_err) = deferred_repl_err {
            return Err(repl_err.into());
        }
        txn_res?;
        self.sync_if_needed()?;

        let mut domain = PreCommittedDomain {
            target_watermark: plan.target_watermark,
        };
        let applied_plan = match membership {
            Some(m) => {
                passive.apply_batch_with_membership(&mut domain, batch, durability_policy, m)?
            }
            None => passive.apply_batch(&mut domain, batch, durability_policy)?,
        };
        Ok(applied_plan)
    }

    /// Compacts committed log records with indices strictly below
    /// `min_retained_index` (clamped to `watermark.committed_index + 1`) in one
    /// atomic LMDB write transaction, returning the number of deleted entries.
    pub fn trim_log_before(&self, min_retained_index: LogIndex) -> Result<usize, LmdbError> {
        let mut wtxn = self.env().write_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open trim_log_before write txn".to_string(),
            source,
        })?;
        let meta = self.read_meta_rw(&wtxn)?;
        let max_allowed = meta.watermark.committed_index.saturating_add(1);
        let clamped = min_retained_index.min(max_allowed);
        let new_min_retained = meta.min_retained_index.max(clamped);

        let mut deleted = 0usize;
        if new_min_retained > 0 {
            let end_key = new_min_retained.to_be_bytes();
            let mut iter = self
                .log_db
                .remap_data_type::<DecodeIgnore>()
                .range_mut(
                    &mut wtxn,
                    &(
                        Bound::<&[u8]>::Unbounded,
                        Bound::Excluded(end_key.as_slice()),
                    ),
                )
                .map_err(|source| LmdbError::Heed {
                    context: "failed opening log compaction cursor".to_string(),
                    source,
                })?;
            while let Some(row) = iter.next() {
                let (key, ()) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading log compaction entry".to_string(),
                    source,
                })?;
                if key.len() != 8 {
                    return Err(LmdbError::Validation(format!(
                        "corrupt log key length {} during compaction",
                        key.len()
                    )));
                }
                // SAFETY: `key` is not referenced after `del_current`.
                if unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                    context: "failed deleting compacted log record".to_string(),
                    source,
                })? {
                    deleted += 1;
                }
            }
        }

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

        let mut deferred_repl_err: Option<ReplicationError> = None;
        let txn_res = self.store.write_transaction(|txn| {
            {
                let wtxn = self.borrow_wtxn(txn)?;
                if let Some(err) =
                    self.validate_snapshot_against_meta_rw(wtxn, snapshot_watermark)?
                {
                    deferred_repl_err = Some(err);
                    return Err(LmdbError::Conflict(
                        "persisted metadata rejected snapshot install".to_string(),
                    ));
                }
            }
            apply_snapshot(txn)?;
            let wtxn = self.borrow_wtxn(txn)?;
            self.finalize_snapshot_meta_rw(wtxn, snapshot_watermark)
        });

        if let Some(repl_err) = deferred_repl_err {
            return Err(repl_err.into());
        }
        txn_res?;
        self.sync_if_needed()?;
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
        apply_row: ApplyRow,
    ) -> Result<(), ReplicationStoreError>
    where
        ApplyRow: FnMut(&mut LmdbMultiDbWriteTxn<'_>, &[u8], &[u8]) -> Result<(), LmdbError>,
    {
        let mut dry_run = passive.clone();
        dry_run.install_snapshot(snapshot_watermark)?;

        let mut deferred_repl_err: Option<ReplicationError> = None;
        let txn_res = self.store.install_snapshot_from_db(
            source_db_name,
            destination_db_names,
            apply_row,
            |txn| {
                let wtxn = self.borrow_wtxn(txn)?;
                if let Some(err) =
                    self.validate_snapshot_against_meta_rw(wtxn, snapshot_watermark)?
                {
                    deferred_repl_err = Some(err);
                    return Err(LmdbError::Conflict(
                        "persisted metadata rejected snapshot install".to_string(),
                    ));
                }
                self.finalize_snapshot_meta_rw(wtxn, snapshot_watermark)
            },
        );

        if let Some(repl_err) = deferred_repl_err {
            return Err(repl_err.into());
        }
        txn_res?;
        self.sync_if_needed()?;
        passive.install_snapshot(snapshot_watermark)?;
        Ok(())
    }

    fn validate_snapshot_against_meta_rw(
        &self,
        wtxn: &heed::RwTxn<'_>,
        snapshot_watermark: SyncWatermark,
    ) -> Result<Option<ReplicationError>, LmdbError> {
        let meta = self.read_meta_rw(wtxn)?;
        if meta.readiness == PersistedReadiness::OperatorRecoveryRequired {
            return Ok(Some(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::OperatorRecoveryRequired,
            }));
        }
        if snapshot_watermark.leader_epoch < meta.highest_fenced_epoch {
            return Ok(Some(ReplicationError::LeaderEpochRegression {
                previous: meta.highest_fenced_epoch,
                actual: snapshot_watermark.leader_epoch,
            }));
        }
        if snapshot_watermark.applied_index < meta.watermark.applied_index {
            return Ok(Some(ReplicationError::SnapshotIndexRegression {
                current_index: meta.watermark.applied_index,
                snapshot_index: snapshot_watermark.applied_index,
            }));
        }
        Ok(None)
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
        self.clear_staged_rw(wtxn)?;
        self.write_watermark_rw(wtxn, snapshot_watermark)?;
        self.write_min_retained_index_rw(wtxn, snapshot_watermark.applied_index.saturating_add(1))?;
        self.write_readiness_rw(wtxn, PersistedReadiness::Normal)?;
        Ok(())
    }

    fn clear_staged_rw(&self, wtxn: &mut heed::RwTxn<'_>) -> Result<(), LmdbError> {
        let range = staged_prefix_range();
        let mut iter = self
            .meta_db
            .remap_data_type::<DecodeIgnore>()
            .range_mut(wtxn, &range)
            .map_err(|source| LmdbError::Heed {
                context: "failed opening staged-cleanup cursor".to_string(),
                source,
            })?;
        while let Some(row) = iter.next() {
            let (key, ()) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading staged key during cleanup".to_string(),
                source,
            })?;
            if !key.starts_with(META_PREFIX_STAGED) {
                break;
            }
            // SAFETY: `key` is not referenced after `del_current`.
            let _ = unsafe { iter.del_current() }.map_err(|source| LmdbError::Heed {
                context: "failed deleting staged proposal during cleanup".to_string(),
                source,
            })?;
        }
        Ok(())
    }

    fn borrow_wtxn<'a, 'env>(
        &self,
        txn: &'a mut LmdbMultiDbWriteTxn<'env>,
    ) -> Result<&'a mut heed::RwTxn<'env>, LmdbError> {
        txn.write_txn_for(self.env()).ok_or_else(|| {
            LmdbError::Validation(
                "write transaction does not belong to ReplicatedLmdbStore environment".to_string(),
            )
        })
    }

    fn read_meta_ro(
        &self,
        rtxn: &heed::RoTxn<'_, heed::WithoutTls>,
    ) -> Result<PersistedReplicationMeta, LmdbError> {
        let highest_fenced_epoch = match self
            .meta_db
            .get(rtxn, META_KEY_HIGHEST_FENCED_EPOCH)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading highest_fenced_epoch".to_string(),
                source,
            })? {
            Some(raw) => decode_u64_framed(MAGIC_EPOCH, raw)?,
            None => 0,
        };
        let watermark = match self
            .meta_db
            .get(rtxn, META_KEY_WATERMARK)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading replication watermark".to_string(),
                source,
            })? {
            Some(raw) => decode_watermark(raw)?,
            None => SyncWatermark::default(),
        };
        let readiness = match self
            .meta_db
            .get(rtxn, META_KEY_READINESS)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading replication readiness".to_string(),
                source,
            })? {
            Some(raw) => decode_readiness(raw)?,
            None => PersistedReadiness::Normal,
        };
        let min_retained_index = match self
            .meta_db
            .get(rtxn, META_KEY_MIN_RETAINED_INDEX)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading min_retained_index".to_string(),
                source,
            })? {
            Some(raw) => decode_u64_framed(MAGIC_MIN_RETAINED, raw)?,
            None => 0,
        };
        Ok(PersistedReplicationMeta {
            highest_fenced_epoch,
            watermark,
            readiness,
            min_retained_index,
        })
    }

    fn read_meta_rw(&self, wtxn: &heed::RwTxn<'_>) -> Result<PersistedReplicationMeta, LmdbError> {
        let highest_fenced_epoch = match self
            .meta_db
            .get(wtxn, META_KEY_HIGHEST_FENCED_EPOCH)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading highest_fenced_epoch".to_string(),
                source,
            })? {
            Some(raw) => decode_u64_framed(MAGIC_EPOCH, raw)?,
            None => 0,
        };
        let watermark = match self
            .meta_db
            .get(wtxn, META_KEY_WATERMARK)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading replication watermark".to_string(),
                source,
            })? {
            Some(raw) => decode_watermark(raw)?,
            None => SyncWatermark::default(),
        };
        let readiness = match self
            .meta_db
            .get(wtxn, META_KEY_READINESS)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading replication readiness".to_string(),
                source,
            })? {
            Some(raw) => decode_readiness(raw)?,
            None => PersistedReadiness::Normal,
        };
        let min_retained_index = match self
            .meta_db
            .get(wtxn, META_KEY_MIN_RETAINED_INDEX)
            .map_err(|source| LmdbError::Heed {
                context: "failed reading min_retained_index".to_string(),
                source,
            })? {
            Some(raw) => decode_u64_framed(MAGIC_MIN_RETAINED, raw)?,
            None => 0,
        };
        Ok(PersistedReplicationMeta {
            highest_fenced_epoch,
            watermark,
            readiness,
            min_retained_index,
        })
    }

    fn write_highest_fenced_epoch_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        epoch: LeaderEpoch,
    ) -> Result<(), LmdbError> {
        let encoded = encode_u64_framed(MAGIC_EPOCH, epoch);
        self.meta_db
            .put(wtxn, META_KEY_HIGHEST_FENCED_EPOCH, &encoded)
            .map_err(|source| LmdbError::Heed {
                context: "failed writing highest_fenced_epoch".to_string(),
                source,
            })
    }

    fn write_watermark_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        watermark: SyncWatermark,
    ) -> Result<(), LmdbError> {
        let encoded = encode_watermark(watermark);
        self.meta_db
            .put(wtxn, META_KEY_WATERMARK, &encoded)
            .map_err(|source| LmdbError::Heed {
                context: "failed writing replication watermark".to_string(),
                source,
            })
    }

    fn write_readiness_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        readiness: PersistedReadiness,
    ) -> Result<(), LmdbError> {
        let encoded = encode_readiness(readiness);
        self.meta_db
            .put(wtxn, META_KEY_READINESS, &encoded)
            .map_err(|source| LmdbError::Heed {
                context: "failed writing replication readiness".to_string(),
                source,
            })
    }

    fn write_min_retained_index_rw(
        &self,
        wtxn: &mut heed::RwTxn<'_>,
        min_retained_index: LogIndex,
    ) -> Result<(), LmdbError> {
        let encoded = encode_u64_framed(MAGIC_MIN_RETAINED, min_retained_index);
        self.meta_db
            .put(wtxn, META_KEY_MIN_RETAINED_INDEX, &encoded)
            .map_err(|source| LmdbError::Heed {
                context: "failed writing min_retained_index".to_string(),
                source,
            })
    }

    fn read_log_record_ro(
        &self,
        rtxn: &heed::RoTxn<'_, heed::WithoutTls>,
        index: LogIndex,
    ) -> Result<Option<CommittedRecord>, LmdbError> {
        let key = index.to_be_bytes();
        match self
            .log_db
            .get(rtxn, &key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading committed log record {index}"),
                source,
            })? {
            Some(raw) => Ok(Some(decode_committed_record(raw, Some(index))?)),
            None => Ok(None),
        }
    }

    fn read_log_record_rw(
        &self,
        wtxn: &heed::RwTxn<'_>,
        index: LogIndex,
    ) -> Result<Option<CommittedRecord>, LmdbError> {
        let key = index.to_be_bytes();
        match self
            .log_db
            .get(wtxn, &key)
            .map_err(|source| LmdbError::Heed {
                context: format!("failed reading committed log record {index}"),
                source,
            })? {
            Some(raw) => Ok(Some(decode_committed_record(raw, Some(index))?)),
            None => Ok(None),
        }
    }

    fn earliest_available_index_ro(
        &self,
        rtxn: &heed::RoTxn<'_, heed::WithoutTls>,
        meta: PersistedReplicationMeta,
    ) -> Result<LogIndex, LmdbError> {
        let mut iter = self.log_db.iter(rtxn).map_err(|source| LmdbError::Heed {
            context: "failed opening replication log iter".to_string(),
            source,
        })?;
        match iter.next() {
            Some(row) => {
                let (key, _) = row.map_err(|source| LmdbError::Heed {
                    context: "failed reading earliest replication log key".to_string(),
                    source,
                })?;
                decode_log_key(key)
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
        let rtxn = self.env().read_txn().map_err(|source| LmdbError::Heed {
            context: "failed to open replication transport read txn".to_string(),
            source,
        })?;
        let meta = self.read_meta_ro(&rtxn)?;

        if !watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: watermark.committed_index,
                applied_index: watermark.applied_index,
            }
            .into());
        }
        if watermark.committed_index == 0 && watermark.last_applied_hash != [0; 32] {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: meta.watermark.committed_index,
                remote_index: watermark.committed_index,
            }
            .into());
        }
        if watermark.committed_index > meta.watermark.committed_index {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: meta.watermark.committed_index,
                remote_index: watermark.committed_index,
            }
            .into());
        }
        if watermark.committed_index == meta.watermark.committed_index
            && watermark.last_applied_hash != meta.watermark.last_applied_hash
        {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: meta.watermark.committed_index,
                remote_index: watermark.committed_index,
            }
            .into());
        }
        if watermark.committed_index > 0
            && let Some(retained) = self.read_log_record_ro(&rtxn, watermark.committed_index)?
            && retained.record_hash != watermark.last_applied_hash
        {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: meta.watermark.committed_index,
                remote_index: watermark.committed_index,
            }
            .into());
        }

        let earliest_available_index = self.earliest_available_index_ro(&rtxn, meta)?;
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
        if let Some(next_record) = self.read_log_record_ro(&rtxn, start)?
            && next_record.previous_hash != watermark.last_applied_hash
        {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: meta.watermark.committed_index,
                remote_index: watermark.committed_index,
            }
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
        let mut expected_prev_hash = watermark.last_applied_hash;
        for row in iter {
            if records.len() >= max_records as usize {
                break;
            }
            let (key, val) = row.map_err(|source| LmdbError::Heed {
                context: "failed reading replication log row".to_string(),
                source,
            })?;
            let index = decode_log_key(key)?;
            let record = decode_committed_record(val, Some(index))?;
            if record.index != expected_index {
                return Err(LmdbError::Validation(format!(
                    "replication log gap while fetching: expected index {expected_index}, got {}",
                    record.index
                ))
                .into());
            }
            if record.previous_hash != expected_prev_hash {
                return Err(LmdbError::Validation(format!(
                    "replication log hash chain break at index {}",
                    record.index
                ))
                .into());
            }
            expected_prev_hash = record.record_hash;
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
}

/// Internal adapter used only after an LMDB write transaction and `force_sync()`
/// have already durably committed, allowing [`PassiveReplicaState`] to update
/// its in-memory state via its sanctioned public methods.
struct PreCommittedDomain {
    target_watermark: SyncWatermark,
}

impl ReplicatedLmdbDomain for PreCommittedDomain {
    type Error = LmdbError;

    fn validate_record(&self, _record: &CommittedRecord) -> Result<(), Self::Error> {
        Ok(())
    }

    fn validate_payload_chain(
        &self,
        _current: SyncWatermark,
        _records: &[CommittedRecord],
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn classify_divergence(
        &self,
        _local: SyncWatermark,
        _remote: SyncWatermark,
        _local_suffix: &[CommittedRecord],
        _remote_suffix: &[CommittedRecord],
    ) -> Result<crate::replication::MergeDecision, Self::Error> {
        Err(LmdbError::Validation(
            "PreCommittedDomain does not classify divergence".to_string(),
        ))
    }

    fn apply_committed_batch(
        &mut self,
        _records: &[CommittedRecord],
    ) -> Result<SyncWatermark, Self::Error> {
        Ok(self.target_watermark)
    }

    fn apply_prepared_record(
        &mut self,
        _prepared: &PreparedRecord,
    ) -> Result<SyncWatermark, Self::Error> {
        Ok(self.target_watermark)
    }

    fn sync_durable(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

fn is_passive_apply_eligible(readiness: ReplicaReadiness) -> bool {
    matches!(
        readiness,
        ReplicaReadiness::NotReady | ReplicaReadiness::Stale | ReplicaReadiness::FreshReadReplica
    )
}

fn validate_prepared_against_watermark(
    readiness: ReplicaReadiness,
    watermark: SyncWatermark,
    prepared: &PreparedRecord,
) -> Result<(), ReplicationError> {
    if !is_passive_apply_eligible(readiness) {
        return Err(ReplicationError::ReplicaNotEligible { readiness });
    }
    if !watermark.is_fresh() {
        return Err(ReplicationError::StaleLocalWatermark {
            committed_index: watermark.committed_index,
            applied_index: watermark.applied_index,
        });
    }
    let next_index =
        watermark
            .committed_index
            .checked_add(1)
            .ok_or(ReplicationError::LogIndexOverflow {
                index: watermark.committed_index,
            })?;
    if prepared.index != next_index {
        return Err(ReplicationError::IndexGap {
            expected: next_index,
            actual: prepared.index,
        });
    }
    if prepared.leader_epoch == 0 {
        return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
    }
    if prepared.leader_epoch < watermark.leader_epoch {
        return Err(ReplicationError::LeaderEpochRegression {
            previous: watermark.leader_epoch,
            actual: prepared.leader_epoch,
        });
    }
    if prepared.previous_hash != watermark.last_applied_hash {
        return Err(ReplicationError::PreviousHashMismatch {
            index: prepared.index,
        });
    }
    let expected_hash = compute_record_hash(
        prepared.leader_epoch,
        prepared.index,
        prepared.previous_hash,
        prepared.writer_replica_id,
        &prepared.payload,
    );
    if prepared.record_hash != expected_hash {
        return Err(ReplicationError::RecordHashMismatch {
            index: prepared.index,
            expected: expected_hash,
            actual: prepared.record_hash,
        });
    }
    Ok(())
}

fn validate_committed_proof(
    record: &CommittedRecord,
    durability_policy: DurabilityPolicy,
    membership: Option<&ClusterMembership>,
) -> Result<(), ReplicationError> {
    if !record
        .proof
        .matches_record(record.leader_epoch, record.index, record.record_hash)
    {
        return Err(ReplicationError::CommitProofBindingMismatch {
            index: record.index,
            expected_epoch: record.leader_epoch,
            actual_epoch: record.proof.leader_epoch,
            expected_index: record.index,
            actual_index: record.proof.index,
            expected_hash: record.record_hash,
            actual_hash: record.proof.record_hash,
        });
    }
    let actual_len = record.proof.ack_replicas.len();
    if usize::from(record.proof.durable_ack_count) != actual_len {
        return Err(ReplicationError::InvalidCommitProof {
            index: record.index,
            declared_count: record.proof.durable_ack_count,
            actual_count: actual_len,
        });
    }
    if let Some(m) = membership {
        m.ensure_member(record.index, record.writer_replica_id)?;
        for &ack_replica_id in &record.proof.ack_replicas {
            m.ensure_member(record.index, ack_replica_id)?;
        }
    }
    let effective_passive_acks = record
        .proof
        .effective_ack_count_excluding(record.writer_replica_id);
    if !durability_policy.is_satisfied_by(effective_passive_acks) {
        return Err(ReplicationError::InsufficientDurability {
            index: record.index,
            required_acks: match durability_policy {
                DurabilityPolicy::LocalOnly => 0,
                DurabilityPolicy::RequirePassiveAcks { min_acks } => min_acks,
            },
            actual_acks: effective_passive_acks,
        });
    }
    Ok(())
}

fn same_record_identity(a: &CommittedRecord, b: &CommittedRecord) -> bool {
    a.leader_epoch == b.leader_epoch
        && a.index == b.index
        && a.previous_hash == b.previous_hash
        && a.record_hash == b.record_hash
        && a.writer_replica_id == b.writer_replica_id
        && a.payload == b.payload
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

const META_PREFIX_STAGED_UPPER: &[u8] = b"staged;";

fn staged_prefix_range() -> (Bound<&'static [u8]>, Bound<&'static [u8]>) {
    (
        Bound::Included(META_PREFIX_STAGED),
        Bound::Excluded(META_PREFIX_STAGED_UPPER),
    )
}

fn encode_framed(magic: [u8; 4], body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + body.len() + FRAME_HASH_LEN);
    out.extend_from_slice(&magic);
    out.push(FORMAT_VERSION);
    out.extend_from_slice(body);
    let digest = blake3::hash(&out);
    out.extend_from_slice(digest.as_bytes());
    out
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
    encode_framed(magic, &value.to_le_bytes())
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
    let mut body = [0_u8; 56];
    body[0..8].copy_from_slice(&wm.leader_epoch.to_le_bytes());
    body[8..16].copy_from_slice(&wm.committed_index.to_le_bytes());
    body[16..24].copy_from_slice(&wm.applied_index.to_le_bytes());
    body[24..56].copy_from_slice(&wm.last_applied_hash);
    encode_framed(MAGIC_WATERMARK, &body)
}

fn decode_watermark(raw: &[u8]) -> Result<SyncWatermark, LmdbError> {
    let body = decode_framed(MAGIC_WATERMARK, raw)?;
    if body.len() != 56 {
        return Err(LmdbError::Validation(format!(
            "invalid replication watermark length {}",
            body.len()
        )));
    }
    Ok(SyncWatermark {
        leader_epoch: u64::from_le_bytes(body[0..8].try_into().unwrap()),
        committed_index: u64::from_le_bytes(body[8..16].try_into().unwrap()),
        applied_index: u64::from_le_bytes(body[16..24].try_into().unwrap()),
        last_applied_hash: body[24..56].try_into().unwrap(),
    })
}

fn encode_readiness(readiness: PersistedReadiness) -> Vec<u8> {
    encode_framed(MAGIC_READINESS, &[readiness as u8])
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

fn encode_prepared_record(prepared: &PreparedRecord) -> Result<Vec<u8>, LmdbError> {
    let payload_len = u32::try_from(prepared.payload.len()).map_err(|_| {
        LmdbError::Validation(format!(
            "prepared record payload length {} exceeds u32::MAX",
            prepared.payload.len()
        ))
    })?;
    let mut body = Vec::with_capacity(8 + 8 + 32 + 32 + 2 + 4 + prepared.payload.len());
    body.extend_from_slice(&prepared.leader_epoch.to_le_bytes());
    body.extend_from_slice(&prepared.index.to_le_bytes());
    body.extend_from_slice(&prepared.previous_hash);
    body.extend_from_slice(&prepared.record_hash);
    body.extend_from_slice(&prepared.writer_replica_id.to_le_bytes());
    body.extend_from_slice(&payload_len.to_le_bytes());
    body.extend_from_slice(&prepared.payload);
    Ok(encode_framed(MAGIC_PREPARED, &body))
}

fn decode_prepared_record(
    raw: &[u8],
    expected_index: Option<LogIndex>,
) -> Result<PreparedRecord, LmdbError> {
    let mut cursor = Cursor::new(decode_framed(MAGIC_PREPARED, raw)?);
    let leader_epoch = cursor.read_u64()?;
    let index = cursor.read_u64()?;
    let previous_hash = cursor.read_hash()?;
    let record_hash = cursor.read_hash()?;
    let writer_replica_id = cursor.read_u16()?;
    let payload_len = cursor.read_u32()? as usize;
    let payload = cursor.read_bytes(payload_len)?.to_vec();
    cursor.ensure_eof()?;

    if let Some(expected) = expected_index
        && index != expected
    {
        return Err(LmdbError::Validation(format!(
            "staged prepared record index {index} does not match key index {expected}"
        )));
    }
    if index == 0 || leader_epoch == 0 {
        return Err(LmdbError::Validation(format!(
            "invalid staged prepared record header (epoch={leader_epoch}, index={index})"
        )));
    }
    let computed = compute_record_hash(
        leader_epoch,
        index,
        previous_hash,
        writer_replica_id,
        &payload,
    );
    if record_hash != computed {
        return Err(LmdbError::Validation(format!(
            "staged prepared record hash mismatch at index {index}"
        )));
    }
    Ok(PreparedRecord {
        leader_epoch,
        index,
        previous_hash,
        record_hash,
        writer_replica_id,
        payload,
    })
}

fn encode_committed_record(record: &CommittedRecord) -> Result<Vec<u8>, LmdbError> {
    let payload_len = u32::try_from(record.payload.len()).map_err(|_| {
        LmdbError::Validation(format!(
            "committed record payload length {} exceeds u32::MAX",
            record.payload.len()
        ))
    })?;
    let ack_len = u16::try_from(record.proof.ack_replicas.len()).map_err(|_| {
        LmdbError::Validation(format!(
            "committed record ack replica count {} exceeds u16::MAX",
            record.proof.ack_replicas.len()
        ))
    })?;
    let mut body = Vec::with_capacity(
        8 + 8
            + 32
            + 32
            + 2
            + 4
            + record.payload.len()
            + 8
            + 8
            + 32
            + 2
            + 2
            + (ack_len as usize * 2),
    );
    body.extend_from_slice(&record.leader_epoch.to_le_bytes());
    body.extend_from_slice(&record.index.to_le_bytes());
    body.extend_from_slice(&record.previous_hash);
    body.extend_from_slice(&record.record_hash);
    body.extend_from_slice(&record.writer_replica_id.to_le_bytes());
    body.extend_from_slice(&payload_len.to_le_bytes());
    body.extend_from_slice(&record.payload);
    body.extend_from_slice(&record.proof.leader_epoch.to_le_bytes());
    body.extend_from_slice(&record.proof.index.to_le_bytes());
    body.extend_from_slice(&record.proof.record_hash);
    body.extend_from_slice(&record.proof.durable_ack_count.to_le_bytes());
    body.extend_from_slice(&ack_len.to_le_bytes());
    for &replica_id in &record.proof.ack_replicas {
        body.extend_from_slice(&replica_id.to_le_bytes());
    }
    Ok(encode_framed(MAGIC_COMMITTED, &body))
}

fn decode_committed_record(
    raw: &[u8],
    expected_index: Option<LogIndex>,
) -> Result<CommittedRecord, LmdbError> {
    let mut cursor = Cursor::new(decode_framed(MAGIC_COMMITTED, raw)?);
    let leader_epoch = cursor.read_u64()?;
    let index = cursor.read_u64()?;
    let previous_hash = cursor.read_hash()?;
    let record_hash = cursor.read_hash()?;
    let writer_replica_id = cursor.read_u16()?;
    let payload_len = cursor.read_u32()? as usize;
    let payload = cursor.read_bytes(payload_len)?.to_vec();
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
                "duplicate replica id {replica_id} in persisted commit proof at index {index}"
            )));
        }
    }
    cursor.ensure_eof()?;

    if let Some(expected) = expected_index
        && index != expected
    {
        return Err(LmdbError::Validation(format!(
            "committed log record index {index} does not match key index {expected}"
        )));
    }
    if index == 0 || leader_epoch == 0 {
        return Err(LmdbError::Validation(format!(
            "invalid committed log record header (epoch={leader_epoch}, index={index})"
        )));
    }
    let computed = compute_record_hash(
        leader_epoch,
        index,
        previous_hash,
        writer_replica_id,
        &payload,
    );
    if record_hash != computed {
        return Err(LmdbError::Validation(format!(
            "committed log record hash mismatch at index {index}"
        )));
    }
    let proof = CommitProof {
        leader_epoch: proof_epoch,
        index: proof_index,
        record_hash: proof_hash,
        ack_replicas,
        durable_ack_count,
    };
    if !proof.matches_record(leader_epoch, index, record_hash)
        || usize::from(proof.durable_ack_count) != proof.ack_replicas.len()
    {
        return Err(LmdbError::Validation(format!(
            "corrupt commit proof binding or count at index {index}"
        )));
    }
    Ok(CommittedRecord {
        leader_epoch,
        index,
        previous_hash,
        record_hash,
        writer_replica_id,
        payload,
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
