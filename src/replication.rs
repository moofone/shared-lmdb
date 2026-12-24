use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use thiserror::Error;

/// Identifier of a replica participating in replication.
pub type ReplicaId = u16;
/// Monotonically increasing fencing epoch assigned to an active writer.
pub type LeaderEpoch = u64;
/// Monotonically increasing index of a committed replication record (1-based).
pub type LogIndex = u64;
/// BLAKE3 digest linking committed records into a hash chain.
pub type LogHash = [u8; 32];

/// Domain-separation tag used when computing canonical record hashes.
const RECORD_HASH_DOMAIN: &[u8] = b"shared-lmdb:replication:record:v1";
/// Domain-separation tag used when computing canonical replica ack digests.
const ACK_DIGEST_DOMAIN: &[u8] = b"shared-lmdb:replication:ack:v1";

/// Computes the canonical domain-separated BLAKE3 hash for a replication record.
pub fn compute_record_hash(
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    previous_hash: LogHash,
    writer_replica_id: ReplicaId,
    payload: &[u8],
) -> LogHash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(RECORD_HASH_DOMAIN);
    hasher.update(&leader_epoch.to_le_bytes());
    hasher.update(&index.to_le_bytes());
    hasher.update(&previous_hash);
    hasher.update(&writer_replica_id.to_le_bytes());
    hasher.update(&(payload.len() as u64).to_le_bytes());
    hasher.update(payload);
    *hasher.finalize().as_bytes()
}

/// Computes the canonical domain-separated BLAKE3 digest for a passive replica ack.
pub fn compute_ack_digest(
    replica_id: ReplicaId,
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    record_hash: LogHash,
) -> LogHash {
    let mut hasher = blake3::Hasher::new();
    hasher.update(ACK_DIGEST_DOMAIN);
    hasher.update(&replica_id.to_le_bytes());
    hasher.update(&leader_epoch.to_le_bytes());
    hasher.update(&index.to_le_bytes());
    hasher.update(&record_hash);
    *hasher.finalize().as_bytes()
}

/// Durable replication progress watermark persisted by a replica.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SyncWatermark {
    /// Highest leader epoch observed at this watermark.
    pub leader_epoch: LeaderEpoch,
    /// Highest log index known to be committed.
    pub committed_index: LogIndex,
    /// Highest log index durably applied to local LMDB state.
    pub applied_index: LogIndex,
    /// Canonical hash of the record at `applied_index` (or zeros at index 0).
    pub last_applied_hash: LogHash,
}

impl SyncWatermark {
    /// Returns `true` when all committed records have been durably applied locally.
    pub fn is_fresh(&self) -> bool {
        self.committed_index == self.applied_index
    }
}

/// Lifecycle and eligibility state of a replica node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReplicaReadiness {
    /// Replica has not yet caught up to serve reads or writes.
    NotReady,
    /// Replica is blocking new requests and shifting traffic to a replacement.
    TrafficDraining,
    /// Passive replica is caught up and eligible to serve reads.
    FreshReadReplica,
    /// Fenced leader replica eligible to accept writes.
    ActiveWriter,
    /// Active writer has stopped accepting new writes and is draining in-flight commits.
    Draining,
    /// Replica drained cleanly and may safely stop.
    CleanShutdown,
    /// Replica fell behind or failed to apply a batch and needs catch-up.
    Stale,
    /// Replica lineage diverged from the committed log.
    Diverged,
    /// Replica encountered an inconsistent apply state requiring operator intervention.
    OperatorRecoveryRequired,
}

/// Policy specifying how many passive durable acknowledgements are required before commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DurabilityPolicy {
    /// Commits require no passive replica acknowledgements.
    LocalOnly,
    /// Commits require at least `min_acks` distinct passive replica acknowledgements.
    RequirePassiveAcks {
        /// Minimum distinct passive replica acknowledgements required (must be `>= 1`).
        min_acks: u16,
    },
}

impl DurabilityPolicy {
    /// Validates that the durability policy is well-formed.
    ///
    /// Rejects [`Self::RequirePassiveAcks`] with `min_acks == 0` so callers cannot
    /// accidentally disable durability guarantees.
    pub fn validate(self) -> Result<(), ReplicationError> {
        match self {
            Self::LocalOnly => Ok(()),
            Self::RequirePassiveAcks { min_acks: 0 } => {
                Err(ReplicationError::InvalidDurabilityPolicy {
                    reason: "RequirePassiveAcks min_acks must be at least 1",
                })
            }
            Self::RequirePassiveAcks { .. } => Ok(()),
        }
    }

    /// Returns `true` if `ack_count` satisfies this durability policy.
    pub fn is_satisfied_by(self, ack_count: u16) -> bool {
        match self {
            Self::LocalOnly => true,
            Self::RequirePassiveAcks { min_acks } => min_acks > 0 && ack_count >= min_acks,
        }
    }
}

/// Set of replica IDs permitted to participate in replication and satisfy commit proofs.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterMembership {
    members: BTreeSet<ReplicaId>,
}

impl ClusterMembership {
    /// Creates a new non-empty cluster membership from known replica IDs.
    pub fn new(members: impl IntoIterator<Item = ReplicaId>) -> Result<Self, ReplicationError> {
        let members: BTreeSet<ReplicaId> = members.into_iter().collect();
        if members.is_empty() {
            return Err(ReplicationError::InvalidClusterMembership);
        }
        Ok(Self { members })
    }

    /// Returns `true` if `replica_id` belongs to this cluster membership.
    pub fn contains(&self, replica_id: ReplicaId) -> bool {
        self.members.contains(&replica_id)
    }

    /// Returns the full set of known member replica IDs.
    pub fn members(&self) -> &BTreeSet<ReplicaId> {
        &self.members
    }

    /// Validates that `replica_id` belongs to this cluster membership.
    pub fn ensure_member(
        &self,
        index: LogIndex,
        replica_id: ReplicaId,
    ) -> Result<(), ReplicationError> {
        if !self.contains(replica_id) {
            return Err(ReplicationError::UnknownAckReplica { index, replica_id });
        }
        Ok(())
    }
}

/// Uncommitted record proposal produced by [`ActiveReplicatorState::prepare_payload`].
///
/// Preparing a record does not mutate the active writer's watermark, allowing
/// callers to abort or roll back local storage transactions cleanly before finalizing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedRecord {
    /// Leader epoch in which the proposal was prepared.
    pub leader_epoch: LeaderEpoch,
    /// Monotonic 1-based log index assigned to this proposal.
    pub index: LogIndex,
    /// Hash of the immediately preceding committed record (or zeros for index 1).
    pub previous_hash: LogHash,
    /// Canonical BLAKE3 hash computed via [`compute_record_hash`].
    pub record_hash: LogHash,
    /// Replica that originated and proposed the record.
    pub writer_replica_id: ReplicaId,
    /// Serialized domain mutation payload.
    pub payload: Vec<u8>,
}

impl PreparedRecord {
    /// Converts this prepared record into a [`CommittedRecord`] with the attached proof.
    pub fn into_committed(self, proof: CommitProof) -> CommittedRecord {
        CommittedRecord {
            leader_epoch: self.leader_epoch,
            index: self.index,
            previous_hash: self.previous_hash,
            record_hash: self.record_hash,
            writer_replica_id: self.writer_replica_id,
            payload: self.payload,
            proof,
        }
    }
}

/// Hook for cryptographically authenticating passive replica acknowledgements.
pub trait AckAuthenticator {
    /// Authentication error type.
    type Error: std::fmt::Display;

    /// Verifies the authenticity of `ack` (for example, checking an HMAC or Ed25519 signature).
    fn verify_ack(&self, ack: &ReplicaAck) -> Result<(), Self::Error>;
}

/// Durable acknowledgement emitted by a passive replica bound to an exact record tuple.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplicaAck {
    /// Replica emitting this durable acknowledgement.
    pub replica_id: ReplicaId,
    /// Leader epoch of the acknowledged record.
    pub leader_epoch: LeaderEpoch,
    /// Log index of the acknowledged record.
    pub index: LogIndex,
    /// Canonical hash of the acknowledged record.
    pub record_hash: LogHash,
    /// Domain-separated BLAKE3 digest computed via [`compute_ack_digest`].
    pub ack_digest: LogHash,
    /// Optional authentication tag (signature/MAC) verified via [`AckAuthenticator`].
    pub auth_tag: Option<Vec<u8>>,
}

impl ReplicaAck {
    /// Creates a new bound acknowledgement with its canonical BLAKE3 ack digest.
    pub fn new(
        replica_id: ReplicaId,
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        record_hash: LogHash,
    ) -> Self {
        let ack_digest = compute_ack_digest(replica_id, leader_epoch, index, record_hash);
        Self {
            replica_id,
            leader_epoch,
            index,
            record_hash,
            ack_digest,
            auth_tag: None,
        }
    }

    /// Creates a bound acknowledgement for a [`PreparedRecord`].
    pub fn for_prepared(replica_id: ReplicaId, prepared: &PreparedRecord) -> Self {
        Self::new(
            replica_id,
            prepared.leader_epoch,
            prepared.index,
            prepared.record_hash,
        )
    }

    /// Attaches an authentication tag (for example, a signature or MAC) to this ack.
    pub fn with_auth_tag(mut self, auth_tag: Vec<u8>) -> Self {
        self.auth_tag = Some(auth_tag);
        self
    }

    /// Returns `true` if `ack_digest` matches the canonical digest of the ack fields.
    pub fn verify_digest(&self) -> bool {
        self.ack_digest
            == compute_ack_digest(
                self.replica_id,
                self.leader_epoch,
                self.index,
                self.record_hash,
            )
    }

    /// Returns `true` if this acknowledgement is bound to the exact record tuple.
    pub fn matches_record(
        &self,
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        record_hash: LogHash,
    ) -> bool {
        self.leader_epoch == leader_epoch && self.index == index && self.record_hash == record_hash
    }

    /// Verifies both the canonical ack digest and binding to `prepared`.
    pub fn verify_for_prepared(&self, prepared: &PreparedRecord) -> Result<(), ReplicationError> {
        if !self.matches_record(prepared.leader_epoch, prepared.index, prepared.record_hash) {
            return Err(ReplicationError::InvalidReplicaAck {
                replica_id: self.replica_id,
                index: self.index,
                reason: "ack tuple does not match prepared record",
            });
        }
        if !self.verify_digest() {
            return Err(ReplicationError::InvalidReplicaAck {
                replica_id: self.replica_id,
                index: self.index,
                reason: "ack digest mismatch",
            });
        }
        Ok(())
    }

    /// Verifies the canonical ack digest and runs `authenticator`.
    pub fn verify_with<A>(&self, authenticator: &A) -> Result<(), ReplicationError>
    where
        A: AckAuthenticator,
    {
        if !self.verify_digest() {
            return Err(ReplicationError::InvalidReplicaAck {
                replica_id: self.replica_id,
                index: self.index,
                reason: "ack digest mismatch",
            });
        }
        authenticator
            .verify_ack(self)
            .map_err(|err| ReplicationError::AckAuthenticationFailed {
                replica_id: self.replica_id,
                index: self.index,
                reason: err.to_string(),
            })
    }
}

/// Proof of which replicas have durably acknowledged a specific replication record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitProof {
    /// Leader epoch of the record covered by this proof.
    pub leader_epoch: LeaderEpoch,
    /// Log index of the record covered by this proof.
    pub index: LogIndex,
    /// Canonical BLAKE3 hash of the record covered by this proof.
    pub record_hash: LogHash,
    /// Authoritative set of distinct replicas that durably acknowledged the record.
    pub ack_replicas: BTreeSet<ReplicaId>,
    /// Declared ack count verified against `ack_replicas.len()`.
    pub durable_ack_count: u16,
}

impl CommitProof {
    fn try_from_replica_set(
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        record_hash: LogHash,
        ack_replicas: BTreeSet<ReplicaId>,
    ) -> Result<Self, ReplicationError> {
        let durable_ack_count = u16::try_from(ack_replicas.len()).map_err(|_| {
            ReplicationError::InvalidCommitProof {
                index,
                declared_count: u16::MAX,
                actual_count: ack_replicas.len(),
            }
        })?;
        Ok(Self {
            leader_epoch,
            index,
            record_hash,
            ack_replicas,
            durable_ack_count,
        })
    }

    /// Creates an empty bound proof representing a local-only write with no passive acks.
    pub fn local_only(leader_epoch: LeaderEpoch, index: LogIndex, record_hash: LogHash) -> Self {
        Self {
            leader_epoch,
            index,
            record_hash,
            ack_replicas: BTreeSet::new(),
            durable_ack_count: 0,
        }
    }

    /// Builds a proof bound to `(leader_epoch, index, record_hash)` from acknowledging replica IDs.
    pub fn from_ack_replicas(
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        record_hash: LogHash,
        ids: impl IntoIterator<Item = ReplicaId>,
    ) -> Self {
        let ack_replicas: BTreeSet<ReplicaId> = ids.into_iter().collect();
        let durable_ack_count = ack_replicas.len().min(u16::MAX as usize) as u16;
        Self {
            leader_epoch,
            index,
            record_hash,
            ack_replicas,
            durable_ack_count,
        }
    }

    /// Builds a bound proof from [`ReplicaAck`] values after verifying binding and ack digests.
    pub fn from_acks(
        prepared: &PreparedRecord,
        acks: &[ReplicaAck],
    ) -> Result<Self, ReplicationError> {
        let mut ack_replicas = BTreeSet::new();
        for ack in acks {
            ack.verify_for_prepared(prepared)?;
            ack_replicas.insert(ack.replica_id);
        }
        Self::try_from_replica_set(
            prepared.leader_epoch,
            prepared.index,
            prepared.record_hash,
            ack_replicas,
        )
    }

    /// Builds a bound proof from [`ReplicaAck`] values after verifying binding, ack digests,
    /// and cryptographic authenticity via `authenticator`.
    pub fn from_verified_acks<A>(
        prepared: &PreparedRecord,
        acks: &[ReplicaAck],
        authenticator: &A,
    ) -> Result<Self, ReplicationError>
    where
        A: AckAuthenticator,
    {
        let mut ack_replicas = BTreeSet::new();
        for ack in acks {
            ack.verify_for_prepared(prepared)?;
            ack.verify_with(authenticator)?;
            ack_replicas.insert(ack.replica_id);
        }
        Self::try_from_replica_set(
            prepared.leader_epoch,
            prepared.index,
            prepared.record_hash,
            ack_replicas,
        )
    }

    /// Returns `true` if this proof is bound to the exact `(leader_epoch, index, record_hash)` tuple.
    pub fn matches_record(
        &self,
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        record_hash: LogHash,
    ) -> bool {
        self.leader_epoch == leader_epoch && self.index == index && self.record_hash == record_hash
    }

    /// Authoritative count of distinct acknowledging replicas derived from `ack_replicas`.
    pub fn effective_ack_count(&self) -> u16 {
        self.ack_replicas.len().min(u16::MAX as usize) as u16
    }

    /// Authoritative count of distinct acknowledging replicas excluding `writer_replica_id`.
    ///
    /// Durability checks must use this method so an active writer's self-ack never
    /// counts toward [`DurabilityPolicy::RequirePassiveAcks`].
    pub fn effective_ack_count_excluding(&self, writer_replica_id: ReplicaId) -> u16 {
        let excluded = usize::from(self.ack_replicas.contains(&writer_replica_id));
        self.ack_replicas
            .len()
            .saturating_sub(excluded)
            .min(u16::MAX as usize) as u16
    }
}

fn validate_commit_proof(
    proof: &CommitProof,
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    record_hash: LogHash,
) -> Result<(), ReplicationError> {
    if !proof.matches_record(leader_epoch, index, record_hash) {
        return Err(ReplicationError::CommitProofBindingMismatch {
            index,
            expected_epoch: leader_epoch,
            actual_epoch: proof.leader_epoch,
            expected_index: index,
            actual_index: proof.index,
            expected_hash: record_hash,
            actual_hash: proof.record_hash,
        });
    }
    let actual_len = proof.ack_replicas.len();
    if usize::from(proof.durable_ack_count) != actual_len {
        return Err(ReplicationError::InvalidCommitProof {
            index,
            declared_count: proof.durable_ack_count,
            actual_count: actual_len,
        });
    }
    Ok(())
}

/// Single replicated record committed to the replication log.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedRecord {
    /// Leader epoch in which the record was produced.
    pub leader_epoch: LeaderEpoch,
    /// Monotonic 1-based log index of the record.
    pub index: LogIndex,
    /// Hash of the immediately preceding record (or zeros for index 1).
    pub previous_hash: LogHash,
    /// Canonical BLAKE3 hash computed via [`compute_record_hash`].
    pub record_hash: LogHash,
    /// Replica that originated and wrote the record.
    pub writer_replica_id: ReplicaId,
    /// Serialized domain mutation payload.
    pub payload: Vec<u8>,
    /// Bound durability acknowledgement proof attached to this record.
    pub proof: CommitProof,
}

impl CommittedRecord {
    fn same_identity(&self, other: &Self) -> bool {
        self.leader_epoch == other.leader_epoch
            && self.index == other.index
            && self.previous_hash == other.previous_hash
            && self.record_hash == other.record_hash
            && self.writer_replica_id == other.writer_replica_id
            && self.payload == other.payload
    }
}

/// Ordered sequence of committed records transferred between replicas.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CommittedBatch {
    /// Records ordered by contiguous ascending log index.
    pub records: Vec<CommittedRecord>,
}

impl CommittedBatch {
    /// Returns an empty batch containing no records.
    pub fn empty() -> Self {
        Self {
            records: Vec::new(),
        }
    }

    /// Returns the index of the first record in the batch, if non-empty.
    pub fn first_index(&self) -> Option<LogIndex> {
        self.records.first().map(|record| record.index)
    }

    /// Returns the index of the last record in the batch, if non-empty.
    pub fn last_index(&self) -> Option<LogIndex> {
        self.records.last().map(|record| record.index)
    }
}

/// Summary produced after validating a [`CommittedBatch`] against a watermark.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ValidatedBatch {
    /// Index of the first record in the validated batch.
    pub first_index: LogIndex,
    /// Index of the last record in the validated batch.
    pub last_index: LogIndex,
    /// Number of records in the validated batch.
    pub record_count: usize,
    /// Expected replica watermark after applying the batch atomically.
    pub target_watermark: SyncWatermark,
}

/// Decision returned when reconciling local and remote replication lineages.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MergeDecision {
    /// Local and remote watermarks already match.
    AlreadyCurrent,
    /// Local replica can cleanly fast-forward by applying the remote suffix.
    FastForward {
        /// Number of remote records to apply.
        records_to_apply: usize,
    },
    /// Uncommitted local suffix may be quarantined before fast-forwarding.
    QuarantineUncommittedSuffixThenFastForward {
        /// First index of the unacknowledged local suffix to quarantine.
        quarantine_from_index: LogIndex,
        /// Number of remote records to apply after quarantining.
        records_to_apply: usize,
    },
    /// Committed lineages diverge and must not be merged automatically.
    RejectDivergedCommittedLineage {
        /// Local committed index where divergence was detected.
        local_index: LogIndex,
        /// Remote committed index where divergence was detected.
        remote_index: LogIndex,
    },
    /// Local replica must restore from a trusted snapshot.
    RestoreFromSnapshot {
        /// Index of the trusted snapshot to restore.
        trusted_index: LogIndex,
    },
}

/// Result of pulling committed records after a replica watermark.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FetchOutcome {
    /// Contiguous committed records after the requested watermark (possibly empty).
    Batch(CommittedBatch),
    /// Requested records were compacted away or cannot be served cleanly; caller must restore a snapshot.
    SnapshotRequired {
        /// Lowest log index still retained by the source log.
        earliest_available_index: LogIndex,
        /// Latest committed watermark currently held by the source log.
        latest_watermark: SyncWatermark,
    },
}

/// Domain-specific validation, divergence classification, and apply hooks.
pub trait ReplicatedLmdbDomain {
    /// Domain-specific error type.
    type Error;

    /// Validates a single committed record's payload.
    fn validate_record(&self, record: &CommittedRecord) -> Result<(), Self::Error>;

    /// Validates an ordered batch of committed records relative to `current`.
    fn validate_payload_chain(
        &self,
        current: SyncWatermark,
        records: &[CommittedRecord],
    ) -> Result<(), Self::Error>;

    /// Classifies how to reconcile divergent `local` and `remote` suffixes.
    fn classify_divergence(
        &self,
        local: SyncWatermark,
        remote: SyncWatermark,
        local_suffix: &[CommittedRecord],
        remote_suffix: &[CommittedRecord],
    ) -> Result<MergeDecision, Self::Error>;

    /// Atomically applies validated committed records and returns the new watermark.
    fn apply_committed_batch(
        &mut self,
        records: &[CommittedRecord],
    ) -> Result<SyncWatermark, Self::Error>;

    /// Applies a single uncommitted [`PreparedRecord`] during two-phase replication
    /// and returns the resulting watermark.
    fn apply_prepared_record(
        &mut self,
        prepared: &PreparedRecord,
    ) -> Result<SyncWatermark, Self::Error>;

    /// Flushes and durably syncs previously applied mutations to stable storage.
    fn sync_durable(&mut self) -> Result<(), Self::Error>;
}

/// Validates batch contiguity, epoch monotonicity, hash chaining, canonical record
/// hashes, proof binding/integrity, and passive durability relative to `current`.
pub fn validate_committed_batch(
    current: SyncWatermark,
    batch: &CommittedBatch,
    durability_policy: DurabilityPolicy,
) -> Result<ValidatedBatch, ReplicationError> {
    validate_committed_batch_inner(current, batch, durability_policy, None)
}

/// Validates a committed batch like [`validate_committed_batch`] and additionally
/// rejects any writer or acknowledging replica outside `membership`.
pub fn validate_committed_batch_with_membership(
    current: SyncWatermark,
    batch: &CommittedBatch,
    durability_policy: DurabilityPolicy,
    membership: &ClusterMembership,
) -> Result<ValidatedBatch, ReplicationError> {
    validate_committed_batch_inner(current, batch, durability_policy, Some(membership))
}

fn validate_committed_batch_inner(
    current: SyncWatermark,
    batch: &CommittedBatch,
    durability_policy: DurabilityPolicy,
    membership: Option<&ClusterMembership>,
) -> Result<ValidatedBatch, ReplicationError> {
    durability_policy.validate()?;
    let Some(first) = batch.records.first() else {
        return Err(ReplicationError::EmptyBatch);
    };
    if !current.is_fresh() {
        return Err(ReplicationError::StaleLocalWatermark {
            committed_index: current.committed_index,
            applied_index: current.applied_index,
        });
    }
    let first_expected_index =
        current
            .committed_index
            .checked_add(1)
            .ok_or(ReplicationError::LogIndexOverflow {
                index: current.committed_index,
            })?;
    if first.index != first_expected_index {
        return Err(ReplicationError::IndexGap {
            expected: first_expected_index,
            actual: first.index,
        });
    }
    if first.leader_epoch == 0 {
        return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
    }
    if first.leader_epoch < current.leader_epoch {
        return Err(ReplicationError::LeaderEpochRegression {
            previous: current.leader_epoch,
            actual: first.leader_epoch,
        });
    }
    if first.previous_hash != current.last_applied_hash {
        return Err(ReplicationError::PreviousHashMismatch { index: first.index });
    }

    let mut expected_index = Some(first_expected_index);
    let mut previous_hash = current.last_applied_hash;
    let mut leader_epoch = current.leader_epoch;
    let mut last = first;
    for record in &batch.records {
        let expected =
            expected_index.ok_or(ReplicationError::LogIndexOverflow { index: last.index })?;
        if record.index != expected {
            return Err(ReplicationError::IndexGap {
                expected,
                actual: record.index,
            });
        }
        if record.leader_epoch == 0 {
            return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
        }
        if record.leader_epoch < leader_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: leader_epoch,
                actual: record.leader_epoch,
            });
        }
        leader_epoch = record.leader_epoch;
        if record.previous_hash != previous_hash {
            return Err(ReplicationError::PreviousHashMismatch {
                index: record.index,
            });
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
            });
        }
        validate_commit_proof(
            &record.proof,
            record.leader_epoch,
            record.index,
            record.record_hash,
        )?;
        if let Some(membership) = membership {
            membership.ensure_member(record.index, record.writer_replica_id)?;
            for &ack_replica_id in &record.proof.ack_replicas {
                membership.ensure_member(record.index, ack_replica_id)?;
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
        previous_hash = record.record_hash;
        last = record;
        expected_index = expected.checked_add(1);
    }

    Ok(ValidatedBatch {
        first_index: first.index,
        last_index: last.index,
        record_count: batch.records.len(),
        target_watermark: SyncWatermark {
            leader_epoch: last.leader_epoch,
            committed_index: last.index,
            applied_index: last.index,
            last_applied_hash: last.record_hash,
        },
    })
}

fn is_passive_apply_eligible(readiness: ReplicaReadiness) -> bool {
    matches!(
        readiness,
        ReplicaReadiness::NotReady | ReplicaReadiness::Stale | ReplicaReadiness::FreshReadReplica
    )
}

/// State machine tracking a passive replica's watermark and readiness.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PassiveReplicaState {
    replica_id: ReplicaId,
    watermark: SyncWatermark,
    readiness: ReplicaReadiness,
}

impl PassiveReplicaState {
    /// Creates a new passive replica initialized to [`ReplicaReadiness::NotReady`].
    pub fn new(replica_id: ReplicaId, watermark: SyncWatermark) -> Self {
        Self {
            replica_id,
            watermark,
            readiness: ReplicaReadiness::NotReady,
        }
    }

    /// Returns this passive replica's identifier.
    pub fn replica_id(&self) -> ReplicaId {
        self.replica_id
    }

    /// Returns the last durably applied watermark.
    pub fn watermark(&self) -> SyncWatermark {
        self.watermark
    }

    /// Returns the current readiness state of this passive replica.
    pub fn readiness(&self) -> ReplicaReadiness {
        self.readiness
    }

    /// Validates, applies, and durably syncs a committed batch on `domain`, updating readiness.
    pub fn apply_batch<D>(
        &mut self,
        domain: &mut D,
        batch: &CommittedBatch,
        durability_policy: DurabilityPolicy,
    ) -> Result<ValidatedBatch, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        self.apply_batch_inner(domain, batch, durability_policy, None)
    }

    /// Validates, applies, and durably syncs a committed batch while enforcing `membership`.
    pub fn apply_batch_with_membership<D>(
        &mut self,
        domain: &mut D,
        batch: &CommittedBatch,
        durability_policy: DurabilityPolicy,
        membership: &ClusterMembership,
    ) -> Result<ValidatedBatch, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        self.apply_batch_inner(domain, batch, durability_policy, Some(membership))
    }

    fn apply_batch_inner<D>(
        &mut self,
        domain: &mut D,
        batch: &CommittedBatch,
        durability_policy: DurabilityPolicy,
        membership: Option<&ClusterMembership>,
    ) -> Result<ValidatedBatch, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        if !is_passive_apply_eligible(self.readiness) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: self.readiness,
            });
        }
        let plan =
            validate_committed_batch_inner(self.watermark, batch, durability_policy, membership)?;
        domain
            .validate_payload_chain(self.watermark, batch.records.as_slice())
            .map_err(|err| ReplicationError::DomainValidation(err.to_string()))?;
        let applied = match domain.apply_committed_batch(batch.records.as_slice()) {
            Ok(watermark) => watermark,
            Err(err) => {
                if self.readiness == ReplicaReadiness::FreshReadReplica {
                    self.readiness = ReplicaReadiness::Stale;
                }
                return Err(ReplicationError::DomainApply(err.to_string()));
            }
        };
        if applied != plan.target_watermark {
            self.readiness = ReplicaReadiness::OperatorRecoveryRequired;
            return Err(ReplicationError::AppliedWatermarkMismatch {
                expected: plan.target_watermark,
                actual: applied,
            });
        }
        if let Err(err) = domain.sync_durable() {
            if self.readiness == ReplicaReadiness::FreshReadReplica {
                self.readiness = ReplicaReadiness::Stale;
            }
            return Err(ReplicationError::DomainSync(err.to_string()));
        }
        self.watermark = applied;
        self.readiness = ReplicaReadiness::FreshReadReplica;
        Ok(plan)
    }

    /// Validates, applies, and durably syncs an uncommitted [`PreparedRecord`] without
    /// requiring a pre-populated quorum [`CommitProof`], then emits a bound [`ReplicaAck`].
    ///
    /// Does not promote `NotReady` or `Stale` replicas to [`ReplicaReadiness::FreshReadReplica`]
    /// because the record has not yet been quorum-committed.
    pub fn apply_prepared<D>(
        &mut self,
        domain: &mut D,
        prepared: &PreparedRecord,
    ) -> Result<ReplicaAck, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        if !is_passive_apply_eligible(self.readiness) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: self.readiness,
            });
        }
        if !self.watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: self.watermark.committed_index,
                applied_index: self.watermark.applied_index,
            });
        }
        let next_index = self.watermark.committed_index.checked_add(1).ok_or(
            ReplicationError::LogIndexOverflow {
                index: self.watermark.committed_index,
            },
        )?;
        if prepared.index != next_index {
            return Err(ReplicationError::IndexGap {
                expected: next_index,
                actual: prepared.index,
            });
        }
        if prepared.leader_epoch == 0 {
            return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
        }
        if prepared.leader_epoch < self.watermark.leader_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: self.watermark.leader_epoch,
                actual: prepared.leader_epoch,
            });
        }
        if prepared.previous_hash != self.watermark.last_applied_hash {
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
        let target_watermark = SyncWatermark {
            leader_epoch: prepared.leader_epoch,
            committed_index: prepared.index,
            applied_index: prepared.index,
            last_applied_hash: prepared.record_hash,
        };
        let applied = match domain.apply_prepared_record(prepared) {
            Ok(watermark) => watermark,
            Err(err) => {
                if self.readiness == ReplicaReadiness::FreshReadReplica {
                    self.readiness = ReplicaReadiness::Stale;
                }
                return Err(ReplicationError::DomainApply(err.to_string()));
            }
        };
        if applied != target_watermark {
            self.readiness = ReplicaReadiness::OperatorRecoveryRequired;
            return Err(ReplicationError::AppliedWatermarkMismatch {
                expected: target_watermark,
                actual: applied,
            });
        }
        if let Err(err) = domain.sync_durable() {
            if self.readiness == ReplicaReadiness::FreshReadReplica {
                self.readiness = ReplicaReadiness::Stale;
            }
            return Err(ReplicationError::DomainSync(err.to_string()));
        }
        self.watermark = applied;
        Ok(ReplicaAck::for_prepared(self.replica_id, prepared))
    }

    /// Installs a trusted snapshot watermark after external snapshot restore.
    ///
    /// Transitions eligible replicas to [`ReplicaReadiness::Stale`] so callers must
    /// catch up via [`Self::apply_batch`] (confirming continuity with the committed log)
    /// before serving reads as [`ReplicaReadiness::FreshReadReplica`].
    pub fn install_snapshot(
        &mut self,
        snapshot_watermark: SyncWatermark,
    ) -> Result<(), ReplicationError> {
        if matches!(
            self.readiness,
            ReplicaReadiness::CleanShutdown
                | ReplicaReadiness::OperatorRecoveryRequired
                | ReplicaReadiness::ActiveWriter
                | ReplicaReadiness::Draining
                | ReplicaReadiness::TrafficDraining
        ) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: self.readiness,
            });
        }
        if !snapshot_watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: snapshot_watermark.committed_index,
                applied_index: snapshot_watermark.applied_index,
            });
        }
        if snapshot_watermark.applied_index > 0 && snapshot_watermark.leader_epoch == 0 {
            return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
        }
        if snapshot_watermark.leader_epoch < self.watermark.leader_epoch {
            return Err(ReplicationError::LeaderEpochRegression {
                previous: self.watermark.leader_epoch,
                actual: snapshot_watermark.leader_epoch,
            });
        }
        if snapshot_watermark.applied_index < self.watermark.applied_index {
            return Err(ReplicationError::SnapshotIndexRegression {
                current_index: self.watermark.applied_index,
                snapshot_index: snapshot_watermark.applied_index,
            });
        }
        self.watermark = snapshot_watermark;
        self.readiness = ReplicaReadiness::Stale;
        Ok(())
    }

    /// Marks this replica as [`ReplicaReadiness::Diverged`].
    pub fn mark_diverged(&mut self) {
        self.readiness = ReplicaReadiness::Diverged;
    }
}

/// RAII guard tracking an in-flight commit on an [`ActiveReplicatorState`].
///
/// Automatically decrements the active writer's in-flight commit counter when
/// dropped, including on early `?` returns or stack unwinding during panics.
#[must_use = "dropping InFlightCommitGuard immediately marks the commit finished"]
#[derive(Debug)]
pub struct InFlightCommitGuard {
    counter: Arc<AtomicU32>,
}

impl Drop for InFlightCommitGuard {
    fn drop(&mut self) {
        let mut current = self.counter.load(Ordering::Acquire);
        while let Some(next) = current.checked_sub(1) {
            match self.counter.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }
}

/// State machine tracking a fenced active writer replica.
pub struct ActiveReplicatorState {
    replica_id: ReplicaId,
    leader_epoch: LeaderEpoch,
    watermark: SyncWatermark,
    durability_policy: DurabilityPolicy,
    readiness: ReplicaReadiness,
    membership: Option<ClusterMembership>,
    in_flight_commits: Arc<AtomicU32>,
}

impl Clone for ActiveReplicatorState {
    fn clone(&self) -> Self {
        Self {
            replica_id: self.replica_id,
            leader_epoch: self.leader_epoch,
            watermark: self.watermark,
            durability_policy: self.durability_policy,
            readiness: self.readiness,
            membership: self.membership.clone(),
            in_flight_commits: Arc::clone(&self.in_flight_commits),
        }
    }
}

impl std::fmt::Debug for ActiveReplicatorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ActiveReplicatorState")
            .field("replica_id", &self.replica_id)
            .field("leader_epoch", &self.leader_epoch)
            .field("watermark", &self.watermark)
            .field("durability_policy", &self.durability_policy)
            .field("readiness", &self.readiness)
            .field("membership", &self.membership)
            .field("in_flight_commits", &self.in_flight_commits())
            .finish()
    }
}

impl PartialEq for ActiveReplicatorState {
    fn eq(&self, other: &Self) -> bool {
        self.replica_id == other.replica_id
            && self.leader_epoch == other.leader_epoch
            && self.watermark == other.watermark
            && self.durability_policy == other.durability_policy
            && self.readiness == other.readiness
            && self.membership == other.membership
            && self.in_flight_commits() == other.in_flight_commits()
    }
}

impl Eq for ActiveReplicatorState {}

/// Traffic-routing state of a replica during safe shutdown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TrafficDrainState {
    /// Replica is actively serving client traffic.
    Serving,
    /// New requests are blocked from entering the replica.
    NewRequestsBlocked,
    /// Traffic has been redirected to `replacement_replica_id`.
    RoutedAway {
        /// Replacement replica receiving routed traffic.
        replacement_replica_id: ReplicaId,
    },
}

/// Gateway or load-balancer control plane used during safe active shutdown.
pub trait TrafficDrain {
    /// Transport or control-plane error type.
    type Error;

    /// Blocks new incoming requests destined for `replica_id`.
    fn block_new_requests(&mut self, replica_id: ReplicaId) -> Result<(), Self::Error>;

    /// Routes client traffic from `draining_replica_id` to `replacement_replica_id`.
    fn route_to_replacement(
        &mut self,
        draining_replica_id: ReplicaId,
        replacement_replica_id: ReplicaId,
    ) -> Result<(), Self::Error>;

    /// Verifies which replacement replica currently receives redirected traffic, if any.
    fn verify_routed_away(
        &self,
        draining_replica_id: ReplicaId,
    ) -> Result<Option<ReplicaId>, Self::Error>;
}

/// Validated plan describing which replacement takes traffic during safe shutdown.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SafeShutdownPlan {
    /// Replica being drained and shut down.
    pub draining_replica_id: ReplicaId,
    /// Distinct replacement replica that will serve traffic.
    pub replacement_replica_id: ReplicaId,
}

impl SafeShutdownPlan {
    /// Creates a new shutdown plan, rejecting self-replacement.
    pub fn new(
        draining_replica_id: ReplicaId,
        replacement_replica_id: ReplicaId,
    ) -> Result<Self, ReplicationError> {
        if draining_replica_id == replacement_replica_id {
            return Err(ReplicationError::InvalidReplacementReplica {
                replica_id: draining_replica_id,
            });
        }
        Ok(Self {
            draining_replica_id,
            replacement_replica_id,
        })
    }
}

impl ActiveReplicatorState {
    /// Promotes a replica to active writer under a strictly newer fencing epoch,
    /// a fresh local watermark, and a valid durability policy.
    pub fn fenced(
        replica_id: ReplicaId,
        leader_epoch: LeaderEpoch,
        watermark: SyncWatermark,
        durability_policy: DurabilityPolicy,
    ) -> Result<Self, ReplicationError> {
        Self::fenced_inner(replica_id, leader_epoch, watermark, durability_policy, None)
    }

    /// Promotes a replica to active writer while enforcing `membership` on the writer
    /// and on every future commit proof.
    pub fn fenced_with_membership(
        replica_id: ReplicaId,
        leader_epoch: LeaderEpoch,
        watermark: SyncWatermark,
        durability_policy: DurabilityPolicy,
        membership: ClusterMembership,
    ) -> Result<Self, ReplicationError> {
        membership.ensure_member(watermark.committed_index, replica_id)?;
        Self::fenced_inner(
            replica_id,
            leader_epoch,
            watermark,
            durability_policy,
            Some(membership),
        )
    }

    fn fenced_inner(
        replica_id: ReplicaId,
        leader_epoch: LeaderEpoch,
        watermark: SyncWatermark,
        durability_policy: DurabilityPolicy,
        membership: Option<ClusterMembership>,
    ) -> Result<Self, ReplicationError> {
        durability_policy.validate()?;
        if leader_epoch <= watermark.leader_epoch {
            return Err(ReplicationError::StaleFence {
                current_epoch: watermark.leader_epoch,
                requested_epoch: leader_epoch,
            });
        }
        if !watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: watermark.committed_index,
                applied_index: watermark.applied_index,
            });
        }
        Ok(Self {
            replica_id,
            leader_epoch,
            watermark: SyncWatermark {
                leader_epoch,
                ..watermark
            },
            durability_policy,
            readiness: ReplicaReadiness::ActiveWriter,
            membership,
            in_flight_commits: Arc::new(AtomicU32::new(0)),
        })
    }

    /// Returns this active writer's replica identifier.
    pub fn replica_id(&self) -> ReplicaId {
        self.replica_id
    }

    /// Returns the current fencing epoch held by this writer.
    pub fn leader_epoch(&self) -> LeaderEpoch {
        self.leader_epoch
    }

    /// Returns the last durably committed and applied watermark.
    pub fn watermark(&self) -> SyncWatermark {
        self.watermark
    }

    /// Returns the durability policy enforced on every commit.
    pub fn durability_policy(&self) -> DurabilityPolicy {
        self.durability_policy
    }

    /// Returns the current readiness state of this writer.
    pub fn readiness(&self) -> ReplicaReadiness {
        self.readiness
    }

    /// Returns the configured cluster membership, if any.
    pub fn membership(&self) -> Option<&ClusterMembership> {
        self.membership.as_ref()
    }

    /// Returns the number of currently tracked in-flight commits.
    pub fn in_flight_commits(&self) -> u32 {
        self.in_flight_commits.load(Ordering::Acquire)
    }

    /// Begins tracking an in-flight commit while active and returns an RAII guard
    /// that decrements the counter automatically on drop (including panic unwind).
    pub fn begin_commit(&self) -> Result<InFlightCommitGuard, ReplicationError> {
        if self.readiness != ReplicaReadiness::ActiveWriter {
            return Err(ReplicationError::NotActiveWriter);
        }
        let mut current = self.in_flight_commits.load(Ordering::Acquire);
        loop {
            let next = current
                .checked_add(1)
                .ok_or(ReplicationError::InFlightCommitOverflow)?;
            match self.in_flight_commits.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        Ok(InFlightCommitGuard {
            counter: Arc::clone(&self.in_flight_commits),
        })
    }

    /// Phase 1 of two-phase commit: validates writer readiness, watermark freshness,
    /// and index overflow, computes the canonical record hash, and returns a
    /// [`PreparedRecord`] **without mutating `self.watermark`**.
    ///
    /// Callers sharing an LMDB write transaction MUST call `prepare_payload` before
    /// `wtxn.commit()` / `force_sync()` and [`Self::finalize_prepared`] only after
    /// durable sync and passive quorum acks succeed, ensuring rollbacks leave this
    /// state machine consistent with disk.
    pub fn prepare_payload(&self, payload: Vec<u8>) -> Result<PreparedRecord, ReplicationError> {
        if self.readiness != ReplicaReadiness::ActiveWriter {
            return Err(ReplicationError::NotActiveWriter);
        }
        if !self.watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: self.watermark.committed_index,
                applied_index: self.watermark.applied_index,
            });
        }
        let next_index = self.watermark.committed_index.checked_add(1).ok_or(
            ReplicationError::LogIndexOverflow {
                index: self.watermark.committed_index,
            },
        )?;
        let record_hash = compute_record_hash(
            self.leader_epoch,
            next_index,
            self.watermark.last_applied_hash,
            self.replica_id,
            &payload,
        );
        Ok(PreparedRecord {
            leader_epoch: self.leader_epoch,
            index: next_index,
            previous_hash: self.watermark.last_applied_hash,
            record_hash,
            writer_replica_id: self.replica_id,
            payload,
        })
    }

    /// Phase 2 of two-phase commit: validates `prepared`, proof binding and count,
    /// optional cluster membership, and passive durability before advancing `self.watermark`.
    ///
    /// Permitted while [`ReplicaReadiness::ActiveWriter`], or while
    /// [`ReplicaReadiness::Draining`] with at least one active [`InFlightCommitGuard`]
    /// so already-admitted commits can finish before clean shutdown.
    pub fn finalize_prepared(
        &mut self,
        prepared: PreparedRecord,
        proof: CommitProof,
    ) -> Result<CommittedRecord, ReplicationError> {
        let can_finalize_during_drain =
            self.readiness == ReplicaReadiness::Draining && self.in_flight_commits() > 0;
        if self.readiness != ReplicaReadiness::ActiveWriter && !can_finalize_during_drain {
            return Err(ReplicationError::NotActiveWriter);
        }
        if !self.watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: self.watermark.committed_index,
                applied_index: self.watermark.applied_index,
            });
        }
        let next_index = self.watermark.committed_index.checked_add(1).ok_or(
            ReplicationError::LogIndexOverflow {
                index: self.watermark.committed_index,
            },
        )?;
        if prepared.leader_epoch != self.leader_epoch {
            return Err(ReplicationError::PreparedRecordMismatch {
                index: prepared.index,
                field: "leader_epoch",
            });
        }
        if prepared.index != next_index {
            return Err(ReplicationError::IndexGap {
                expected: next_index,
                actual: prepared.index,
            });
        }
        if prepared.previous_hash != self.watermark.last_applied_hash {
            return Err(ReplicationError::PreviousHashMismatch {
                index: prepared.index,
            });
        }
        if prepared.writer_replica_id != self.replica_id {
            return Err(ReplicationError::PreparedRecordMismatch {
                index: prepared.index,
                field: "writer_replica_id",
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
        self.durability_policy.validate()?;
        validate_commit_proof(
            &proof,
            prepared.leader_epoch,
            prepared.index,
            prepared.record_hash,
        )?;
        if let Some(membership) = &self.membership {
            membership.ensure_member(prepared.index, prepared.writer_replica_id)?;
            for &ack_replica_id in &proof.ack_replicas {
                membership.ensure_member(prepared.index, ack_replica_id)?;
            }
        }
        let effective_passive_acks = proof.effective_ack_count_excluding(self.replica_id);
        if !self
            .durability_policy
            .is_satisfied_by(effective_passive_acks)
        {
            return Err(ReplicationError::InsufficientDurability {
                index: prepared.index,
                required_acks: match self.durability_policy {
                    DurabilityPolicy::LocalOnly => 0,
                    DurabilityPolicy::RequirePassiveAcks { min_acks } => min_acks,
                },
                actual_acks: effective_passive_acks,
            });
        }
        let record = prepared.into_committed(proof);
        self.watermark = SyncWatermark {
            leader_epoch: self.leader_epoch,
            committed_index: record.index,
            applied_index: record.index,
            last_applied_hash: record.record_hash,
        };
        Ok(record)
    }

    /// Transitions an active writer directly into [`ReplicaReadiness::Draining`].
    ///
    /// Rejects [`ReplicaReadiness::TrafficDraining`] so callers cannot bypass failed
    /// gateway redirection verification; advance from `TrafficDraining` only by
    /// completing [`Self::start_safe_shutdown`].
    pub fn start_draining(&mut self) -> Result<(), ReplicationError> {
        match self.readiness {
            ReplicaReadiness::ActiveWriter | ReplicaReadiness::Draining => {
                self.readiness = ReplicaReadiness::Draining;
                Ok(())
            }
            ReplicaReadiness::CleanShutdown => Ok(()),
            _ => Err(ReplicationError::CannotDrainReplica {
                readiness: self.readiness,
            }),
        }
    }

    /// Blocks traffic, routes clients to the replacement replica, verifies routing,
    /// and transitions to [`ReplicaReadiness::Draining`].
    pub fn start_safe_shutdown<T>(
        &mut self,
        traffic: &mut T,
        plan: SafeShutdownPlan,
    ) -> Result<(), ReplicationError>
    where
        T: TrafficDrain,
        T::Error: std::fmt::Display,
    {
        if !matches!(
            self.readiness,
            ReplicaReadiness::ActiveWriter | ReplicaReadiness::TrafficDraining
        ) {
            return Err(ReplicationError::CannotDrainReplica {
                readiness: self.readiness,
            });
        }
        if plan.draining_replica_id != self.replica_id {
            return Err(ReplicationError::WrongShutdownReplica {
                expected: self.replica_id,
                actual: plan.draining_replica_id,
            });
        }
        traffic
            .block_new_requests(self.replica_id)
            .map_err(|err| ReplicationError::TrafficDrain(err.to_string()))?;
        self.readiness = ReplicaReadiness::TrafficDraining;
        traffic
            .route_to_replacement(self.replica_id, plan.replacement_replica_id)
            .map_err(|err| ReplicationError::TrafficDrain(err.to_string()))?;
        let routed_to = traffic
            .verify_routed_away(self.replica_id)
            .map_err(|err| ReplicationError::TrafficDrain(err.to_string()))?;
        if routed_to != Some(plan.replacement_replica_id) {
            return Err(ReplicationError::TrafficStillTargetsDrainingReplica {
                replica_id: self.replica_id,
            });
        }
        self.readiness = ReplicaReadiness::Draining;
        Ok(())
    }

    /// Returns `true` when the replica is drained with zero in-flight commits and a fresh watermark.
    pub fn can_shutdown_cleanly(&self) -> bool {
        matches!(
            self.readiness,
            ReplicaReadiness::Draining | ReplicaReadiness::CleanShutdown
        ) && self.in_flight_commits() == 0
            && self.watermark.is_fresh()
    }

    /// Completes shutdown once [`Self::can_shutdown_cleanly`] holds.
    pub fn complete_clean_shutdown(&mut self) -> Result<SyncWatermark, ReplicationError> {
        let in_flight_commits = self.in_flight_commits();
        if !matches!(
            self.readiness,
            ReplicaReadiness::Draining | ReplicaReadiness::CleanShutdown
        ) || in_flight_commits != 0
            || !self.watermark.is_fresh()
        {
            return Err(ReplicationError::ShutdownNotClean {
                in_flight_commits,
                watermark: self.watermark,
            });
        }
        self.readiness = ReplicaReadiness::CleanShutdown;
        Ok(self.watermark)
    }
}

/// Transport abstraction for fetching committed records after a watermark.
pub trait ReplicationTransport {
    /// Error type returned by the transport implementation.
    type Error;

    /// Fetches up to `max_records` committed records strictly after `watermark`,
    /// or signals [`FetchOutcome::SnapshotRequired`] when older entries were compacted.
    fn fetch_after(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
    ) -> Result<FetchOutcome, Self::Error>;
}

/// In-memory committed log suitable for tests and deterministic simulations.
#[derive(Clone, Debug, Default)]
pub struct InMemoryCommittedLog {
    records: BTreeMap<LogIndex, CommittedRecord>,
    min_retained_index: LogIndex,
    latest_watermark: SyncWatermark,
}

/// In-memory implementation of [`TrafficDrain`] for tests and simulations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InMemoryTrafficDrain {
    serving_replica_id: ReplicaId,
    states: BTreeMap<ReplicaId, TrafficDrainState>,
}

impl InMemoryTrafficDrain {
    /// Creates a new drain controller with `serving_replica_id` actively serving.
    pub fn new(serving_replica_id: ReplicaId) -> Self {
        let mut states = BTreeMap::new();
        states.insert(serving_replica_id, TrafficDrainState::Serving);
        Self {
            serving_replica_id,
            states,
        }
    }

    /// Returns the replica ID currently receiving traffic.
    pub fn serving_replica_id(&self) -> ReplicaId {
        self.serving_replica_id
    }
}

impl TrafficDrain for InMemoryTrafficDrain {
    type Error = ReplicationError;

    fn block_new_requests(&mut self, replica_id: ReplicaId) -> Result<(), Self::Error> {
        if matches!(
            self.states.get(&replica_id),
            Some(TrafficDrainState::RoutedAway { .. })
        ) {
            return Ok(());
        }
        self.states
            .insert(replica_id, TrafficDrainState::NewRequestsBlocked);
        Ok(())
    }

    fn route_to_replacement(
        &mut self,
        draining_replica_id: ReplicaId,
        replacement_replica_id: ReplicaId,
    ) -> Result<(), Self::Error> {
        if draining_replica_id == replacement_replica_id {
            return Err(ReplicationError::InvalidReplacementReplica {
                replica_id: draining_replica_id,
            });
        }
        self.serving_replica_id = replacement_replica_id;
        self.states.insert(
            draining_replica_id,
            TrafficDrainState::RoutedAway {
                replacement_replica_id,
            },
        );
        self.states
            .insert(replacement_replica_id, TrafficDrainState::Serving);
        Ok(())
    }

    fn verify_routed_away(
        &self,
        draining_replica_id: ReplicaId,
    ) -> Result<Option<ReplicaId>, Self::Error> {
        Ok(match self.states.get(&draining_replica_id) {
            Some(TrafficDrainState::RoutedAway {
                replacement_replica_id,
            }) => Some(*replacement_replica_id),
            _ => None,
        })
    }
}

impl InMemoryCommittedLog {
    /// Returns the latest committed watermark appended to this log.
    pub fn latest_watermark(&self) -> SyncWatermark {
        self.latest_watermark
    }

    /// Returns the minimum index retained after compaction.
    pub fn min_retained_index(&self) -> LogIndex {
        self.min_retained_index
    }

    /// Appends a committed record after validating `leader_epoch > 0`, `index >= 1`,
    /// genesis constraints, canonical hash, bound proof integrity, monotonic ack merging
    /// for identical re-appends, conflict freedom, and contiguous hash/epoch chaining.
    pub fn append(&mut self, record: CommittedRecord) -> Result<(), ReplicationError> {
        if record.index == 0 {
            return Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 0,
            });
        }
        if record.leader_epoch == 0 {
            return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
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
            });
        }
        validate_commit_proof(
            &record.proof,
            record.leader_epoch,
            record.index,
            record.record_hash,
        )?;
        if let Some(existing) = self.records.get_mut(&record.index) {
            if !existing.same_identity(&record) {
                return Err(ReplicationError::ConflictingRecord {
                    index: record.index,
                });
            }
            if record
                .proof
                .ack_replicas
                .is_superset(&existing.proof.ack_replicas)
            {
                existing.proof = record.proof;
                return Ok(());
            }
            if existing
                .proof
                .ack_replicas
                .is_superset(&record.proof.ack_replicas)
            {
                return Ok(());
            }
            let mut merged = existing.proof.ack_replicas.clone();
            merged.extend(record.proof.ack_replicas);
            existing.proof = CommitProof::try_from_replica_set(
                existing.leader_epoch,
                existing.index,
                existing.record_hash,
                merged,
            )?;
            return Ok(());
        }
        if let Some((_, last)) = self.records.last_key_value() {
            let expected_index = last
                .index
                .checked_add(1)
                .ok_or(ReplicationError::LogIndexOverflow { index: last.index })?;
            if record.index != expected_index {
                return Err(ReplicationError::IndexGap {
                    expected: expected_index,
                    actual: record.index,
                });
            }
            if record.leader_epoch < last.leader_epoch {
                return Err(ReplicationError::LeaderEpochRegression {
                    previous: last.leader_epoch,
                    actual: record.leader_epoch,
                });
            }
            if record.previous_hash != last.record_hash {
                return Err(ReplicationError::PreviousHashMismatch {
                    index: record.index,
                });
            }
        } else if self.latest_watermark.committed_index > 0 {
            let expected_index = self.latest_watermark.committed_index.checked_add(1).ok_or(
                ReplicationError::LogIndexOverflow {
                    index: self.latest_watermark.committed_index,
                },
            )?;
            if record.index != expected_index {
                return Err(ReplicationError::IndexGap {
                    expected: expected_index,
                    actual: record.index,
                });
            }
            if record.leader_epoch < self.latest_watermark.leader_epoch {
                return Err(ReplicationError::LeaderEpochRegression {
                    previous: self.latest_watermark.leader_epoch,
                    actual: record.leader_epoch,
                });
            }
            if record.previous_hash != self.latest_watermark.last_applied_hash {
                return Err(ReplicationError::PreviousHashMismatch {
                    index: record.index,
                });
            }
        } else if self.min_retained_index <= 1 {
            if record.index != 1 {
                return Err(ReplicationError::IndexGap {
                    expected: 1,
                    actual: record.index,
                });
            }
            if record.previous_hash != [0; 32] {
                return Err(ReplicationError::PreviousHashMismatch {
                    index: record.index,
                });
            }
        }
        self.latest_watermark = SyncWatermark {
            leader_epoch: record.leader_epoch,
            committed_index: record.index,
            applied_index: record.index,
            last_applied_hash: record.record_hash,
        };
        self.records.insert(record.index, record);
        Ok(())
    }

    /// Compacts away all retained records with an index strictly below `min_retained_index`,
    /// clamped to `latest_watermark.committed_index.saturating_add(1)`.
    pub fn trim_before(&mut self, min_retained_index: LogIndex) {
        let max_allowed = self.latest_watermark.committed_index.saturating_add(1);
        let clamped = min_retained_index.min(max_allowed);
        self.min_retained_index = self.min_retained_index.max(clamped);
        self.records
            .retain(|&index, _| index >= self.min_retained_index);
    }

    fn earliest_available_index(&self) -> LogIndex {
        self.records.keys().next().copied().unwrap_or_else(|| {
            self.min_retained_index
                .max(self.latest_watermark.committed_index.saturating_add(1))
        })
    }

    /// Fetches up to `max_records` retained records strictly after `watermark`.
    ///
    /// Returns an empty batch if `max_records == 0` or `watermark.committed_index == LogIndex::MAX`.
    pub fn fetch_after(&self, watermark: SyncWatermark, max_records: u16) -> CommittedBatch {
        if max_records == 0 {
            return CommittedBatch::empty();
        }
        let Some(start) = watermark.committed_index.checked_add(1) else {
            return CommittedBatch::empty();
        };
        let records = self
            .records
            .range(start..)
            .take(max_records as usize)
            .map(|(_, record)| record.clone())
            .collect();
        CommittedBatch { records }
    }

    /// Fetches up to `max_records` records strictly after `watermark`, returning errors
    /// when `watermark` is unfresh, ahead of the log tip, or disagrees with retained/tip hashes.
    pub fn try_fetch_outcome_after(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
    ) -> Result<FetchOutcome, ReplicationError> {
        if !watermark.is_fresh() {
            return Err(ReplicationError::StaleLocalWatermark {
                committed_index: watermark.committed_index,
                applied_index: watermark.applied_index,
            });
        }
        if watermark.committed_index == 0 && watermark.last_applied_hash != [0; 32] {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: self.latest_watermark.committed_index,
                remote_index: watermark.committed_index,
            });
        }
        if watermark.committed_index > self.latest_watermark.committed_index {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: self.latest_watermark.committed_index,
                remote_index: watermark.committed_index,
            });
        }
        if watermark.committed_index == self.latest_watermark.committed_index
            && watermark.last_applied_hash != self.latest_watermark.last_applied_hash
        {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: self.latest_watermark.committed_index,
                remote_index: watermark.committed_index,
            });
        }
        if watermark.committed_index > 0
            && let Some(retained) = self.records.get(&watermark.committed_index)
            && retained.record_hash != watermark.last_applied_hash
        {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: self.latest_watermark.committed_index,
                remote_index: watermark.committed_index,
            });
        }
        let earliest_available_index = self.earliest_available_index();
        let Some(start) = watermark.committed_index.checked_add(1) else {
            return Ok(FetchOutcome::Batch(CommittedBatch::empty()));
        };
        if start < earliest_available_index
            && watermark.committed_index < self.latest_watermark.committed_index
        {
            return Ok(FetchOutcome::SnapshotRequired {
                earliest_available_index,
                latest_watermark: self.latest_watermark,
            });
        }
        if let Some(next_record) = self.records.get(&start)
            && next_record.previous_hash != watermark.last_applied_hash
        {
            return Err(ReplicationError::WatermarkDiverged {
                local_index: self.latest_watermark.committed_index,
                remote_index: watermark.committed_index,
            });
        }
        if max_records == 0 {
            return Ok(FetchOutcome::Batch(CommittedBatch::empty()));
        }
        Ok(FetchOutcome::Batch(
            self.fetch_after(watermark, max_records),
        ))
    }

    /// Fetches up to `max_records` records strictly after `watermark`, returning
    /// [`FetchOutcome::SnapshotRequired`] when older records have been compacted away,
    /// the watermark is unfresh, ahead of the log, or disagrees with retained/tip hashes.
    pub fn fetch_outcome_after(&self, watermark: SyncWatermark, max_records: u16) -> FetchOutcome {
        match self.try_fetch_outcome_after(watermark, max_records) {
            Ok(outcome) => outcome,
            Err(_) => FetchOutcome::SnapshotRequired {
                earliest_available_index: self.earliest_available_index(),
                latest_watermark: self.latest_watermark,
            },
        }
    }
}

impl ReplicationTransport for InMemoryCommittedLog {
    type Error = ReplicationError;

    fn fetch_after(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
    ) -> Result<FetchOutcome, Self::Error> {
        self.try_fetch_outcome_after(watermark, max_records)
    }
}

/// Errors returned by replication validation, state transitions, and transports.
#[non_exhaustive]
#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum ReplicationError {
    /// Incoming batch contained no records.
    #[error("replication batch is empty")]
    EmptyBatch,
    /// Local applied index lags committed index, preventing safe progression.
    #[error("local applied_index {applied_index} lags committed_index {committed_index}")]
    StaleLocalWatermark {
        /// Local committed log index.
        committed_index: LogIndex,
        /// Local durably applied log index.
        applied_index: LogIndex,
    },
    /// Incrementing `index` would overflow `LogIndex::MAX` (`u64::MAX`).
    #[error("log index overflow after {index}")]
    LogIndexOverflow {
        /// Index that could not be incremented.
        index: LogIndex,
    },
    /// Record index did not match the expected contiguous position.
    #[error("replication expected index {expected}, got {actual}")]
    IndexGap {
        /// Expected log index.
        expected: LogIndex,
        /// Observed log index.
        actual: LogIndex,
    },
    /// Leader epoch was invalid (for example, zero).
    #[error("invalid leader epoch {epoch}")]
    InvalidLeaderEpoch {
        /// Invalid epoch value.
        epoch: LeaderEpoch,
    },
    /// Durability policy configuration was invalid.
    #[error("invalid durability policy: {reason}")]
    InvalidDurabilityPolicy {
        /// Explanation of why the policy was rejected.
        reason: &'static str,
    },
    /// Cluster membership set was empty or invalid.
    #[error("cluster membership must contain at least one replica")]
    InvalidClusterMembership,
    /// Record or proof referenced a replica ID outside the configured cluster membership.
    #[error("unknown replica {replica_id} at index {index}")]
    UnknownAckReplica {
        /// Log index where the unknown replica was observed.
        index: LogIndex,
        /// Replica ID absent from cluster membership.
        replica_id: ReplicaId,
    },
    /// Record `previous_hash` did not match the preceding record's hash.
    #[error("replication previous hash mismatch at index {index}")]
    PreviousHashMismatch {
        /// Index where the chain link failed.
        index: LogIndex,
    },
    /// Record `record_hash` did not match [`compute_record_hash`].
    #[error("record hash mismatch at index {index}")]
    RecordHashMismatch {
        /// Index of the corrupted or mismatched record.
        index: LogIndex,
        /// Expected canonical BLAKE3 hash.
        expected: LogHash,
        /// Hash carried by the record.
        actual: LogHash,
    },
    /// Incoming leader epoch regressed below the previously accepted epoch.
    #[error("leader epoch regressed from {previous} to {actual}")]
    LeaderEpochRegression {
        /// Previously accepted leader epoch.
        previous: LeaderEpoch,
        /// Regressed leader epoch.
        actual: LeaderEpoch,
    },
    /// Proof's declared count disagreed with its authoritative replica set.
    #[error(
        "invalid commit proof at index {index}: declared {declared_count} acks, actual {actual_count}"
    )]
    InvalidCommitProof {
        /// Index of the record carrying the invalid proof.
        index: LogIndex,
        /// Advisory ack count declared in the proof.
        declared_count: u16,
        /// Authoritative ack count derived from `ack_replicas`.
        actual_count: usize,
    },
    /// Proof was bound to a different `(leader_epoch, index, record_hash)` tuple.
    #[error(
        "commit proof binding mismatch at index {index}: expected ({expected_epoch}, {expected_index}), got ({actual_epoch}, {actual_index})"
    )]
    CommitProofBindingMismatch {
        /// Log index of the record being validated.
        index: LogIndex,
        /// Expected leader epoch.
        expected_epoch: LeaderEpoch,
        /// Proof leader epoch.
        actual_epoch: LeaderEpoch,
        /// Expected log index.
        expected_index: LogIndex,
        /// Proof log index.
        actual_index: LogIndex,
        /// Expected canonical record hash.
        expected_hash: LogHash,
        /// Proof record hash.
        actual_hash: LogHash,
    },
    /// Replica acknowledgement digest or record tuple binding was invalid.
    #[error("invalid replica ack from replica {replica_id} at index {index}: {reason}")]
    InvalidReplicaAck {
        /// Replica that produced the invalid acknowledgement.
        replica_id: ReplicaId,
        /// Log index referenced by the acknowledgement.
        index: LogIndex,
        /// Reason verification failed.
        reason: &'static str,
    },
    /// External [`AckAuthenticator`] rejected a replica acknowledgement.
    #[error("ack authentication failed for replica {replica_id} at index {index}: {reason}")]
    AckAuthenticationFailed {
        /// Replica whose acknowledgement failed authentication.
        replica_id: ReplicaId,
        /// Log index referenced by the acknowledgement.
        index: LogIndex,
        /// Authenticator error message.
        reason: String,
    },
    /// Prepared record did not match the active writer's expected state.
    #[error("prepared record mismatch at index {index} on field {field}")]
    PreparedRecordMismatch {
        /// Log index of the mismatched proposal.
        index: LogIndex,
        /// Field that disagreed with active writer state.
        field: &'static str,
    },
    /// Distinct passive replica acks did not meet the configured durability policy.
    #[error("record {index} has {actual_acks} durable acks, requires {required_acks}")]
    InsufficientDurability {
        /// Index of the record failing durability verification.
        index: LogIndex,
        /// Minimum distinct passive acks required.
        required_acks: u16,
        /// Distinct passive acks actually present (excluding the writer).
        actual_acks: u16,
    },
    /// Fencing epoch was not strictly greater than the watermark's epoch.
    #[error("requested leader epoch {requested_epoch} is not newer than current {current_epoch}")]
    StaleFence {
        /// Epoch already recorded in the watermark.
        current_epoch: LeaderEpoch,
        /// Rejected fencing epoch.
        requested_epoch: LeaderEpoch,
    },
    /// Operation requires the replica to be in [`ReplicaReadiness::ActiveWriter`].
    #[error("replica is not the active writer")]
    NotActiveWriter,
    /// Tracking another in-flight commit would overflow `u32::MAX`.
    #[error("in-flight commit counter overflow")]
    InFlightCommitOverflow,
    /// Replica readiness state forbids applying batches, proposals, or snapshots.
    #[error("replica in readiness state {readiness:?} is not eligible for this operation")]
    ReplicaNotEligible {
        /// Disallowed readiness state.
        readiness: ReplicaReadiness,
    },
    /// Snapshot index was strictly below the replica's already applied index.
    #[error(
        "snapshot index {snapshot_index} regressed below current applied index {current_index}"
    )]
    SnapshotIndexRegression {
        /// Current applied index on the passive replica.
        current_index: LogIndex,
        /// Rejected snapshot applied index.
        snapshot_index: LogIndex,
    },
    /// Requested watermark disagreed with or ran ahead of the committed log.
    #[error("watermark at index {remote_index} diverged from log tip index {local_index}")]
    WatermarkDiverged {
        /// Log tip index.
        local_index: LogIndex,
        /// Requested replica watermark index.
        remote_index: LogIndex,
    },
    /// Replica readiness state forbids entering draining/safe shutdown.
    #[error("replica in readiness state {readiness:?} cannot start draining")]
    CannotDrainReplica {
        /// Disallowed readiness state.
        readiness: ReplicaReadiness,
    },
    /// Replacement replica in a shutdown plan matched the draining replica.
    #[error("invalid replacement replica {replica_id}")]
    InvalidReplacementReplica {
        /// Invalid replacement replica ID.
        replica_id: ReplicaId,
    },
    /// Shutdown plan targeted a different replica than this instance.
    #[error("safe shutdown requested replica {actual}, expected {expected}")]
    WrongShutdownReplica {
        /// This replica's ID.
        expected: ReplicaId,
        /// Replica ID requested by the shutdown plan.
        actual: ReplicaId,
    },
    /// Traffic drain control-plane operation failed.
    #[error("traffic drain failed: {0}")]
    TrafficDrain(String),
    /// Verification confirmed traffic was not redirected away from the draining replica.
    #[error("traffic still targets draining replica {replica_id}")]
    TrafficStillTargetsDrainingReplica {
        /// Replica still receiving client traffic.
        replica_id: ReplicaId,
    },
    /// Clean shutdown attempted before draining finished or watermark became fresh.
    #[error(
        "replica cannot shutdown cleanly with {in_flight_commits} in-flight commits and watermark {watermark:?}"
    )]
    ShutdownNotClean {
        /// Number of remaining in-flight commits.
        in_flight_commits: u32,
        /// Current replica watermark.
        watermark: SyncWatermark,
    },
    /// Log already holds a different record at the same index.
    #[error("committed log conflict at index {index}")]
    ConflictingRecord {
        /// Conflicting log index.
        index: LogIndex,
    },
    /// Domain payload validation rejected the batch.
    #[error("domain validation failed: {0}")]
    DomainValidation(String),
    /// Domain apply failed while persisting the batch or prepared record.
    #[error("domain apply failed: {0}")]
    DomainApply(String),
    /// Domain durability barrier (`sync_durable`) failed.
    #[error("domain durable sync failed: {0}")]
    DomainSync(String),
    /// Domain applied watermark did not match the validated target watermark.
    #[error("applied watermark mismatch: expected {expected:?}, got {actual:?}")]
    AppliedWatermarkMismatch {
        /// Target watermark computed during validation.
        expected: SyncWatermark,
        /// Watermark returned by the domain apply hook.
        actual: SyncWatermark,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct TestDomain {
        watermark: SyncWatermark,
        applied_payloads: Vec<Vec<u8>>,
        sync_count: usize,
        fail_apply: bool,
        fail_sync: bool,
        return_wrong_watermark: Option<SyncWatermark>,
    }

    impl ReplicatedLmdbDomain for TestDomain {
        type Error = String;

        fn validate_record(&self, record: &CommittedRecord) -> Result<(), Self::Error> {
            if record.payload.is_empty() {
                return Err("empty payload".to_string());
            }
            Ok(())
        }

        fn validate_payload_chain(
            &self,
            _current: SyncWatermark,
            records: &[CommittedRecord],
        ) -> Result<(), Self::Error> {
            for record in records {
                self.validate_record(record)?;
            }
            Ok(())
        }

        fn classify_divergence(
            &self,
            local: SyncWatermark,
            remote: SyncWatermark,
            local_suffix: &[CommittedRecord],
            remote_suffix: &[CommittedRecord],
        ) -> Result<MergeDecision, Self::Error> {
            if local == remote {
                return Ok(MergeDecision::AlreadyCurrent);
            }
            if local.committed_index < remote.committed_index
                && local.last_applied_hash
                    == remote_suffix
                        .first()
                        .map(|record| record.previous_hash)
                        .unwrap_or(remote.last_applied_hash)
            {
                return Ok(MergeDecision::FastForward {
                    records_to_apply: remote_suffix.len(),
                });
            }
            if !local_suffix.is_empty()
                && local_suffix.iter().all(|record| {
                    record
                        .proof
                        .effective_ack_count_excluding(record.writer_replica_id)
                        == 0
                })
            {
                return Ok(MergeDecision::QuarantineUncommittedSuffixThenFastForward {
                    quarantine_from_index: local_suffix[0].index,
                    records_to_apply: remote_suffix.len(),
                });
            }
            Ok(MergeDecision::RejectDivergedCommittedLineage {
                local_index: local.committed_index,
                remote_index: remote.committed_index,
            })
        }

        fn apply_committed_batch(
            &mut self,
            records: &[CommittedRecord],
        ) -> Result<SyncWatermark, Self::Error> {
            if self.fail_apply {
                return Err("simulated apply failure".to_string());
            }
            if let Some(wrong) = self.return_wrong_watermark {
                return Ok(wrong);
            }
            for record in records {
                self.applied_payloads.push(record.payload.clone());
                self.watermark = SyncWatermark {
                    leader_epoch: record.leader_epoch,
                    committed_index: record.index,
                    applied_index: record.index,
                    last_applied_hash: record.record_hash,
                };
            }
            Ok(self.watermark)
        }

        fn apply_prepared_record(
            &mut self,
            prepared: &PreparedRecord,
        ) -> Result<SyncWatermark, Self::Error> {
            if self.fail_apply {
                return Err("simulated apply failure".to_string());
            }
            if let Some(wrong) = self.return_wrong_watermark {
                return Ok(wrong);
            }
            self.applied_payloads.push(prepared.payload.clone());
            self.watermark = SyncWatermark {
                leader_epoch: prepared.leader_epoch,
                committed_index: prepared.index,
                applied_index: prepared.index,
                last_applied_hash: prepared.record_hash,
            };
            Ok(self.watermark)
        }

        fn sync_durable(&mut self) -> Result<(), Self::Error> {
            if self.fail_sync {
                return Err("simulated sync failure".to_string());
            }
            self.sync_count += 1;
            Ok(())
        }
    }

    struct TagPrefixAuthenticator {
        prefix: Vec<u8>,
    }

    impl AckAuthenticator for TagPrefixAuthenticator {
        type Error = String;

        fn verify_ack(&self, ack: &ReplicaAck) -> Result<(), Self::Error> {
            match &ack.auth_tag {
                Some(tag) if tag.starts_with(&self.prefix) => Ok(()),
                _ => Err("missing or invalid auth tag prefix".to_string()),
            }
        }
    }

    fn hash(byte: u8) -> LogHash {
        [byte; 32]
    }

    fn record_at_with_acks(
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        previous_hash: LogHash,
        writer_replica_id: ReplicaId,
        payload: Vec<u8>,
        ack_replicas: impl IntoIterator<Item = ReplicaId>,
    ) -> CommittedRecord {
        let record_hash = compute_record_hash(
            leader_epoch,
            index,
            previous_hash,
            writer_replica_id,
            &payload,
        );
        let proof = CommitProof::from_ack_replicas(leader_epoch, index, record_hash, ack_replicas);
        CommittedRecord {
            leader_epoch,
            index,
            previous_hash,
            record_hash,
            writer_replica_id,
            payload,
            proof,
        }
    }

    fn record_at_with_proof(
        leader_epoch: LeaderEpoch,
        index: LogIndex,
        previous_hash: LogHash,
        writer_replica_id: ReplicaId,
        payload: Vec<u8>,
        proof: CommitProof,
    ) -> CommittedRecord {
        let record_hash = compute_record_hash(
            leader_epoch,
            index,
            previous_hash,
            writer_replica_id,
            &payload,
        );
        CommittedRecord {
            leader_epoch,
            index,
            previous_hash,
            record_hash,
            writer_replica_id,
            payload,
            proof,
        }
    }

    fn record(index: LogIndex, previous_hash: LogHash) -> CommittedRecord {
        record_at_with_acks(1, index, previous_hash, 1, vec![index as u8], [2])
    }

    fn record_with_acks(
        index: LogIndex,
        previous_hash: LogHash,
        ack_replicas: impl IntoIterator<Item = ReplicaId>,
    ) -> CommittedRecord {
        record_at_with_acks(1, index, previous_hash, 1, vec![index as u8], ack_replicas)
    }

    fn record_with_local_only(index: LogIndex, previous_hash: LogHash) -> CommittedRecord {
        let record_hash = compute_record_hash(1, index, previous_hash, 1, &[index as u8]);
        CommittedRecord {
            leader_epoch: 1,
            index,
            previous_hash,
            record_hash,
            writer_replica_id: 1,
            payload: vec![index as u8],
            proof: CommitProof::local_only(1, index, record_hash),
        }
    }

    #[test]
    fn validates_contiguous_committed_batch() {
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let expected_last_hash = r2.record_hash;
        let batch = CommittedBatch {
            records: vec![r1, r2],
        };
        let plan = validate_committed_batch(
            SyncWatermark::default(),
            &batch,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("valid batch");
        assert_eq!(plan.first_index, 1);
        assert_eq!(plan.last_index, 2);
        assert_eq!(plan.target_watermark.last_applied_hash, expected_last_hash);
    }

    #[test]
    fn rejects_gap_before_apply() {
        let batch = CommittedBatch {
            records: vec![record(2, [0; 32])],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::LocalOnly,
            ),
            Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 2
            })
        );
    }

    #[test]
    fn rejects_leader_epoch_zero_in_validate_and_log() {
        let zero_epoch = record_at_with_acks(0, 1, [0; 32], 1, vec![1], [2]);
        let batch = CommittedBatch {
            records: vec![zero_epoch.clone()],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::LocalOnly,
            ),
            Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 })
        );
        let mut log = InMemoryCommittedLog::default();
        assert_eq!(
            log.append(zero_epoch),
            Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 })
        );
    }

    #[test]
    fn rejects_previous_hash_mismatch() {
        let batch = CommittedBatch {
            records: vec![record(1, hash(9))],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::LocalOnly,
            ),
            Err(ReplicationError::PreviousHashMismatch { index: 1 })
        );
    }

    #[test]
    fn rejects_epoch_regression_on_first_record_against_current_watermark() {
        let current = SyncWatermark {
            leader_epoch: 5,
            committed_index: 1,
            applied_index: 1,
            last_applied_hash: hash(1),
        };
        let regressed = record_at_with_acks(4, 2, hash(1), 1, vec![2], [2]);
        let batch = CommittedBatch {
            records: vec![regressed],
        };
        assert_eq!(
            validate_committed_batch(current, &batch, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::LeaderEpochRegression {
                previous: 5,
                actual: 4,
            })
        );
    }

    #[test]
    fn rejects_epoch_regression_within_batch() {
        let r1 = record_at_with_acks(3, 1, [0; 32], 1, vec![1], [2]);
        let r2 = record_at_with_acks(2, 2, r1.record_hash, 1, vec![2], [2]);
        let batch = CommittedBatch {
            records: vec![r1, r2],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::LocalOnly,
            ),
            Err(ReplicationError::LeaderEpochRegression {
                previous: 3,
                actual: 2,
            })
        );
    }

    #[test]
    fn handles_log_index_max_and_rejects_overflow_in_validate_committed_batch() {
        let before_max = SyncWatermark {
            leader_epoch: 1,
            committed_index: LogIndex::MAX - 1,
            applied_index: LogIndex::MAX - 1,
            last_applied_hash: hash(7),
        };
        let at_max_record = record_at_with_acks(1, LogIndex::MAX, hash(7), 1, vec![1], [2]);
        let ok_batch = CommittedBatch {
            records: vec![at_max_record.clone()],
        };
        let validated = validate_committed_batch(
            before_max,
            &ok_batch,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("record at LogIndex::MAX succeeds");
        assert_eq!(validated.last_index, LogIndex::MAX);

        let overflow_batch = CommittedBatch {
            records: vec![at_max_record.clone(), at_max_record],
        };
        assert_eq!(
            validate_committed_batch(before_max, &overflow_batch, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::LogIndexOverflow {
                index: LogIndex::MAX,
            })
        );

        let at_max_wm = validated.target_watermark;
        assert_eq!(
            validate_committed_batch(at_max_wm, &ok_batch, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::LogIndexOverflow {
                index: LogIndex::MAX,
            })
        );
    }

    #[test]
    fn rejects_log_index_overflow_in_active_prepare_and_finalize() {
        let at_max = SyncWatermark {
            leader_epoch: 1,
            committed_index: LogIndex::MAX,
            applied_index: LogIndex::MAX,
            last_applied_hash: hash(5),
        };
        let mut active = ActiveReplicatorState::fenced(1, 2, at_max, DurabilityPolicy::LocalOnly)
            .expect("fence");
        let record_hash = compute_record_hash(2, LogIndex::MAX, hash(5), 1, &[1]);
        let prepared = PreparedRecord {
            leader_epoch: 2,
            index: LogIndex::MAX,
            previous_hash: hash(5),
            record_hash,
            writer_replica_id: 1,
            payload: vec![1],
        };
        assert_eq!(
            active.prepare_payload(vec![1]),
            Err(ReplicationError::LogIndexOverflow {
                index: LogIndex::MAX,
            })
        );
        assert_eq!(
            active.finalize_prepared(
                prepared,
                CommitProof::local_only(2, LogIndex::MAX, record_hash)
            ),
            Err(ReplicationError::LogIndexOverflow {
                index: LogIndex::MAX,
            })
        );
    }

    #[test]
    fn commit_proof_supports_full_u16_replica_ids() {
        let proof = CommitProof::from_ack_replicas(1, 1, hash(1), [2, 64, 1024, u16::MAX]);
        assert_eq!(proof.effective_ack_count(), 4);
        assert_eq!(proof.durable_ack_count, 4);
        assert_eq!(proof.effective_ack_count_excluding(1), 4);
        assert_eq!(proof.effective_ack_count_excluding(u16::MAX), 3);
    }

    #[test]
    fn rejects_self_ack_and_tampered_commit_proof_count() {
        let self_acked = record_with_acks(1, [0; 32], [1]);
        let batch = CommittedBatch {
            records: vec![self_acked.clone()],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            ),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0,
            })
        );

        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let prepared = active.prepare_payload(vec![1]).expect("prepare");
        assert_eq!(
            active.finalize_prepared(prepared.clone(), self_acked.proof.clone()),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0,
            })
        );

        let mut tampered_count = CommitProof::from_ack_replicas(1, 1, self_acked.record_hash, [2]);
        tampered_count.durable_ack_count = 5;
        let tampered_batch = CommittedBatch {
            records: vec![record_at_with_proof(
                1,
                1,
                [0; 32],
                1,
                vec![1],
                tampered_count.clone(),
            )],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &tampered_batch,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            ),
            Err(ReplicationError::InvalidCommitProof {
                index: 1,
                declared_count: 5,
                actual_count: 1,
            })
        );
        assert_eq!(
            active.finalize_prepared(prepared, tampered_count),
            Err(ReplicationError::InvalidCommitProof {
                index: 1,
                declared_count: 5,
                actual_count: 1,
            })
        );
    }

    #[test]
    fn rejects_cross_record_proof_replay_zero_min_acks_and_unknown_replica() {
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let replayed_proof = r1.proof.clone();
        let replayed_r2 = CommittedRecord {
            proof: replayed_proof.clone(),
            ..r2.clone()
        };
        let mut log = InMemoryCommittedLog::default();
        assert_eq!(
            log.append(replayed_r2.clone()),
            Err(ReplicationError::CommitProofBindingMismatch {
                index: 2,
                expected_epoch: 1,
                actual_epoch: 1,
                expected_index: 2,
                actual_index: 1,
                expected_hash: r2.record_hash,
                actual_hash: r1.record_hash,
            })
        );

        let wm1 = SyncWatermark {
            leader_epoch: 1,
            committed_index: 1,
            applied_index: 1,
            last_applied_hash: r1.record_hash,
        };
        assert_eq!(
            validate_committed_batch(
                wm1,
                &CommittedBatch {
                    records: vec![replayed_r2],
                },
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            ),
            Err(ReplicationError::CommitProofBindingMismatch {
                index: 2,
                expected_epoch: 1,
                actual_epoch: 1,
                expected_index: 2,
                actual_index: 1,
                expected_hash: r2.record_hash,
                actual_hash: r1.record_hash,
            })
        );

        // RequirePassiveAcks { min_acks: 0 } is rejected everywhere.
        let invalid_policy = DurabilityPolicy::RequirePassiveAcks { min_acks: 0 };
        assert!(!invalid_policy.is_satisfied_by(0));
        assert!(matches!(
            ActiveReplicatorState::fenced(1, 1, SyncWatermark::default(), invalid_policy),
            Err(ReplicationError::InvalidDurabilityPolicy { .. })
        ));
        assert!(matches!(
            validate_committed_batch(
                SyncWatermark::default(),
                &CommittedBatch {
                    records: vec![r1.clone()],
                },
                invalid_policy,
            ),
            Err(ReplicationError::InvalidDurabilityPolicy { .. })
        ));

        // Unknown / phantom replica ID rejected under ClusterMembership.
        let membership = ClusterMembership::new([1, 2, 3]).expect("membership");
        assert!(matches!(
            ClusterMembership::new([]),
            Err(ReplicationError::InvalidClusterMembership)
        ));
        let phantom_r1 = record_with_acks(1, [0; 32], [9999]);
        assert_eq!(
            validate_committed_batch_with_membership(
                SyncWatermark::default(),
                &CommittedBatch {
                    records: vec![phantom_r1.clone()],
                },
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
                &membership,
            ),
            Err(ReplicationError::UnknownAckReplica {
                index: 1,
                replica_id: 9999,
            })
        );
        let mut active = ActiveReplicatorState::fenced_with_membership(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            membership.clone(),
        )
        .expect("fenced with membership");
        assert_eq!(active.membership(), Some(&membership));
        let prepared = active.prepare_payload(vec![1]).expect("prepare");
        assert_eq!(
            active.finalize_prepared(prepared, phantom_r1.proof),
            Err(ReplicationError::UnknownAckReplica {
                index: 1,
                replica_id: 9999,
            })
        );
    }

    #[test]
    fn two_phase_prepare_passive_apply_ack_and_finalize_end_to_end() {
        let membership = ClusterMembership::new([1, 2, 3]).expect("membership");
        let mut active = ActiveReplicatorState::fenced_with_membership(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            membership,
        )
        .expect("fence active");
        let mut passive_domain = TestDomain::default();
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());

        let prepared = active
            .prepare_payload(b"tx-payload-1".to_vec())
            .expect("prepare");
        // prepare_payload must not mutate active watermark.
        assert_eq!(active.watermark().committed_index, 0);

        let ack = passive
            .apply_prepared(&mut passive_domain, &prepared)
            .expect("passive apply prepared");
        assert_eq!(passive_domain.sync_count, 1);
        assert_eq!(passive.watermark().applied_index, 1);
        assert_eq!(passive.readiness(), ReplicaReadiness::NotReady);
        assert!(ack.verify_digest());

        let authenticator = TagPrefixAuthenticator {
            prefix: b"sig-".to_vec(),
        };
        let signed_ack = ack.clone().with_auth_tag(b"sig-ok".to_vec());
        let proof = CommitProof::from_verified_acks(&prepared, &[signed_ack], &authenticator)
            .expect("verified proof");
        let committed = active
            .finalize_prepared(prepared.clone(), proof)
            .expect("finalize");
        assert_eq!(committed.index, 1);
        assert_eq!(committed.record_hash, prepared.record_hash);
        assert_eq!(active.watermark().committed_index, 1);
        assert_eq!(active.watermark().last_applied_hash, prepared.record_hash);

        // Tampered auth tag rejected.
        let bad_ack = ack.with_auth_tag(b"bad-tag".to_vec());
        assert!(matches!(
            CommitProof::from_verified_acks(&prepared, &[bad_ack], &authenticator),
            Err(ReplicationError::AckAuthenticationFailed {
                replica_id: 2,
                index: 1,
                ..
            })
        ));
    }

    #[test]
    fn rollback_after_prepare_payload_preserves_active_watermark_and_reuses_index() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            2,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let first_attempt = active
            .prepare_payload(b"rolled-back".to_vec())
            .expect("prep 1");
        assert_eq!(first_attempt.index, 1);
        assert_eq!(first_attempt.previous_hash, [0; 32]);
        // Simulate LMDB RwTxn abort: drop first_attempt without finalizing.
        drop(first_attempt);
        assert_eq!(active.watermark().committed_index, 0);
        assert_eq!(active.watermark().last_applied_hash, [0; 32]);

        let retry = active
            .prepare_payload(b"committed".to_vec())
            .expect("prep 2");
        assert_eq!(retry.index, 1);
        assert_eq!(retry.previous_hash, [0; 32]);
        let ack = ReplicaAck::for_prepared(2, &retry);
        let proof = CommitProof::from_acks(&retry, &[ack]).expect("proof");
        active.finalize_prepared(retry, proof).expect("finalize");
        assert_eq!(active.watermark().committed_index, 1);
    }

    #[test]
    fn rejects_record_hash_mismatch_in_validate_and_active_commit() {
        let mut corrupted = record(1, [0; 32]);
        let expected = corrupted.record_hash;
        corrupted.record_hash = hash(0xAA);
        let batch = CommittedBatch {
            records: vec![corrupted],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            ),
            Err(ReplicationError::RecordHashMismatch {
                index: 1,
                expected,
                actual: hash(0xAA),
            })
        );

        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let mut bad_prepared = active.prepare_payload(vec![1]).expect("prepare");
        bad_prepared.record_hash = hash(0xBB);
        assert_eq!(
            active.finalize_prepared(
                bad_prepared,
                CommitProof::from_ack_replicas(1, 1, expected, [2]),
            ),
            Err(ReplicationError::RecordHashMismatch {
                index: 1,
                expected,
                actual: hash(0xBB),
            })
        );
    }

    #[test]
    fn rejects_insufficient_durability() {
        let first = record_with_local_only(1, [0; 32]);
        let batch = CommittedBatch {
            records: vec![first],
        };
        assert_eq!(
            validate_committed_batch(
                SyncWatermark::default(),
                &batch,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            ),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0
            })
        );
    }

    #[test]
    fn active_writer_requires_new_fence_epoch_and_fresh_watermark() {
        let watermark = SyncWatermark {
            leader_epoch: 7,
            ..SyncWatermark::default()
        };
        assert_eq!(
            ActiveReplicatorState::fenced(1, 7, watermark, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::StaleFence {
                current_epoch: 7,
                requested_epoch: 7
            })
        );

        let stale_wm = SyncWatermark {
            leader_epoch: 1,
            committed_index: 5,
            applied_index: 3,
            last_applied_hash: hash(3),
        };
        assert_eq!(
            ActiveReplicatorState::fenced(1, 2, stale_wm, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::StaleLocalWatermark {
                committed_index: 5,
                applied_index: 3,
            })
        );
    }

    #[test]
    fn active_writer_commit_rejects_stale_local_watermark() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::LocalOnly,
        )
        .expect("fence");
        let prepared = active.prepare_payload(vec![1]).expect("prepare");
        let proof = CommitProof::local_only(1, prepared.index, prepared.record_hash);
        active.watermark.committed_index = 2;
        active.watermark.applied_index = 1;
        assert_eq!(
            active.prepare_payload(vec![1]),
            Err(ReplicationError::StaleLocalWatermark {
                committed_index: 2,
                applied_index: 1,
            })
        );
        assert_eq!(
            active.finalize_prepared(prepared, proof),
            Err(ReplicationError::StaleLocalWatermark {
                committed_index: 2,
                applied_index: 1,
            })
        );
    }

    #[test]
    fn active_writer_refuses_to_ack_without_required_passive_acks() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let prepared = active.prepare_payload(vec![1]).expect("prepare");
        let expected_hash = prepared.record_hash;
        assert_eq!(
            active.finalize_prepared(prepared, CommitProof::local_only(1, 1, expected_hash)),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0
            })
        );
    }

    #[test]
    fn in_flight_commit_guard_decrements_on_panic_unwind() {
        let active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::LocalOnly,
        )
        .expect("fence");
        assert_eq!(active.in_flight_commits(), 0);
        let active_ref = &active;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = active_ref.begin_commit().expect("begin commit");
            assert_eq!(active_ref.in_flight_commits(), 1);
            panic!("simulated commit failure");
        }));
        assert!(result.is_err());
        assert_eq!(active.in_flight_commits(), 0);
    }

    #[test]
    fn two_backend_active_fails_closed_when_passive_down_before_ack() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence active");
        let prepared = active.prepare_payload(vec![1]).expect("prepare");
        assert_eq!(
            active.finalize_prepared(
                prepared.clone(),
                CommitProof::local_only(1, 1, prepared.record_hash),
            ),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0
            })
        );
        assert_eq!(active.watermark().committed_index, 0);
    }

    #[test]
    fn draining_active_writer_refuses_new_commits_and_allows_in_flight_finalize() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let guard = active.begin_commit().expect("begin commit");
        let prepared = active
            .prepare_payload(vec![42])
            .expect("prepare before drain");
        assert_eq!(active.in_flight_commits(), 1);

        active.start_draining().expect("draining");
        assert_eq!(
            active.prepare_payload(vec![99]),
            Err(ReplicationError::NotActiveWriter)
        );
        assert!(!active.can_shutdown_cleanly());

        // Pre-admitted in-flight commit can finalize while Draining with active guard.
        let ack = ReplicaAck::for_prepared(2, &prepared);
        let proof = CommitProof::from_acks(&prepared, &[ack]).expect("proof");
        active
            .finalize_prepared(prepared.clone(), proof)
            .expect("finalize in-flight");
        assert_eq!(active.watermark().committed_index, 1);

        drop(guard);
        assert!(active.can_shutdown_cleanly());
        assert_eq!(
            active.complete_clean_shutdown().expect("clean shutdown"),
            SyncWatermark {
                leader_epoch: 1,
                committed_index: 1,
                applied_index: 1,
                last_applied_hash: prepared.record_hash,
            }
        );
        assert_eq!(active.readiness(), ReplicaReadiness::CleanShutdown);
    }

    #[test]
    fn safe_shutdown_routes_traffic_to_replacement_before_draining() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let mut traffic = InMemoryTrafficDrain::new(1);
        active
            .start_safe_shutdown(
                &mut traffic,
                SafeShutdownPlan::new(1, 2).expect("shutdown plan"),
            )
            .expect("start safe shutdown");
        assert_eq!(traffic.serving_replica_id(), 2);
        assert_eq!(
            traffic.verify_routed_away(1).expect("verify route"),
            Some(2)
        );
        assert_eq!(active.readiness(), ReplicaReadiness::Draining);
        assert!(active.can_shutdown_cleanly());

        // Calling block_new_requests again must not clobber RoutedAway.
        traffic.block_new_requests(1).expect("block idempotent");
        assert_eq!(
            traffic.verify_routed_away(1).expect("still routed away"),
            Some(2)
        );
    }

    #[test]
    fn safe_shutdown_rejects_ineligible_readiness_and_self_replacement() {
        assert_eq!(
            SafeShutdownPlan::new(1, 1),
            Err(ReplicationError::InvalidReplacementReplica { replica_id: 1 })
        );
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::LocalOnly,
        )
        .expect("fence");
        active.readiness = ReplicaReadiness::CleanShutdown;
        let mut traffic = InMemoryTrafficDrain::new(1);
        assert_eq!(
            active.start_safe_shutdown(
                &mut traffic,
                SafeShutdownPlan::new(1, 2).expect("shutdown plan"),
            ),
            Err(ReplicationError::CannotDrainReplica {
                readiness: ReplicaReadiness::CleanShutdown,
            })
        );
    }

    #[derive(Default)]
    struct BrokenTrafficDrain;

    impl TrafficDrain for BrokenTrafficDrain {
        type Error = ReplicationError;

        fn block_new_requests(&mut self, _replica_id: ReplicaId) -> Result<(), Self::Error> {
            Ok(())
        }

        fn route_to_replacement(
            &mut self,
            _draining_replica_id: ReplicaId,
            _replacement_replica_id: ReplicaId,
        ) -> Result<(), Self::Error> {
            Ok(())
        }

        fn verify_routed_away(
            &self,
            _draining_replica_id: ReplicaId,
        ) -> Result<Option<ReplicaId>, Self::Error> {
            Ok(None)
        }
    }

    #[test]
    fn safe_shutdown_refuses_stop_and_draining_bypass_when_gateway_still_targets_draining_backend()
    {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let mut broken = BrokenTrafficDrain;

        assert_eq!(
            active.start_safe_shutdown(
                &mut broken,
                SafeShutdownPlan::new(1, 2).expect("shutdown plan"),
            ),
            Err(ReplicationError::TrafficStillTargetsDrainingReplica { replica_id: 1 })
        );
        assert_eq!(active.readiness(), ReplicaReadiness::TrafficDraining);
        assert!(!active.can_shutdown_cleanly());

        // Bypassing TrafficDraining directly via start_draining() is forbidden.
        assert_eq!(
            active.start_draining(),
            Err(ReplicationError::CannotDrainReplica {
                readiness: ReplicaReadiness::TrafficDraining,
            })
        );
        assert_eq!(active.readiness(), ReplicaReadiness::TrafficDraining);

        // Retrying start_safe_shutdown with a healthy gateway advances to Draining.
        let mut healthy = InMemoryTrafficDrain::new(1);
        active
            .start_safe_shutdown(
                &mut healthy,
                SafeShutdownPlan::new(1, 2).expect("shutdown plan"),
            )
            .expect("retry succeeds");
        assert_eq!(active.readiness(), ReplicaReadiness::Draining);
    }

    #[test]
    fn passive_applies_batch_syncs_and_updates_readiness() {
        let batch = CommittedBatch {
            records: vec![record(1, [0; 32])],
        };
        let mut domain = TestDomain::default();
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
        passive
            .apply_batch(
                &mut domain,
                &batch,
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("apply");
        assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
        assert_eq!(passive.watermark().committed_index, 1);
        assert_eq!(domain.applied_payloads, vec![vec![1]]);
        assert_eq!(domain.sync_count, 1);
    }

    #[test]
    fn passive_rejects_ineligible_states_and_downgrades_on_apply_or_sync_errors() {
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let batch1 = CommittedBatch { records: vec![r1] };
        let batch2 = CommittedBatch { records: vec![r2] };

        for readiness in [
            ReplicaReadiness::ActiveWriter,
            ReplicaReadiness::Draining,
            ReplicaReadiness::TrafficDraining,
            ReplicaReadiness::Diverged,
            ReplicaReadiness::OperatorRecoveryRequired,
            ReplicaReadiness::CleanShutdown,
        ] {
            let mut domain = TestDomain::default();
            let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
            passive.readiness = readiness;
            assert_eq!(
                passive.apply_batch(&mut domain, &batch1, DurabilityPolicy::LocalOnly),
                Err(ReplicationError::ReplicaNotEligible { readiness })
            );
        }

        // FreshReadReplica downgrades to Stale on domain apply error.
        let mut domain = TestDomain::default();
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
        passive
            .apply_batch(&mut domain, &batch1, DurabilityPolicy::LocalOnly)
            .expect("first batch");
        assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
        domain.fail_apply = true;
        assert!(matches!(
            passive.apply_batch(&mut domain, &batch2, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::DomainApply(_))
        ));
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);

        // FreshReadReplica downgrades to Stale on sync_durable error without advancing watermark.
        domain.fail_apply = false;
        domain.fail_sync = true;
        let r3 = record(3, batch2.records[0].record_hash);
        let mut sync_passive = PassiveReplicaState::new(2, SyncWatermark::default());
        let mut sync_domain = TestDomain::default();
        sync_passive
            .apply_batch(&mut sync_domain, &batch1, DurabilityPolicy::LocalOnly)
            .expect("batch1");
        sync_domain.fail_sync = true;
        assert!(matches!(
            sync_passive.apply_batch(&mut sync_domain, &batch2, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::DomainSync(_))
        ));
        assert_eq!(sync_passive.readiness(), ReplicaReadiness::Stale);
        assert_eq!(sync_passive.watermark().committed_index, 1);
        let _ = r3;

        // Applied watermark mismatch moves replica to OperatorRecoveryRequired.
        domain.fail_sync = false;
        let wrong = SyncWatermark {
            leader_epoch: 1,
            committed_index: 99,
            applied_index: 99,
            last_applied_hash: hash(99),
        };
        domain.return_wrong_watermark = Some(wrong);
        assert!(matches!(
            passive.apply_batch(&mut domain, &batch2, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::AppliedWatermarkMismatch { actual, .. }) if actual == wrong
        ));
        assert_eq!(
            passive.readiness(),
            ReplicaReadiness::OperatorRecoveryRequired
        );
    }

    #[test]
    fn passive_install_snapshot_and_catch_up_via_apply_batch() {
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let r3 = record(3, r2.record_hash);
        let wm2 = SyncWatermark {
            leader_epoch: 1,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: r2.record_hash,
        };
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
        passive.install_snapshot(wm2).expect("install snapshot");
        assert_eq!(passive.watermark(), wm2);
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);

        // Reject unfresh snapshot.
        assert!(matches!(
            passive.install_snapshot(SyncWatermark {
                leader_epoch: 2,
                committed_index: 5,
                applied_index: 3,
                last_applied_hash: hash(3),
            }),
            Err(ReplicationError::StaleLocalWatermark { .. })
        ));
        // Reject epoch regression.
        assert_eq!(
            passive.install_snapshot(SyncWatermark {
                leader_epoch: 0,
                committed_index: 0,
                applied_index: 0,
                last_applied_hash: [0; 32],
            }),
            Err(ReplicationError::LeaderEpochRegression {
                previous: 1,
                actual: 0,
            })
        );
        // Reject index regression.
        assert_eq!(
            passive.install_snapshot(SyncWatermark {
                leader_epoch: 2,
                committed_index: 1,
                applied_index: 1,
                last_applied_hash: r1.record_hash,
            }),
            Err(ReplicationError::SnapshotIndexRegression {
                current_index: 2,
                snapshot_index: 1,
            })
        );

        // Catch up cleanly via apply_batch right after snapshot install.
        let mut domain = TestDomain {
            watermark: wm2,
            ..TestDomain::default()
        };
        passive
            .apply_batch(
                &mut domain,
                &CommittedBatch {
                    records: vec![r3.clone()],
                },
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("catch up after snapshot");
        assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
        assert_eq!(passive.watermark().committed_index, 3);
        assert_eq!(passive.watermark().last_applied_hash, r3.record_hash);
    }

    #[test]
    fn in_memory_log_enforces_genesis_proof_merge_trim_clamp_and_fetch_checks() {
        let mut log = InMemoryCommittedLog::default();
        // Empty uncompacted log rejects non-1 genesis and non-zero previous_hash.
        assert_eq!(
            log.append(record(2, [0; 32])),
            Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 2,
            })
        );
        assert_eq!(
            log.append(record(1, hash(7))),
            Err(ReplicationError::PreviousHashMismatch { index: 1 })
        );

        let r1 = record_with_acks(1, [0; 32], [2]);
        let r2 = record(2, r1.record_hash);
        let r3 = record(3, r2.record_hash);
        let r1_hash = r1.record_hash;
        log.append(r1).expect("append 1");

        // Idempotent re-append with superset acks merges monotonically.
        let r1_superset = record_with_acks(1, [0; 32], [2, 3]);
        log.append(r1_superset).expect("superset merge");
        let fetched_r1 = log.fetch_after(SyncWatermark::default(), 1);
        assert_eq!(
            fetched_r1.records[0].proof.ack_replicas,
            BTreeSet::from([2, 3])
        );
        assert_eq!(fetched_r1.records[0].proof.durable_ack_count, 2);

        // Differing payload at same index still rejected with ConflictingRecord.
        let conflicting = record_at_with_acks(1, 1, [0; 32], 1, vec![99], [2, 3]);
        assert_eq!(
            log.append(conflicting),
            Err(ReplicationError::ConflictingRecord { index: 1 })
        );

        log.append(r2).expect("append 2");
        log.append(r3).expect("append 3");

        // Tip hash mismatch rejected by try_fetch_outcome_after and signaled by fetch_outcome_after.
        let bad_tip = SyncWatermark {
            leader_epoch: 1,
            committed_index: 3,
            applied_index: 3,
            last_applied_hash: hash(0xEE),
        };
        assert!(matches!(
            log.try_fetch_outcome_after(bad_tip, 16),
            Err(ReplicationError::WatermarkDiverged {
                local_index: 3,
                remote_index: 3,
            })
        ));
        assert!(matches!(
            log.fetch_outcome_after(bad_tip, 16),
            FetchOutcome::SnapshotRequired { .. }
        ));

        // Watermark ahead of tip rejected.
        let ahead = SyncWatermark {
            leader_epoch: 1,
            committed_index: 9,
            applied_index: 9,
            last_applied_hash: hash(9),
        };
        assert!(matches!(
            log.try_fetch_outcome_after(ahead, 16),
            Err(ReplicationError::WatermarkDiverged {
                local_index: 3,
                remote_index: 9,
            })
        ));

        // Unfresh watermark rejected.
        let unfresh = SyncWatermark {
            leader_epoch: 1,
            committed_index: 2,
            applied_index: 1,
            last_applied_hash: r1_hash,
        };
        assert!(matches!(
            log.try_fetch_outcome_after(unfresh, 16),
            Err(ReplicationError::StaleLocalWatermark {
                committed_index: 2,
                applied_index: 1,
            })
        ));

        // trim_before clamps to latest_watermark.committed_index + 1 (4).
        log.trim_before(10);
        assert_eq!(log.min_retained_index(), 4);
        assert_eq!(
            log.fetch_outcome_after(SyncWatermark::default(), 0),
            FetchOutcome::SnapshotRequired {
                earliest_available_index: 4,
                latest_watermark: log.latest_watermark(),
            }
        );
    }

    #[test]
    fn in_memory_log_fetches_after_watermark_and_handles_max_index() {
        let mut log = InMemoryCommittedLog::default();
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let r1_hash = r1.record_hash;
        log.append(r1).expect("append 1");
        log.append(r2).expect("append 2");
        let batch = log.fetch_after(
            SyncWatermark {
                leader_epoch: 1,
                committed_index: 1,
                applied_index: 1,
                last_applied_hash: r1_hash,
            },
            16,
        );
        assert_eq!(batch.records.len(), 1);
        assert_eq!(batch.records[0].index, 2);

        let at_max = SyncWatermark {
            leader_epoch: 1,
            committed_index: LogIndex::MAX,
            applied_index: LogIndex::MAX,
            last_applied_hash: hash(7),
        };
        assert_eq!(log.fetch_after(at_max, 16), CommittedBatch::empty());
        assert_eq!(
            <InMemoryCommittedLog as ReplicationTransport>::fetch_after(&log, at_max, 16),
            Err(ReplicationError::WatermarkDiverged {
                local_index: 2,
                remote_index: LogIndex::MAX,
            })
        );
    }

    #[test]
    fn in_memory_log_rejects_conflicting_or_invalid_records() {
        let mut log = InMemoryCommittedLog::default();
        assert_eq!(
            log.append(record(0, [0; 32])),
            Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 0,
            })
        );

        let r1 = record(1, [0; 32]);
        let r1_hash = r1.record_hash;
        log.append(r1).expect("append 1");

        let mut bad_hash = record(2, r1_hash);
        let expected_hash = bad_hash.record_hash;
        bad_hash.record_hash = hash(42);
        assert_eq!(
            log.append(bad_hash),
            Err(ReplicationError::RecordHashMismatch {
                index: 2,
                expected: expected_hash,
                actual: hash(42),
            })
        );

        assert_eq!(
            log.append(record(3, r1_hash)),
            Err(ReplicationError::IndexGap {
                expected: 2,
                actual: 3,
            })
        );
        assert_eq!(
            log.append(record(2, hash(88))),
            Err(ReplicationError::PreviousHashMismatch { index: 2 })
        );
    }

    #[test]
    fn in_memory_log_trim_before_signals_snapshot_required() {
        let mut log = InMemoryCommittedLog::default();
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let r3 = record(3, r2.record_hash);
        let wm2 = SyncWatermark {
            leader_epoch: 1,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: r2.record_hash,
        };
        let wm3 = SyncWatermark {
            leader_epoch: 1,
            committed_index: 3,
            applied_index: 3,
            last_applied_hash: r3.record_hash,
        };
        log.append(r1).expect("append 1");
        log.append(r2).expect("append 2");
        log.append(r3.clone()).expect("append 3");

        log.trim_before(3);
        assert_eq!(
            <InMemoryCommittedLog as ReplicationTransport>::fetch_after(
                &log,
                SyncWatermark::default(),
                16,
            ),
            Ok(FetchOutcome::SnapshotRequired {
                earliest_available_index: 3,
                latest_watermark: wm3,
            })
        );
        assert_eq!(
            log.fetch_outcome_after(wm2, 16),
            FetchOutcome::Batch(CommittedBatch { records: vec![r3] })
        );

        log.trim_before(5);
        assert_eq!(
            log.fetch_outcome_after(wm2, 16),
            FetchOutcome::SnapshotRequired {
                earliest_available_index: 4,
                latest_watermark: wm3,
            }
        );
        assert_eq!(
            log.fetch_outcome_after(wm3, 16),
            FetchOutcome::Batch(CommittedBatch::empty())
        );
    }

    #[test]
    fn dropped_sync_round_then_restart_fast_forwards_passive_from_lmdb_watermark() {
        let mut log = InMemoryCommittedLog::default();
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let r3 = record(3, r2.record_hash);
        log.append(r1).expect("append 1");
        log.append(r2).expect("append 2");
        log.append(r3).expect("append 3");

        let mut first_process_domain = TestDomain::default();
        let mut first_process_passive = PassiveReplicaState::new(2, SyncWatermark::default());
        first_process_passive
            .apply_batch(
                &mut first_process_domain,
                &log.fetch_after(first_process_passive.watermark(), 1),
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("apply first record");

        let persisted_watermark = first_process_passive.watermark();
        let mut restarted_domain = TestDomain {
            watermark: persisted_watermark,
            applied_payloads: vec![vec![1]],
            ..TestDomain::default()
        };
        let mut restarted_passive = PassiveReplicaState::new(2, persisted_watermark);
        restarted_passive
            .apply_batch(
                &mut restarted_domain,
                &log.fetch_after(restarted_passive.watermark(), 16),
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("restart fast-forward");

        assert_eq!(restarted_passive.watermark().committed_index, 3);
        assert_eq!(
            restarted_domain.applied_payloads,
            vec![vec![1], vec![2], vec![3]]
        );
    }

    #[test]
    fn deterministic_schedule_drops_reorders_and_recovers_without_lineage_divergence() {
        let mut log = InMemoryCommittedLog::default();
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let r3 = record(3, r2.record_hash);
        let r3_hash = r3.record_hash;
        log.append(r1).expect("append 1");
        log.append(r2.clone()).expect("append 2");
        log.append(r3).expect("append 3");
        let mut domain = TestDomain::default();
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());

        let dropped = log.fetch_after(passive.watermark(), 1);
        assert_eq!(dropped.records[0].index, 1);

        let reordered = CommittedBatch { records: vec![r2] };
        assert_eq!(
            passive.apply_batch(&mut domain, &reordered, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 2
            })
        );
        assert_eq!(passive.watermark().committed_index, 0);

        passive
            .apply_batch(
                &mut domain,
                &log.fetch_after(passive.watermark(), 16),
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("ordered recovery");
        assert_eq!(passive.watermark().committed_index, 3);
        assert_eq!(passive.watermark().last_applied_hash, r3_hash);
    }

    #[test]
    fn classifies_returning_old_leader_suffix_for_quarantine() {
        let domain = TestDomain::default();
        let r3 = record_with_acks(3, hash(2), [1]);
        let local = SyncWatermark {
            leader_epoch: 1,
            committed_index: 3,
            applied_index: 3,
            last_applied_hash: r3.record_hash,
        };
        let remote = SyncWatermark {
            leader_epoch: 2,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: hash(2),
        };
        let local_suffix = [r3];
        let decision = domain
            .classify_divergence(local, remote, &local_suffix, &[])
            .expect("classify");
        assert_eq!(
            decision,
            MergeDecision::QuarantineUncommittedSuffixThenFastForward {
                quarantine_from_index: 3,
                records_to_apply: 0
            }
        );
    }

    #[test]
    fn classifies_clean_fast_forward_from_remote_suffix() {
        let domain = TestDomain::default();
        let local = SyncWatermark {
            leader_epoch: 1,
            committed_index: 1,
            applied_index: 1,
            last_applied_hash: hash(1),
        };
        let r2 = record(2, hash(1));
        let r3 = record(3, r2.record_hash);
        let remote = SyncWatermark {
            leader_epoch: 2,
            committed_index: 3,
            applied_index: 3,
            last_applied_hash: r3.record_hash,
        };
        let remote_suffix = [r2, r3];

        assert_eq!(
            domain
                .classify_divergence(local, remote, &[], &remote_suffix)
                .expect("classify"),
            MergeDecision::FastForward {
                records_to_apply: 2
            }
        );
    }

    #[test]
    fn classifies_same_index_different_hash_as_diverged_committed_lineage() {
        let domain = TestDomain::default();
        let local = SyncWatermark {
            leader_epoch: 2,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: hash(2),
        };
        let remote = SyncWatermark {
            leader_epoch: 2,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: hash(9),
        };

        assert_eq!(
            domain
                .classify_divergence(local, remote, &[], &[])
                .expect("classify"),
            MergeDecision::RejectDivergedCommittedLineage {
                local_index: 2,
                remote_index: 2
            }
        );
    }

    #[test]
    fn classifies_conflicting_unacked_suffix_as_quarantine_then_fast_forward() {
        let domain = TestDomain::default();
        let local_r2 = record_with_local_only(2, hash(1));
        let local = SyncWatermark {
            leader_epoch: 1,
            committed_index: 2,
            applied_index: 2,
            last_applied_hash: local_r2.record_hash,
        };
        let r2 = record(2, hash(1));
        let r3 = record(3, r2.record_hash);
        let remote = SyncWatermark {
            leader_epoch: 2,
            committed_index: 3,
            applied_index: 3,
            last_applied_hash: r3.record_hash,
        };
        let local_suffix = [local_r2];
        let remote_suffix = [r2, r3];

        assert_eq!(
            domain
                .classify_divergence(local, remote, &local_suffix, &remote_suffix)
                .expect("classify"),
            MergeDecision::QuarantineUncommittedSuffixThenFastForward {
                quarantine_from_index: 2,
                records_to_apply: 2
            }
        );
    }
}
