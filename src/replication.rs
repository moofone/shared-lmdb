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
/// Default byte budget enforced when fetching committed batches from a log.
///
/// The first record is always returned even if it exceeds this limit so
/// oversized single records can still make forward progress.
pub const DEFAULT_MAX_FETCH_BATCH_BYTES: usize = 64 * 1024 * 1024;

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

    /// Returns `true` when this prepared record carries the exact same identity
    /// and payload fields as `record` (ignoring `record.proof`).
    pub(crate) fn matches_committed(&self, record: &CommittedRecord) -> bool {
        RecordFields::from_prepared(self).matches_identity(&RecordFields::from_committed(record))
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
    pub(crate) fn try_from_replica_set(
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
    ///
    /// Note: if all 65,536 distinct `u16` replica IDs are supplied, `durable_ack_count`
    /// is clamped to `u16::MAX` and proof validation rejects the count mismatch.
    /// Prefer [`Self::from_acks`] or [`Self::from_verified_acks`] for fallible construction.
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
    ///
    /// Identical duplicate `(replica_id, auth_tag)` pairs are only passed to
    /// `authenticator` once, while distinct authentication tags for the same
    /// replica are still authenticated so forged duplicates fail closed.
    pub fn from_verified_acks<A>(
        prepared: &PreparedRecord,
        acks: &[ReplicaAck],
        authenticator: &A,
    ) -> Result<Self, ReplicationError>
    where
        A: AckAuthenticator,
    {
        let mut ack_replicas = BTreeSet::new();
        let mut verified = BTreeSet::new();
        for ack in acks {
            ack.verify_for_prepared(prepared)?;
            if verified.insert((ack.replica_id, ack.auth_tag.as_deref())) {
                authenticator.verify_ack(ack).map_err(|err| {
                    ReplicationError::AckAuthenticationFailed {
                        replica_id: ack.replica_id,
                        index: ack.index,
                        reason: err.to_string(),
                    }
                })?;
                ack_replicas.insert(ack.replica_id);
            }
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

/// Validates structural invariants of a [`SyncWatermark`].
///
/// Enforces `applied_index <= committed_index`, genesis index-0 rules
/// (`leader_epoch == 0` and zero `last_applied_hash`), and non-genesis rules
/// (`leader_epoch > 0`). Callers requiring a fresh watermark should check
/// [`SyncWatermark::is_fresh`] as well.
pub(crate) fn validate_watermark_invariants(wm: SyncWatermark) -> Result<(), ReplicationError> {
    if wm.applied_index > wm.committed_index {
        return Err(ReplicationError::StaleLocalWatermark {
            committed_index: wm.committed_index,
            applied_index: wm.applied_index,
        });
    }
    if wm.committed_index == 0 {
        if wm.leader_epoch != 0 {
            return Err(ReplicationError::InvalidLeaderEpoch {
                epoch: wm.leader_epoch,
            });
        }
        if wm.last_applied_hash != [0; 32] {
            return Err(ReplicationError::DomainValidation(
                "genesis watermark at index 0 must have zero last_applied_hash".to_string(),
            ));
        }
    } else if wm.leader_epoch == 0 {
        return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
    }
    Ok(())
}

pub(crate) fn next_fresh_index(wm: SyncWatermark) -> Result<LogIndex, ReplicationError> {
    if !wm.is_fresh() {
        return Err(ReplicationError::StaleLocalWatermark {
            committed_index: wm.committed_index,
            applied_index: wm.applied_index,
        });
    }
    validate_watermark_invariants(wm)?;
    wm.committed_index
        .checked_add(1)
        .ok_or(ReplicationError::LogIndexOverflow {
            index: wm.committed_index,
        })
}

pub(crate) fn merge_commit_proof_acks(
    proof: &mut CommitProof,
    incoming: &BTreeSet<ReplicaId>,
) -> Result<bool, ReplicationError> {
    if proof.ack_replicas.is_superset(incoming) {
        return Ok(false);
    }
    let new_count = incoming.difference(&proof.ack_replicas).count();
    let merged_len = proof.ack_replicas.len() + new_count;
    let durable_ack_count =
        u16::try_from(merged_len).map_err(|_| ReplicationError::InvalidCommitProof {
            index: proof.index,
            declared_count: u16::MAX,
            actual_count: merged_len,
        })?;
    proof.ack_replicas.extend(incoming.iter().copied());
    proof.durable_ack_count = durable_ack_count;
    Ok(true)
}

/// Validates `durability_policy` and verifies that when `membership` is
/// supplied, `RequirePassiveAcks` can be satisfied by the non-writer members.
pub(crate) fn validate_membership_durability(
    durability_policy: DurabilityPolicy,
    membership: Option<&ClusterMembership>,
) -> Result<(), ReplicationError> {
    durability_policy.validate()?;
    if let (DurabilityPolicy::RequirePassiveAcks { min_acks }, Some(m)) =
        (durability_policy, membership)
        && m.members().len().saturating_sub(1) < usize::from(min_acks)
    {
        return Err(ReplicationError::InvalidDurabilityPolicy {
            reason: "RequirePassiveAcks min_acks exceeds available passive members in cluster membership",
        });
    }
    Ok(())
}

pub(crate) fn validate_commit_proof(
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

pub(crate) fn validate_commit_proof_with_policy(
    proof: &CommitProof,
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    record_hash: LogHash,
    writer_replica_id: ReplicaId,
    durability_policy: DurabilityPolicy,
    membership: Option<&ClusterMembership>,
) -> Result<(), ReplicationError> {
    durability_policy.validate()?;
    validate_commit_proof(proof, leader_epoch, index, record_hash)?;
    if let Some(m) = membership {
        m.ensure_member(index, writer_replica_id)?;
        for &ack_replica_id in &proof.ack_replicas {
            m.ensure_member(index, ack_replica_id)?;
        }
    }
    let effective_passive_acks = proof.effective_ack_count_excluding(writer_replica_id);
    if !durability_policy.is_satisfied_by(effective_passive_acks) {
        return Err(ReplicationError::InsufficientDurability {
            index,
            required_acks: match durability_policy {
                DurabilityPolicy::LocalOnly => 0,
                DurabilityPolicy::RequirePassiveAcks { min_acks } => min_acks,
            },
            actual_acks: effective_passive_acks,
        });
    }
    Ok(())
}

pub(crate) fn validate_record_hash(
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    previous_hash: LogHash,
    record_hash: LogHash,
    writer_replica_id: ReplicaId,
    payload: &[u8],
) -> Result<(), ReplicationError> {
    if index == 0 {
        return Err(ReplicationError::IndexGap {
            expected: 1,
            actual: 0,
        });
    }
    if leader_epoch == 0 {
        return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
    }
    let expected_hash = compute_record_hash(
        leader_epoch,
        index,
        previous_hash,
        writer_replica_id,
        payload,
    );
    if record_hash != expected_hash {
        return Err(ReplicationError::RecordHashMismatch {
            index,
            expected: expected_hash,
            actual: record_hash,
        });
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn validate_record_link(
    leader_epoch: LeaderEpoch,
    index: LogIndex,
    previous_hash: LogHash,
    record_hash: LogHash,
    writer_replica_id: ReplicaId,
    payload: &[u8],
    expected_index: LogIndex,
    previous_epoch: LeaderEpoch,
    expected_previous_hash: LogHash,
) -> Result<(), ReplicationError> {
    if index != expected_index {
        return Err(ReplicationError::IndexGap {
            expected: expected_index,
            actual: index,
        });
    }
    if leader_epoch == 0 {
        return Err(ReplicationError::InvalidLeaderEpoch { epoch: 0 });
    }
    if leader_epoch < previous_epoch {
        return Err(ReplicationError::LeaderEpochRegression {
            previous: previous_epoch,
            actual: leader_epoch,
        });
    }
    if previous_hash != expected_previous_hash {
        return Err(ReplicationError::PreviousHashMismatch { index });
    }
    validate_record_hash(
        leader_epoch,
        index,
        previous_hash,
        record_hash,
        writer_replica_id,
        payload,
    )
}

/// Borrowed canonical identity fields shared between [`PreparedRecord`] and
/// [`CommittedRecord`] for equality comparisons and frame encoding/decoding.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RecordFields<'a> {
    pub(crate) leader_epoch: LeaderEpoch,
    pub(crate) index: LogIndex,
    pub(crate) previous_hash: LogHash,
    pub(crate) record_hash: LogHash,
    pub(crate) writer_replica_id: ReplicaId,
    pub(crate) payload: &'a [u8],
}

impl<'a> RecordFields<'a> {
    pub(crate) fn from_prepared(prepared: &'a PreparedRecord) -> Self {
        Self {
            leader_epoch: prepared.leader_epoch,
            index: prepared.index,
            previous_hash: prepared.previous_hash,
            record_hash: prepared.record_hash,
            writer_replica_id: prepared.writer_replica_id,
            payload: &prepared.payload,
        }
    }

    pub(crate) fn from_committed(record: &'a CommittedRecord) -> Self {
        Self {
            leader_epoch: record.leader_epoch,
            index: record.index,
            previous_hash: record.previous_hash,
            record_hash: record.record_hash,
            writer_replica_id: record.writer_replica_id,
            payload: &record.payload,
        }
    }

    pub(crate) fn matches_identity(&self, other: &RecordFields<'_>) -> bool {
        self.leader_epoch == other.leader_epoch
            && self.index == other.index
            && self.previous_hash == other.previous_hash
            && self.record_hash == other.record_hash
            && self.writer_replica_id == other.writer_replica_id
            && self.payload == other.payload
    }

    pub(crate) fn matches_prepared(&self, prepared: &PreparedRecord) -> bool {
        self.matches_identity(&RecordFields::from_prepared(prepared))
    }
}

pub(crate) fn same_record_identity(a: &CommittedRecord, b: &CommittedRecord) -> bool {
    RecordFields::from_committed(a).matches_identity(&RecordFields::from_committed(b))
}

/// Pre-loop fetch decision shared between [`InMemoryCommittedLog`] and
/// [`crate::replication_store::ReplicatedLmdbStore`].
pub(crate) enum FetchStart<T> {
    Outcome(FetchOutcome),
    Ready {
        start: LogIndex,
        next_record: Option<T>,
    },
}

pub(crate) fn resolve_fetch_start<T, E>(
    watermark: SyncWatermark,
    latest_watermark: SyncWatermark,
    earliest_available_index: LogIndex,
    load_next: impl FnOnce(LogIndex) -> Result<Option<T>, E>,
) -> Result<FetchStart<T>, E> {
    let Some(start) = watermark.committed_index.checked_add(1) else {
        return Ok(FetchStart::Outcome(FetchOutcome::Batch(
            CommittedBatch::empty(),
        )));
    };
    if start < earliest_available_index
        && watermark.committed_index < latest_watermark.committed_index
    {
        return Ok(FetchStart::Outcome(FetchOutcome::SnapshotRequired {
            earliest_available_index,
            latest_watermark,
        }));
    }
    let next_record = load_next(start)?;
    if watermark.committed_index < latest_watermark.committed_index
        && start == LogIndex::MAX
        && next_record.is_none()
    {
        return Ok(FetchStart::Outcome(FetchOutcome::SnapshotRequired {
            earliest_available_index,
            latest_watermark,
        }));
    }
    Ok(FetchStart::Ready { start, next_record })
}

pub(crate) fn validate_fetch_watermark(
    watermark: SyncWatermark,
    latest_watermark: SyncWatermark,
    retained_record: Option<&CommittedRecord>,
) -> Result<(), ReplicationError> {
    if !watermark.is_fresh() {
        return Err(ReplicationError::StaleLocalWatermark {
            committed_index: watermark.committed_index,
            applied_index: watermark.applied_index,
        });
    }
    if validate_watermark_invariants(watermark).is_err()
        || watermark.committed_index > latest_watermark.committed_index
        || watermark.leader_epoch > latest_watermark.leader_epoch
        || (watermark.committed_index == latest_watermark.committed_index
            && (watermark.last_applied_hash != latest_watermark.last_applied_hash
                || watermark.leader_epoch != latest_watermark.leader_epoch))
    {
        return Err(ReplicationError::WatermarkDiverged {
            local_index: latest_watermark.committed_index,
            remote_index: watermark.committed_index,
        });
    }
    if let Some(retained) = retained_record
        && (retained.record_hash != watermark.last_applied_hash
            || retained.leader_epoch != watermark.leader_epoch)
    {
        return Err(ReplicationError::WatermarkDiverged {
            local_index: latest_watermark.committed_index,
            remote_index: watermark.committed_index,
        });
    }
    Ok(())
}

pub(crate) fn validate_fetch_next_link(
    watermark: SyncWatermark,
    latest_watermark: SyncWatermark,
    next_record: &CommittedRecord,
) -> Result<(), ReplicationError> {
    if next_record.previous_hash != watermark.last_applied_hash
        || next_record.leader_epoch < watermark.leader_epoch
    {
        return Err(ReplicationError::WatermarkDiverged {
            local_index: latest_watermark.committed_index,
            remote_index: watermark.committed_index,
        });
    }
    Ok(())
}

fn estimated_record_bytes(record: &CommittedRecord) -> usize {
    record
        .payload
        .len()
        .saturating_add(record.proof.ack_replicas.len().saturating_mul(2))
        .saturating_add(128)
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
    let first_expected_index = next_fresh_index(current)?;

    let mut expected_index = Some(first_expected_index);
    let mut previous_hash = current.last_applied_hash;
    let mut leader_epoch = current.leader_epoch;
    let mut last = first;
    for record in &batch.records {
        let expected =
            expected_index.ok_or(ReplicationError::LogIndexOverflow { index: last.index })?;
        validate_record_link(
            record.leader_epoch,
            record.index,
            record.previous_hash,
            record.record_hash,
            record.writer_replica_id,
            &record.payload,
            expected,
            leader_epoch,
            previous_hash,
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
        leader_epoch = record.leader_epoch;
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

pub(crate) fn validate_snapshot_watermark(
    current_epoch: LeaderEpoch,
    current_applied_index: LogIndex,
    snapshot_watermark: SyncWatermark,
) -> Result<(), ReplicationError> {
    if !snapshot_watermark.is_fresh() {
        return Err(ReplicationError::StaleLocalWatermark {
            committed_index: snapshot_watermark.committed_index,
            applied_index: snapshot_watermark.applied_index,
        });
    }
    validate_watermark_invariants(snapshot_watermark)?;
    if snapshot_watermark.leader_epoch < current_epoch {
        return Err(ReplicationError::LeaderEpochRegression {
            previous: current_epoch,
            actual: snapshot_watermark.leader_epoch,
        });
    }
    if snapshot_watermark.applied_index < current_applied_index {
        return Err(ReplicationError::SnapshotIndexRegression {
            current_index: current_applied_index,
            snapshot_index: snapshot_watermark.applied_index,
        });
    }
    Ok(())
}

pub(crate) fn is_passive_apply_eligible(readiness: ReplicaReadiness) -> bool {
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
        let applied = domain.apply_committed_batch(batch.records.as_slice());
        self.finish_domain_apply(domain, plan.target_watermark, applied, |_| {
            ReplicaReadiness::FreshReadReplica
        })?;
        Ok(plan)
    }

    /// Pure non-mutating validation of an uncommitted [`PreparedRecord`] against
    /// this passive replica's readiness, watermark, and optional cluster membership.
    ///
    /// Returns the bound [`ReplicaAck`] that would be emitted once the proposal
    /// is durably staged or applied.
    pub fn validate_prepared(
        &self,
        prepared: &PreparedRecord,
        membership: Option<&ClusterMembership>,
    ) -> Result<ReplicaAck, ReplicationError> {
        if !is_passive_apply_eligible(self.readiness) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: self.readiness,
            });
        }
        let next_index = next_fresh_index(self.watermark)?;
        validate_record_link(
            prepared.leader_epoch,
            prepared.index,
            prepared.previous_hash,
            prepared.record_hash,
            prepared.writer_replica_id,
            &prepared.payload,
            next_index,
            self.watermark.leader_epoch,
            self.watermark.last_applied_hash,
        )?;
        if let Some(m) = membership {
            m.ensure_member(prepared.index, prepared.writer_replica_id)?;
        }
        Ok(ReplicaAck::for_prepared(self.replica_id, prepared))
    }

    /// Validates, applies, and durably syncs an uncommitted [`PreparedRecord`] without
    /// requiring a pre-populated quorum [`CommitProof`], then emits a bound [`ReplicaAck`].
    ///
    /// Downgrades [`ReplicaReadiness::FreshReadReplica`] to [`ReplicaReadiness::Stale`]
    /// (and never promotes `NotReady`/`Stale`) because the record has not yet been
    /// quorum-committed.
    pub fn apply_prepared<D>(
        &mut self,
        domain: &mut D,
        prepared: &PreparedRecord,
    ) -> Result<ReplicaAck, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        self.apply_prepared_inner(domain, prepared, None)
    }

    /// Validates, applies, and durably syncs an uncommitted [`PreparedRecord`] while
    /// enforcing `membership` on the originating writer, then emits a bound [`ReplicaAck`].
    ///
    /// Downgrades [`ReplicaReadiness::FreshReadReplica`] to [`ReplicaReadiness::Stale`]
    /// because the record has not yet been quorum-committed.
    pub fn apply_prepared_with_membership<D>(
        &mut self,
        domain: &mut D,
        prepared: &PreparedRecord,
        membership: &ClusterMembership,
    ) -> Result<ReplicaAck, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        self.apply_prepared_inner(domain, prepared, Some(membership))
    }

    fn apply_prepared_inner<D>(
        &mut self,
        domain: &mut D,
        prepared: &PreparedRecord,
        membership: Option<&ClusterMembership>,
    ) -> Result<ReplicaAck, ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        let ack = self.validate_prepared(prepared, membership)?;
        let target_watermark = SyncWatermark {
            leader_epoch: prepared.leader_epoch,
            committed_index: prepared.index,
            applied_index: prepared.index,
            last_applied_hash: prepared.record_hash,
        };
        let applied = domain.apply_prepared_record(prepared);
        self.finish_domain_apply(domain, target_watermark, applied, |readiness| {
            if readiness == ReplicaReadiness::FreshReadReplica {
                ReplicaReadiness::Stale
            } else {
                readiness
            }
        })?;
        Ok(ack)
    }

    fn finish_domain_apply<D>(
        &mut self,
        domain: &mut D,
        target_watermark: SyncWatermark,
        applied: Result<SyncWatermark, D::Error>,
        success_readiness: impl FnOnce(ReplicaReadiness) -> ReplicaReadiness,
    ) -> Result<(), ReplicationError>
    where
        D: ReplicatedLmdbDomain,
        D::Error: std::fmt::Display,
    {
        let applied = match applied {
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
            self.watermark = applied;
            if self.readiness == ReplicaReadiness::FreshReadReplica {
                self.readiness = ReplicaReadiness::Stale;
            }
            return Err(ReplicationError::DomainSync(err.to_string()));
        }
        self.watermark = applied;
        self.readiness = success_readiness(self.readiness);
        Ok(())
    }

    /// Direct post-commit state transition used by [`ReplicatedLmdbStore`](crate::replication_store::ReplicatedLmdbStore)
    /// after an atomic LMDB write transaction has already committed.
    pub(crate) fn commit_persisted_state(
        &mut self,
        target_watermark: SyncWatermark,
        readiness: ReplicaReadiness,
    ) {
        self.watermark = target_watermark;
        self.readiness = readiness;
    }

    pub(crate) fn validate_install_snapshot(
        &self,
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
        validate_snapshot_watermark(
            self.watermark.leader_epoch,
            self.watermark.applied_index,
            snapshot_watermark,
        )?;
        if self.readiness != ReplicaReadiness::Diverged
            && snapshot_watermark.applied_index > 0
            && self.watermark.applied_index == snapshot_watermark.applied_index
            && self.watermark.leader_epoch == snapshot_watermark.leader_epoch
            && self.watermark.last_applied_hash != snapshot_watermark.last_applied_hash
        {
            return Err(ReplicationError::ConflictingRecord {
                index: snapshot_watermark.applied_index,
            });
        }
        Ok(())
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
        self.validate_install_snapshot(snapshot_watermark)?;
        self.watermark = snapshot_watermark;
        self.readiness = ReplicaReadiness::Stale;
        Ok(())
    }

    /// Marks this replica as [`ReplicaReadiness::Diverged`] unless it is already
    /// in [`ReplicaReadiness::OperatorRecoveryRequired`].
    pub fn mark_diverged(&mut self) {
        if self.readiness != ReplicaReadiness::OperatorRecoveryRequired {
            self.readiness = ReplicaReadiness::Diverged;
        }
    }

    /// Marks this replica as [`ReplicaReadiness::OperatorRecoveryRequired`].
    pub fn mark_operator_recovery_required(&mut self) {
        self.readiness = ReplicaReadiness::OperatorRecoveryRequired;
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

impl InFlightCommitGuard {
    pub(crate) fn belongs_to(&self, active: &ActiveReplicatorState) -> bool {
        Arc::ptr_eq(&self.counter, &active.in_flight_commits)
    }
}

impl Drop for InFlightCommitGuard {
    fn drop(&mut self) {
        let prev = self.counter.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(prev > 0, "in-flight commit counter underflow");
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
    /// Clones the writer state with an isolated in-flight commit counter
    /// initialized to `0` so a stale clone cannot corrupt the live writer's
    /// drain tracking.
    fn clone(&self) -> Self {
        Self {
            replica_id: self.replica_id,
            leader_epoch: self.leader_epoch,
            watermark: self.watermark,
            durability_policy: self.durability_policy,
            readiness: self.readiness,
            membership: self.membership.clone(),
            in_flight_commits: Arc::new(AtomicU32::new(0)),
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
        validate_membership_durability(durability_policy, membership.as_ref())?;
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
        validate_watermark_invariants(watermark)?;
        Ok(Self {
            replica_id,
            leader_epoch,
            watermark,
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
        let next_index = next_fresh_index(self.watermark)?;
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

    /// Validates `prepared` and `proof` against this active writer's current state
    /// without mutating `self` or cloning payloads, returning the target watermark.
    pub(crate) fn validate_finalize_prepared(
        &self,
        prepared: &PreparedRecord,
        proof: &CommitProof,
    ) -> Result<SyncWatermark, ReplicationError> {
        let can_finalize_during_drain = matches!(
            self.readiness,
            ReplicaReadiness::Draining | ReplicaReadiness::TrafficDraining
        ) && self.in_flight_commits() > 0;
        if self.readiness != ReplicaReadiness::ActiveWriter && !can_finalize_during_drain {
            return Err(ReplicationError::NotActiveWriter);
        }
        let next_index = next_fresh_index(self.watermark)?;
        if prepared.leader_epoch != self.leader_epoch {
            return Err(ReplicationError::PreparedRecordMismatch {
                index: prepared.index,
                field: "leader_epoch",
            });
        }
        if prepared.writer_replica_id != self.replica_id {
            return Err(ReplicationError::PreparedRecordMismatch {
                index: prepared.index,
                field: "writer_replica_id",
            });
        }
        validate_record_link(
            prepared.leader_epoch,
            prepared.index,
            prepared.previous_hash,
            prepared.record_hash,
            prepared.writer_replica_id,
            &prepared.payload,
            next_index,
            self.watermark.leader_epoch,
            self.watermark.last_applied_hash,
        )?;
        validate_commit_proof_with_policy(
            proof,
            prepared.leader_epoch,
            prepared.index,
            prepared.record_hash,
            self.replica_id,
            self.durability_policy,
            self.membership.as_ref(),
        )?;
        Ok(SyncWatermark {
            leader_epoch: self.leader_epoch,
            committed_index: prepared.index,
            applied_index: prepared.index,
            last_applied_hash: prepared.record_hash,
        })
    }

    /// Direct post-commit watermark update used by [`ReplicatedLmdbStore`](crate::replication_store::ReplicatedLmdbStore)
    /// after an atomic LMDB write transaction has already committed.
    pub(crate) fn set_watermark_after_commit(&mut self, target_watermark: SyncWatermark) {
        self.watermark = target_watermark;
    }

    /// Phase 2 of two-phase commit: validates `prepared`, proof binding and count,
    /// optional cluster membership, and passive durability before advancing `self.watermark`.
    ///
    /// Permitted while [`ReplicaReadiness::ActiveWriter`], or while
    /// [`ReplicaReadiness::Draining`] / [`ReplicaReadiness::TrafficDraining`] with at
    /// least one active [`InFlightCommitGuard`] so already-admitted commits can finish
    /// before clean shutdown.
    pub fn finalize_prepared(
        &mut self,
        prepared: PreparedRecord,
        proof: CommitProof,
    ) -> Result<CommittedRecord, ReplicationError> {
        let target_watermark = self.validate_finalize_prepared(&prepared, &proof)?;
        let record = prepared.into_committed(proof);
        self.watermark = target_watermark;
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
        if plan.replacement_replica_id == self.replica_id {
            return Err(ReplicationError::InvalidReplacementReplica {
                replica_id: self.replica_id,
            });
        }
        if let Some(membership) = &self.membership {
            membership
                .ensure_member(self.watermark.committed_index, plan.replacement_replica_id)?;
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
        validate_record_hash(
            record.leader_epoch,
            record.index,
            record.previous_hash,
            record.record_hash,
            record.writer_replica_id,
            &record.payload,
        )?;
        validate_commit_proof(
            &record.proof,
            record.leader_epoch,
            record.index,
            record.record_hash,
        )?;
        if let Some(existing) = self.records.get_mut(&record.index) {
            if !same_record_identity(existing, &record) {
                return Err(ReplicationError::ConflictingRecord {
                    index: record.index,
                });
            }
            merge_commit_proof_acks(&mut existing.proof, &record.proof.ack_replicas)?;
            return Ok(());
        }
        let tip = self
            .records
            .last_key_value()
            .map(|(_, last)| (last.index, last.leader_epoch, last.record_hash))
            .or_else(|| {
                (self.latest_watermark.committed_index > 0).then_some((
                    self.latest_watermark.committed_index,
                    self.latest_watermark.leader_epoch,
                    self.latest_watermark.last_applied_hash,
                ))
            });
        if let Some((prev_index, prev_epoch, prev_hash)) = tip {
            let expected_index = prev_index
                .checked_add(1)
                .ok_or(ReplicationError::LogIndexOverflow { index: prev_index })?;
            validate_record_link(
                record.leader_epoch,
                record.index,
                record.previous_hash,
                record.record_hash,
                record.writer_replica_id,
                &record.payload,
                expected_index,
                prev_epoch,
                prev_hash,
            )?;
        } else if self.min_retained_index <= 1 {
            validate_record_link(
                record.leader_epoch,
                record.index,
                record.previous_hash,
                record.record_hash,
                record.writer_replica_id,
                &record.payload,
                1,
                0,
                [0; 32],
            )?;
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

    fn collect_range(
        &self,
        start: LogIndex,
        max_records: u16,
        max_bytes: usize,
        mut expected_epoch: Option<LeaderEpoch>,
    ) -> Result<CommittedBatch, ReplicationError> {
        if max_records == 0 {
            return Ok(CommittedBatch::empty());
        }
        let mut records = Vec::new();
        let mut total_bytes = 0usize;
        for (_, record) in self.records.range(start..) {
            if records.len() >= max_records as usize {
                break;
            }
            if let Some(prev_epoch) = expected_epoch {
                if record.leader_epoch < prev_epoch {
                    return Err(ReplicationError::LeaderEpochRegression {
                        previous: prev_epoch,
                        actual: record.leader_epoch,
                    });
                }
                expected_epoch = Some(record.leader_epoch);
            }
            let rec_bytes = estimated_record_bytes(record);
            if !records.is_empty() && total_bytes.saturating_add(rec_bytes) > max_bytes {
                break;
            }
            total_bytes = total_bytes.saturating_add(rec_bytes);
            records.push(record.clone());
        }
        Ok(CommittedBatch { records })
    }

    /// Fetches up to `max_records` retained records strictly after `watermark`,
    /// bounded by [`DEFAULT_MAX_FETCH_BATCH_BYTES`].
    ///
    /// Returns an empty batch if `max_records == 0` or `watermark.committed_index == LogIndex::MAX`.
    pub fn fetch_after(&self, watermark: SyncWatermark, max_records: u16) -> CommittedBatch {
        self.fetch_after_with_byte_limit(watermark, max_records, DEFAULT_MAX_FETCH_BATCH_BYTES)
    }

    /// Fetches up to `max_records` retained records strictly after `watermark`,
    /// stopping once adding the next record would exceed `max_bytes`.
    ///
    /// Always returns at least one record when one is available so oversized
    /// single records can still make forward progress.
    pub fn fetch_after_with_byte_limit(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
        max_bytes: usize,
    ) -> CommittedBatch {
        let Some(start) = watermark.committed_index.checked_add(1) else {
            return CommittedBatch::empty();
        };
        self.collect_range(start, max_records, max_bytes, None)
            .expect("unchecked range fetch cannot return an epoch regression error")
    }

    /// Fetches up to `max_records` records strictly after `watermark`, bounded by
    /// [`DEFAULT_MAX_FETCH_BATCH_BYTES`], returning errors when `watermark` is
    /// unfresh, ahead of the log tip, or disagrees with retained/tip hashes or epochs.
    pub fn try_fetch_outcome_after(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
    ) -> Result<FetchOutcome, ReplicationError> {
        self.try_fetch_outcome_after_with_byte_limit(
            watermark,
            max_records,
            DEFAULT_MAX_FETCH_BATCH_BYTES,
        )
    }

    /// Fetches up to `max_records` records strictly after `watermark`, enforcing
    /// `max_bytes` (while always returning at least one record for forward progress).
    pub fn try_fetch_outcome_after_with_byte_limit(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
        max_bytes: usize,
    ) -> Result<FetchOutcome, ReplicationError> {
        let retained = (watermark.committed_index > 0)
            .then(|| self.records.get(&watermark.committed_index))
            .flatten();
        validate_fetch_watermark(watermark, self.latest_watermark, retained)?;
        let earliest_available_index = self.earliest_available_index();
        let (start, next_record) = match resolve_fetch_start(
            watermark,
            self.latest_watermark,
            earliest_available_index,
            |start| Ok::<_, ReplicationError>(self.records.get(&start)),
        )? {
            FetchStart::Outcome(outcome) => return Ok(outcome),
            FetchStart::Ready { start, next_record } => (start, next_record),
        };
        if let Some(next_record) = next_record {
            validate_fetch_next_link(watermark, self.latest_watermark, next_record)?;
        }
        self.collect_range(start, max_records, max_bytes, Some(watermark.leader_epoch))
            .map(FetchOutcome::Batch)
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
    /// One or more uncommitted staged proposals remain pending and must be
    /// confirmed or discarded before fencing a new active writer.
    #[error("cannot fence active writer with pending staged proposal at index {first_index}")]
    PendingStagedProposals {
        /// Lowest log index with an unresolved staged proposal.
        first_index: LogIndex,
    },
}

#[cfg(test)]
mod internal_tests {
    use super::*;

    struct NoopDomain;
    impl ReplicatedLmdbDomain for NoopDomain {
        type Error = String;
        fn validate_record(&self, _: &CommittedRecord) -> Result<(), Self::Error> {
            Ok(())
        }
        fn validate_payload_chain(
            &self,
            _: SyncWatermark,
            _: &[CommittedRecord],
        ) -> Result<(), Self::Error> {
            Ok(())
        }
        fn classify_divergence(
            &self,
            _: SyncWatermark,
            _: SyncWatermark,
            _: &[CommittedRecord],
            _: &[CommittedRecord],
        ) -> Result<MergeDecision, Self::Error> {
            Ok(MergeDecision::AlreadyCurrent)
        }
        fn apply_committed_batch(
            &mut self,
            _: &[CommittedRecord],
        ) -> Result<SyncWatermark, Self::Error> {
            Ok(SyncWatermark::default())
        }
        fn apply_prepared_record(
            &mut self,
            _: &PreparedRecord,
        ) -> Result<SyncWatermark, Self::Error> {
            Ok(SyncWatermark::default())
        }
        fn sync_durable(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    #[test]
    fn active_writer_rejects_unfresh_internal_watermark() {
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
    fn passive_rejects_all_ineligible_internal_readiness_states() {
        let record_hash = compute_record_hash(1, 1, [0; 32], 1, &[1]);
        let batch = CommittedBatch {
            records: vec![CommittedRecord {
                leader_epoch: 1,
                index: 1,
                previous_hash: [0; 32],
                record_hash,
                writer_replica_id: 1,
                payload: vec![1],
                proof: CommitProof::local_only(1, 1, record_hash),
            }],
        };
        for readiness in [
            ReplicaReadiness::ActiveWriter,
            ReplicaReadiness::Draining,
            ReplicaReadiness::TrafficDraining,
            ReplicaReadiness::Diverged,
            ReplicaReadiness::OperatorRecoveryRequired,
            ReplicaReadiness::CleanShutdown,
        ] {
            let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
            passive.readiness = readiness;
            assert_eq!(
                passive.apply_batch(&mut NoopDomain, &batch, DurabilityPolicy::LocalOnly),
                Err(ReplicationError::ReplicaNotEligible { readiness })
            );
        }
    }

    #[test]
    fn in_memory_log_max_index_without_max_record_requires_snapshot() {
        let wm_max = SyncWatermark {
            leader_epoch: 3,
            committed_index: LogIndex::MAX,
            applied_index: LogIndex::MAX,
            last_applied_hash: [0x77; 32],
        };
        let log = InMemoryCommittedLog {
            records: BTreeMap::new(),
            min_retained_index: LogIndex::MAX,
            latest_watermark: wm_max,
        };
        let before_max = SyncWatermark {
            leader_epoch: 3,
            committed_index: LogIndex::MAX - 1,
            applied_index: LogIndex::MAX - 1,
            last_applied_hash: [0x66; 32],
        };
        assert_eq!(
            log.try_fetch_outcome_after(before_max, 16),
            Ok(FetchOutcome::SnapshotRequired {
                earliest_available_index: LogIndex::MAX,
                latest_watermark: wm_max,
            })
        );
    }
}
