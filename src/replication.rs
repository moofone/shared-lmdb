use std::collections::{BTreeMap, BTreeSet};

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
        /// Minimum distinct passive replica acknowledgements required.
        min_acks: u16,
    },
}

impl DurabilityPolicy {
    /// Returns `true` if `ack_count` satisfies this durability policy.
    pub fn is_satisfied_by(self, ack_count: u16) -> bool {
        match self {
            Self::LocalOnly => true,
            Self::RequirePassiveAcks { min_acks } => ack_count >= min_acks,
        }
    }
}

/// Proof of which replicas have durably acknowledged a record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitProof {
    /// Authoritative set of distinct replicas that durably acknowledged the record.
    pub ack_replicas: BTreeSet<ReplicaId>,
    /// Legacy 64-bit inspection view populated for replica IDs `< 64`.
    pub durable_ack_bitmap: u64,
    /// Advisory ack count checked against [`Self::effective_ack_count`].
    pub durable_ack_count: u16,
}

impl CommitProof {
    /// Creates an empty proof representing a local-only write with no passive acks.
    pub fn local_only() -> Self {
        Self {
            ack_replicas: BTreeSet::new(),
            durable_ack_bitmap: 0,
            durable_ack_count: 0,
        }
    }

    /// Builds a proof from any iterator of acknowledging [`ReplicaId`] values.
    pub fn from_ack_replicas(ids: impl IntoIterator<Item = ReplicaId>) -> Self {
        let ack_replicas: BTreeSet<ReplicaId> = ids.into_iter().collect();
        let mut durable_ack_bitmap = 0u64;
        for &id in &ack_replicas {
            if id < 64 {
                durable_ack_bitmap |= 1u64 << id;
            }
        }
        let durable_ack_count = ack_replicas.len().min(u16::MAX as usize) as u16;
        Self {
            ack_replicas,
            durable_ack_bitmap,
            durable_ack_count,
        }
    }

    /// Builds a proof by expanding each set bit `0..64` in `bitmap` to a [`ReplicaId`].
    pub fn from_ack_bitmap(bitmap: u64) -> Self {
        let mut ack_replicas = BTreeSet::new();
        let mut remaining = bitmap;
        while remaining != 0 {
            let bit = remaining.trailing_zeros() as ReplicaId;
            ack_replicas.insert(bit);
            remaining &= remaining - 1;
        }
        let durable_ack_count = ack_replicas.len().min(u16::MAX as usize) as u16;
        Self {
            ack_replicas,
            durable_ack_bitmap: bitmap,
            durable_ack_count,
        }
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
    /// Durability acknowledgement proof attached to this record.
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
    /// Requested records were compacted away; caller must restore a snapshot.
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
}

/// Validates batch contiguity, epoch monotonicity, hash chaining, canonical record
/// hashes, proof integrity, and passive durability relative to `current`.
pub fn validate_committed_batch(
    current: SyncWatermark,
    batch: &CommittedBatch,
    durability_policy: DurabilityPolicy,
) -> Result<ValidatedBatch, ReplicationError> {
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
        let effective_total_acks = record.proof.effective_ack_count();
        if record.proof.durable_ack_count != effective_total_acks {
            return Err(ReplicationError::InvalidCommitProof {
                index: record.index,
                declared_count: record.proof.durable_ack_count,
                actual_count: effective_total_acks,
            });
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

/// State machine tracking a passive replica's watermark and readiness.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PassiveReplicaState {
    /// Identifier of this passive replica.
    pub replica_id: ReplicaId,
    /// Last durably applied watermark.
    pub watermark: SyncWatermark,
    /// Current readiness state of this passive replica.
    pub readiness: ReplicaReadiness,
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

    /// Validates and applies a committed batch to `domain`, updating readiness.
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
        if matches!(
            self.readiness,
            ReplicaReadiness::Diverged
                | ReplicaReadiness::OperatorRecoveryRequired
                | ReplicaReadiness::CleanShutdown
        ) {
            return Err(ReplicationError::ReplicaNotEligible {
                readiness: self.readiness,
            });
        }
        let plan = validate_committed_batch(self.watermark, batch, durability_policy)?;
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
        self.watermark = applied;
        self.readiness = ReplicaReadiness::FreshReadReplica;
        Ok(plan)
    }

    /// Marks this replica as [`ReplicaReadiness::Diverged`].
    pub fn mark_diverged(&mut self) {
        self.readiness = ReplicaReadiness::Diverged;
    }
}

/// State machine tracking a fenced active writer replica.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ActiveReplicatorState {
    /// Identifier of this active writer replica.
    pub replica_id: ReplicaId,
    /// Current fencing epoch held by this writer.
    pub leader_epoch: LeaderEpoch,
    /// Last durably committed and applied watermark.
    pub watermark: SyncWatermark,
    /// Durability policy enforced on every commit.
    pub durability_policy: DurabilityPolicy,
    /// Current readiness state of this writer.
    pub readiness: ReplicaReadiness,
    in_flight_commits: u32,
}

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
    /// Promotes a replica to active writer under a strictly newer fencing epoch
    /// and a fresh local watermark.
    pub fn fenced(
        replica_id: ReplicaId,
        leader_epoch: LeaderEpoch,
        watermark: SyncWatermark,
        durability_policy: DurabilityPolicy,
    ) -> Result<Self, ReplicationError> {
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
            in_flight_commits: 0,
        })
    }

    /// Returns the number of currently tracked in-flight commits.
    pub fn in_flight_commits(&self) -> u32 {
        self.in_flight_commits
    }

    /// Records the start of an in-flight commit while active.
    pub fn begin_commit(&mut self) -> Result<(), ReplicationError> {
        if self.readiness != ReplicaReadiness::ActiveWriter {
            return Err(ReplicationError::NotActiveWriter);
        }
        self.in_flight_commits = self.in_flight_commits.saturating_add(1);
        Ok(())
    }

    /// Marks one in-flight commit finished, saturating at zero.
    pub fn finish_commit(&mut self) {
        self.in_flight_commits = self.in_flight_commits.saturating_sub(1);
    }

    /// Marks one in-flight commit finished, returning an error if none are in flight.
    pub fn try_finish_commit(&mut self) -> Result<(), ReplicationError> {
        if self.in_flight_commits == 0 {
            return Err(ReplicationError::NoInFlightCommit);
        }
        self.in_flight_commits -= 1;
        Ok(())
    }

    /// Validates canonical hash, proof integrity, and passive durability before
    /// committing a record and advancing the active writer watermark.
    pub fn commit_record(
        &mut self,
        payload: Vec<u8>,
        record_hash: LogHash,
        proof: CommitProof,
    ) -> Result<CommittedRecord, ReplicationError> {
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
        let expected_hash = compute_record_hash(
            self.leader_epoch,
            next_index,
            self.watermark.last_applied_hash,
            self.replica_id,
            &payload,
        );
        if record_hash != expected_hash {
            return Err(ReplicationError::RecordHashMismatch {
                index: next_index,
                expected: expected_hash,
                actual: record_hash,
            });
        }
        let effective_total_acks = proof.effective_ack_count();
        if proof.durable_ack_count != effective_total_acks {
            return Err(ReplicationError::InvalidCommitProof {
                index: next_index,
                declared_count: proof.durable_ack_count,
                actual_count: effective_total_acks,
            });
        }
        let effective_passive_acks = proof.effective_ack_count_excluding(self.replica_id);
        if !self
            .durability_policy
            .is_satisfied_by(effective_passive_acks)
        {
            return Err(ReplicationError::InsufficientDurability {
                index: next_index,
                required_acks: match self.durability_policy {
                    DurabilityPolicy::LocalOnly => 0,
                    DurabilityPolicy::RequirePassiveAcks { min_acks } => min_acks,
                },
                actual_acks: effective_passive_acks,
            });
        }
        let record = CommittedRecord {
            leader_epoch: self.leader_epoch,
            index: next_index,
            previous_hash: self.watermark.last_applied_hash,
            record_hash,
            writer_replica_id: self.replica_id,
            payload,
            proof,
        };
        self.watermark = SyncWatermark {
            leader_epoch: self.leader_epoch,
            committed_index: record.index,
            applied_index: record.index,
            last_applied_hash: record.record_hash,
        };
        Ok(record)
    }

    /// Computes the canonical record hash for `payload` and commits it if eligible.
    pub fn commit_payload(
        &mut self,
        payload: Vec<u8>,
        proof: CommitProof,
    ) -> Result<CommittedRecord, ReplicationError> {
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
        self.commit_record(payload, record_hash, proof)
    }

    /// Transitions an active or traffic-draining writer into [`ReplicaReadiness::Draining`].
    pub fn start_draining(&mut self) -> Result<(), ReplicationError> {
        match self.readiness {
            ReplicaReadiness::ActiveWriter
            | ReplicaReadiness::TrafficDraining
            | ReplicaReadiness::Draining => {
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
        ) && self.in_flight_commits == 0
            && self.watermark.is_fresh()
    }

    /// Completes shutdown once [`Self::can_shutdown_cleanly`] holds.
    pub fn complete_clean_shutdown(&mut self) -> Result<SyncWatermark, ReplicationError> {
        if !self.can_shutdown_cleanly() {
            return Err(ReplicationError::ShutdownNotClean {
                in_flight_commits: self.in_flight_commits,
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
    /// Appends a committed record after validating index >= 1, canonical hash,
    /// conflict freedom, and contiguous hash/epoch chaining when non-empty.
    pub fn append(&mut self, record: CommittedRecord) -> Result<(), ReplicationError> {
        if record.index == 0 {
            return Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 0,
            });
        }
        if let Some(existing) = self.records.get(&record.index) {
            if existing == &record {
                return Ok(());
            }
            return Err(ReplicationError::ConflictingRecord {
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

    /// Compacts away all retained records with an index strictly below `min_retained_index`.
    pub fn trim_before(&mut self, min_retained_index: LogIndex) {
        self.min_retained_index = self.min_retained_index.max(min_retained_index);
        self.records
            .retain(|&index, _| index >= self.min_retained_index);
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

    /// Fetches up to `max_records` records strictly after `watermark`, returning
    /// [`FetchOutcome::SnapshotRequired`] when older records have been compacted away.
    pub fn fetch_outcome_after(&self, watermark: SyncWatermark, max_records: u16) -> FetchOutcome {
        if max_records == 0 {
            return FetchOutcome::Batch(CommittedBatch::empty());
        }
        let Some(start) = watermark.committed_index.checked_add(1) else {
            return FetchOutcome::Batch(CommittedBatch::empty());
        };
        let earliest_available_index = self
            .records
            .keys()
            .next()
            .copied()
            .unwrap_or(self.min_retained_index);
        if start < earliest_available_index
            && watermark.committed_index < self.latest_watermark.committed_index
        {
            return FetchOutcome::SnapshotRequired {
                earliest_available_index,
                latest_watermark: self.latest_watermark,
            };
        }
        FetchOutcome::Batch(self.fetch_after(watermark, max_records))
    }
}

impl ReplicationTransport for InMemoryCommittedLog {
    type Error = ReplicationError;

    fn fetch_after(
        &self,
        watermark: SyncWatermark,
        max_records: u16,
    ) -> Result<FetchOutcome, Self::Error> {
        Ok(self.fetch_outcome_after(watermark, max_records))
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
        actual_count: u16,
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
    /// Attempted to finish an in-flight commit when none were tracked.
    #[error("no in-flight commit to finish")]
    NoInFlightCommit,
    /// Replica readiness state forbids applying incoming batches.
    #[error("replica in readiness state {readiness:?} is not eligible to apply batches")]
    ReplicaNotEligible {
        /// Disallowed readiness state.
        readiness: ReplicaReadiness,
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
    /// Domain apply failed while persisting the batch.
    #[error("domain apply failed: {0}")]
    DomainApply(String),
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
        fail_apply: bool,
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
    }

    fn hash(byte: u8) -> LogHash {
        [byte; 32]
    }

    fn record_at(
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
        record_at(
            1,
            index,
            previous_hash,
            1,
            vec![index as u8],
            CommitProof::from_ack_replicas([2]),
        )
    }

    fn record_with_proof(
        index: LogIndex,
        previous_hash: LogHash,
        proof: CommitProof,
    ) -> CommittedRecord {
        record_at(1, index, previous_hash, 1, vec![index as u8], proof)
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
        let regressed = record_at(
            4,
            2,
            hash(1),
            1,
            vec![2],
            CommitProof::from_ack_replicas([2]),
        );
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
        let r1 = record_at(
            3,
            1,
            [0; 32],
            1,
            vec![1],
            CommitProof::from_ack_replicas([2]),
        );
        let r2 = record_at(
            2,
            2,
            r1.record_hash,
            1,
            vec![2],
            CommitProof::from_ack_replicas([2]),
        );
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
        let at_max_record = record_at(
            1,
            LogIndex::MAX,
            hash(7),
            1,
            vec![1],
            CommitProof::from_ack_replicas([2]),
        );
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
    fn rejects_log_index_overflow_in_active_commit() {
        let at_max = SyncWatermark {
            leader_epoch: 1,
            committed_index: LogIndex::MAX,
            applied_index: LogIndex::MAX,
            last_applied_hash: hash(5),
        };
        let mut active = ActiveReplicatorState::fenced(1, 2, at_max, DurabilityPolicy::LocalOnly)
            .expect("fence");
        assert_eq!(
            active.commit_record(vec![1], hash(9), CommitProof::local_only()),
            Err(ReplicationError::LogIndexOverflow {
                index: LogIndex::MAX,
            })
        );
        assert_eq!(
            active.commit_payload(vec![1], CommitProof::local_only()),
            Err(ReplicationError::LogIndexOverflow {
                index: LogIndex::MAX,
            })
        );
    }

    #[test]
    fn commit_proof_supports_full_u16_replica_ids_and_bitmap_conversion() {
        let proof = CommitProof::from_ack_replicas([2, 64, 1024, u16::MAX]);
        assert_eq!(proof.effective_ack_count(), 4);
        assert_eq!(proof.durable_ack_count, 4);
        assert_eq!(proof.durable_ack_bitmap, 1u64 << 2);
        assert_eq!(proof.effective_ack_count_excluding(1), 4);
        assert_eq!(proof.effective_ack_count_excluding(u16::MAX), 3);

        let from_bitmap = CommitProof::from_ack_bitmap(0b10110);
        assert_eq!(from_bitmap.effective_ack_count(), 3);
        assert_eq!(from_bitmap.ack_replicas, BTreeSet::from([1, 2, 4]));
        assert_eq!(from_bitmap.effective_ack_count_excluding(1), 2);
    }

    #[test]
    fn rejects_self_ack_and_tampered_commit_proof() {
        let self_acked = record_with_proof(1, [0; 32], CommitProof::from_ack_replicas([1]));
        let batch = CommittedBatch {
            records: vec![self_acked],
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
        assert_eq!(
            active.commit_payload(vec![1], CommitProof::from_ack_replicas([1])),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0,
            })
        );

        let mut tampered_proof = CommitProof::from_ack_replicas([2]);
        tampered_proof.durable_ack_count = 5;
        let tampered_batch = CommittedBatch {
            records: vec![record_with_proof(1, [0; 32], tampered_proof.clone())],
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
            active.commit_payload(vec![1], tampered_proof),
            Err(ReplicationError::InvalidCommitProof {
                index: 1,
                declared_count: 5,
                actual_count: 1,
            })
        );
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
        assert_eq!(
            active.commit_record(vec![1], hash(0xBB), CommitProof::from_ack_replicas([2])),
            Err(ReplicationError::RecordHashMismatch {
                index: 1,
                expected,
                actual: hash(0xBB),
            })
        );
    }

    #[test]
    fn rejects_insufficient_durability() {
        let first = record_with_proof(1, [0; 32], CommitProof::local_only());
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
        active.watermark.committed_index = 2;
        active.watermark.applied_index = 1;
        assert_eq!(
            active.commit_payload(vec![1], CommitProof::local_only()),
            Err(ReplicationError::StaleLocalWatermark {
                committed_index: 2,
                applied_index: 1,
            })
        );
        assert_eq!(
            active.commit_record(vec![1], hash(1), CommitProof::local_only()),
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
        let expected_hash = compute_record_hash(1, 1, [0; 32], 1, &[1]);
        assert_eq!(
            active.commit_record(vec![1], expected_hash, CommitProof::local_only()),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0
            })
        );
    }

    #[test]
    fn two_backend_active_commits_only_after_passive_durable_ack() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence active");
        let mut passive_domain = TestDomain::default();
        let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
        let candidate = record(1, [0; 32]);

        passive
            .apply_batch(
                &mut passive_domain,
                &CommittedBatch {
                    records: vec![candidate.clone()],
                },
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("passive durable apply");
        let committed = active
            .commit_payload(candidate.payload, CommitProof::from_ack_replicas([2]))
            .expect("ack after passive durable apply");

        assert_eq!(committed.index, 1);
        assert_eq!(committed.record_hash, candidate.record_hash);
        assert_eq!(active.watermark.committed_index, 1);
        assert_eq!(passive.watermark.committed_index, 1);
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

        assert_eq!(
            active.commit_payload(vec![1], CommitProof::local_only()),
            Err(ReplicationError::InsufficientDurability {
                index: 1,
                required_acks: 1,
                actual_acks: 0
            })
        );
        assert_eq!(active.watermark.committed_index, 0);
    }

    #[test]
    fn active_restart_after_local_append_before_passive_ack_does_not_advance_watermark() {
        let active_before_crash = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence active");
        let recovered = ActiveReplicatorState::fenced(
            1,
            2,
            active_before_crash.watermark,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("restart with newer fence");

        assert_eq!(recovered.watermark.committed_index, 0);
        assert_eq!(recovered.watermark.last_applied_hash, [0; 32]);
    }

    #[test]
    fn draining_active_writer_refuses_new_commits_until_clean() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        assert_eq!(
            active.try_finish_commit(),
            Err(ReplicationError::NoInFlightCommit)
        );
        active.begin_commit().expect("begin commit");
        assert_eq!(active.in_flight_commits(), 1);
        active.start_draining().expect("draining");
        assert_eq!(
            active.commit_payload(vec![1], CommitProof::from_ack_replicas([2])),
            Err(ReplicationError::NotActiveWriter)
        );
        assert!(!active.can_shutdown_cleanly());
        active.try_finish_commit().expect("finish in-flight");
        assert_eq!(
            active.try_finish_commit(),
            Err(ReplicationError::NoInFlightCommit)
        );
        active.finish_commit();
        assert!(active.can_shutdown_cleanly());
        assert_eq!(
            active.complete_clean_shutdown().expect("clean shutdown"),
            SyncWatermark {
                leader_epoch: 1,
                ..SyncWatermark::default()
            }
        );
        assert_eq!(active.readiness, ReplicaReadiness::CleanShutdown);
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
        assert_eq!(active.readiness, ReplicaReadiness::Draining);
        assert!(active.can_shutdown_cleanly());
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
    fn safe_shutdown_refuses_stop_when_gateway_still_targets_draining_backend() {
        let mut active = ActiveReplicatorState::fenced(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("fence");
        let mut traffic = BrokenTrafficDrain;

        assert_eq!(
            active.start_safe_shutdown(
                &mut traffic,
                SafeShutdownPlan::new(1, 2).expect("shutdown plan"),
            ),
            Err(ReplicationError::TrafficStillTargetsDrainingReplica { replica_id: 1 })
        );
        assert_eq!(active.readiness, ReplicaReadiness::TrafficDraining);
        assert!(!active.can_shutdown_cleanly());

        // Transitioning from TrafficDraining into Draining is permitted.
        active
            .start_draining()
            .expect("drain from traffic draining");
        assert_eq!(active.readiness, ReplicaReadiness::Draining);
    }

    #[test]
    fn passive_applies_batch_and_updates_readiness() {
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
        assert_eq!(passive.readiness, ReplicaReadiness::FreshReadReplica);
        assert_eq!(passive.watermark.committed_index, 1);
        assert_eq!(domain.applied_payloads, vec![vec![1]]);
    }

    #[test]
    fn passive_rejects_ineligible_states_and_downgrades_on_apply_errors() {
        let r1 = record(1, [0; 32]);
        let r2 = record(2, r1.record_hash);
        let batch1 = CommittedBatch { records: vec![r1] };
        let batch2 = CommittedBatch { records: vec![r2] };

        for readiness in [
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
        assert_eq!(passive.readiness, ReplicaReadiness::FreshReadReplica);
        domain.fail_apply = true;
        assert!(matches!(
            passive.apply_batch(&mut domain, &batch2, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::DomainApply(_))
        ));
        assert_eq!(passive.readiness, ReplicaReadiness::Stale);

        // Applied watermark mismatch moves replica to OperatorRecoveryRequired.
        domain.fail_apply = false;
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
            passive.readiness,
            ReplicaReadiness::OperatorRecoveryRequired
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
            Ok(FetchOutcome::Batch(CommittedBatch::empty()))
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

        let mut conflicting = record(1, [0; 32]);
        conflicting.payload = vec![99];
        conflicting.record_hash = compute_record_hash(
            conflicting.leader_epoch,
            conflicting.index,
            conflicting.previous_hash,
            conflicting.writer_replica_id,
            &conflicting.payload,
        );
        assert_eq!(
            log.append(conflicting),
            Err(ReplicationError::ConflictingRecord { index: 1 })
        );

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
                earliest_available_index: 5,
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
                &log.fetch_after(first_process_passive.watermark, 1),
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("apply first record");

        let persisted_watermark = first_process_passive.watermark;
        let mut restarted_domain = TestDomain {
            watermark: persisted_watermark,
            applied_payloads: vec![vec![1]],
            ..TestDomain::default()
        };
        let mut restarted_passive = PassiveReplicaState::new(2, persisted_watermark);
        restarted_passive
            .apply_batch(
                &mut restarted_domain,
                &log.fetch_after(restarted_passive.watermark, 16),
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("restart fast-forward");

        assert_eq!(restarted_passive.watermark.committed_index, 3);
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

        let dropped = log.fetch_after(passive.watermark, 1);
        assert_eq!(dropped.records[0].index, 1);

        let reordered = CommittedBatch { records: vec![r2] };
        assert_eq!(
            passive.apply_batch(&mut domain, &reordered, DurabilityPolicy::LocalOnly),
            Err(ReplicationError::IndexGap {
                expected: 1,
                actual: 2
            })
        );
        assert_eq!(passive.watermark.committed_index, 0);

        passive
            .apply_batch(
                &mut domain,
                &log.fetch_after(passive.watermark, 16),
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            )
            .expect("ordered recovery");
        assert_eq!(passive.watermark.committed_index, 3);
        assert_eq!(passive.watermark.last_applied_hash, r3_hash);
    }

    #[test]
    fn classifies_returning_old_leader_suffix_for_quarantine() {
        let domain = TestDomain::default();
        let r3 = record_with_proof(3, hash(2), CommitProof::from_ack_replicas([1]));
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
        let local_r2 = record_with_proof(2, hash(1), CommitProof::local_only());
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
