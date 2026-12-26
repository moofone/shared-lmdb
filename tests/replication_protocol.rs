use std::collections::BTreeSet;

use shared_lmdb::replication::{
    AckAuthenticator, ActiveReplicatorState, ClusterMembership, CommitProof, CommittedBatch,
    CommittedRecord, DurabilityPolicy, FetchOutcome, InMemoryCommittedLog, InMemoryTrafficDrain,
    LeaderEpoch, LogHash, LogIndex, MergeDecision, PassiveReplicaState, PreparedRecord, ReplicaAck,
    ReplicaId, ReplicaReadiness, ReplicatedLmdbDomain, ReplicationError, ReplicationTransport,
    SafeShutdownPlan, SyncWatermark, TrafficDrain, compute_record_hash, validate_committed_batch,
    validate_committed_batch_with_membership,
};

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

fn make_record(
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

fn record(index: LogIndex, previous_hash: LogHash) -> CommittedRecord {
    make_record(1, index, previous_hash, 1, vec![index as u8], [2])
}

fn record_with_acks(
    index: LogIndex,
    previous_hash: LogHash,
    ack_replicas: impl IntoIterator<Item = ReplicaId>,
) -> CommittedRecord {
    make_record(1, index, previous_hash, 1, vec![index as u8], ack_replicas)
}

fn record_with_local_only(index: LogIndex, previous_hash: LogHash) -> CommittedRecord {
    make_record(1, index, previous_hash, 1, vec![index as u8], [])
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
    let zero_epoch = make_record(0, 1, [0; 32], 1, vec![1], [2]);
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
fn rejects_epoch_regression_on_first_record_and_within_batch() {
    let current = SyncWatermark {
        leader_epoch: 5,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: hash(1),
    };
    let regressed = make_record(4, 2, hash(1), 1, vec![2], [2]);
    assert_eq!(
        validate_committed_batch(
            current,
            &CommittedBatch {
                records: vec![regressed],
            },
            DurabilityPolicy::LocalOnly,
        ),
        Err(ReplicationError::LeaderEpochRegression {
            previous: 5,
            actual: 4,
        })
    );

    let r1 = make_record(3, 1, [0; 32], 1, vec![1], [2]);
    let r2 = make_record(2, 2, r1.record_hash, 1, vec![2], [2]);
    assert_eq!(
        validate_committed_batch(
            SyncWatermark::default(),
            &CommittedBatch {
                records: vec![r1, r2],
            },
            DurabilityPolicy::LocalOnly,
        ),
        Err(ReplicationError::LeaderEpochRegression {
            previous: 3,
            actual: 2,
        })
    );
}

#[test]
fn handles_log_index_max_and_rejects_overflow_in_validate_and_active() {
    let before_max = SyncWatermark {
        leader_epoch: 1,
        committed_index: LogIndex::MAX - 1,
        applied_index: LogIndex::MAX - 1,
        last_applied_hash: hash(7),
    };
    let at_max_record = make_record(1, LogIndex::MAX, hash(7), 1, vec![1], [2]);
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

    let mut active =
        ActiveReplicatorState::fenced(1, 2, at_max_wm, DurabilityPolicy::LocalOnly).expect("fence");
    let record_hash = compute_record_hash(2, LogIndex::MAX, at_max_wm.last_applied_hash, 1, &[1]);
    let prepared = PreparedRecord {
        leader_epoch: 2,
        index: LogIndex::MAX,
        previous_hash: at_max_wm.last_applied_hash,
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
        records: vec![CommittedRecord {
            proof: tampered_count.clone(),
            ..self_acked
        }],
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
    let replayed_r2 = CommittedRecord {
        proof: r1.proof.clone(),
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
fn two_phase_prepare_passive_apply_membership_and_stale_downgrade() {
    let membership = ClusterMembership::new([1, 2, 3]).expect("membership");
    let mut active = ActiveReplicatorState::fenced_with_membership(
        1,
        1,
        SyncWatermark::default(),
        DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        membership.clone(),
    )
    .expect("fence active");
    let mut passive_domain = TestDomain::default();
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    assert_eq!(passive.replica_id(), 2);

    let prepared = active
        .prepare_payload(b"tx-payload-1".to_vec())
        .expect("prepare");
    assert_eq!(active.watermark().committed_index, 0);

    // Reject writer outside ClusterMembership before mutating domain.
    let rogue_hash = compute_record_hash(1, 1, [0; 32], 99, b"rogue");
    let rogue = PreparedRecord {
        leader_epoch: 1,
        index: 1,
        previous_hash: [0; 32],
        record_hash: rogue_hash,
        writer_replica_id: 99,
        payload: b"rogue".to_vec(),
    };
    assert_eq!(
        passive.apply_prepared_with_membership(&mut passive_domain, &rogue, &membership),
        Err(ReplicationError::UnknownAckReplica {
            index: 1,
            replica_id: 99,
        })
    );
    assert!(passive_domain.applied_payloads.is_empty());

    let ack = passive
        .apply_prepared_with_membership(&mut passive_domain, &prepared, &membership)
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

    // Promote passive via committed batch then verify apply_prepared downgrades FreshReadReplica -> Stale (P0-2).
    let mut fresh_domain = TestDomain::default();
    let mut fresh_passive = PassiveReplicaState::new(2, SyncWatermark::default());
    fresh_passive
        .apply_batch(
            &mut fresh_domain,
            &CommittedBatch {
                records: vec![committed],
            },
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("apply committed batch");
    assert_eq!(
        fresh_passive.readiness(),
        ReplicaReadiness::FreshReadReplica
    );

    let prepared2 = active
        .prepare_payload(b"tx-payload-2".to_vec())
        .expect("prepare 2");
    fresh_passive
        .apply_prepared_with_membership(&mut fresh_domain, &prepared2, &membership)
        .expect("apply prepared 2");
    assert_eq!(fresh_passive.readiness(), ReplicaReadiness::Stale);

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
fn rejects_record_hash_mismatch_and_insufficient_durability() {
    let mut corrupted = record(1, [0; 32]);
    let expected = corrupted.record_hash;
    corrupted.record_hash = hash(0xAA);
    assert_eq!(
        validate_committed_batch(
            SyncWatermark::default(),
            &CommittedBatch {
                records: vec![corrupted],
            },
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

    let local_only = record_with_local_only(1, [0; 32]);
    assert_eq!(
        validate_committed_batch(
            SyncWatermark::default(),
            &CommittedBatch {
                records: vec![local_only],
            },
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
fn active_writer_requires_new_fence_epoch_fresh_watermark_and_passive_acks() {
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
    assert_eq!(active.watermark().committed_index, 0);
}

#[test]
fn in_flight_commit_guard_decrements_on_panic_unwind() {
    let active =
        ActiveReplicatorState::fenced(1, 1, SyncWatermark::default(), DurabilityPolicy::LocalOnly)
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
fn draining_and_traffic_draining_allow_in_flight_finalize_and_validate_membership() {
    let membership = ClusterMembership::new([1, 2]).expect("membership");
    let mut active = ActiveReplicatorState::fenced_with_membership(
        1,
        1,
        SyncWatermark::default(),
        DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        membership,
    )
    .expect("fence");

    // Replacement replica outside membership rejected before blocking traffic (P2-4).
    let mut traffic = InMemoryTrafficDrain::new(1);
    assert_eq!(
        active.start_safe_shutdown(&mut traffic, SafeShutdownPlan::new(1, 99).expect("plan"),),
        Err(ReplicationError::UnknownAckReplica {
            index: 0,
            replica_id: 99,
        })
    );
    assert_eq!(active.readiness(), ReplicaReadiness::ActiveWriter);
    assert_eq!(traffic.serving_replica_id(), 1);

    // Pre-admitted commit can finalize while TrafficDraining (P2-3).
    let guard = active.begin_commit().expect("begin commit");
    let prepared = active
        .prepare_payload(vec![42])
        .expect("prepare before drain");
    let mut broken = BrokenTrafficDrain;
    assert_eq!(
        active.start_safe_shutdown(&mut broken, SafeShutdownPlan::new(1, 2).expect("plan")),
        Err(ReplicationError::TrafficStillTargetsDrainingReplica { replica_id: 1 })
    );
    assert_eq!(active.readiness(), ReplicaReadiness::TrafficDraining);
    let ack = ReplicaAck::for_prepared(2, &prepared);
    let proof = CommitProof::from_acks(&prepared, &[ack]).expect("proof");
    active
        .finalize_prepared(prepared.clone(), proof)
        .expect("finalize while TrafficDraining");
    assert_eq!(active.watermark().committed_index, 1);

    // Bypassing TrafficDraining directly via start_draining() is forbidden.
    assert_eq!(
        active.start_draining(),
        Err(ReplicationError::CannotDrainReplica {
            readiness: ReplicaReadiness::TrafficDraining,
        })
    );

    // Retry start_safe_shutdown with a healthy gateway advances to Draining.
    active
        .start_safe_shutdown(&mut traffic, SafeShutdownPlan::new(1, 2).expect("plan"))
        .expect("retry succeeds");
    assert_eq!(active.readiness(), ReplicaReadiness::Draining);
    assert_eq!(traffic.serving_replica_id(), 2);
    assert!(!active.can_shutdown_cleanly());
    assert_eq!(
        active.prepare_payload(vec![99]),
        Err(ReplicationError::NotActiveWriter)
    );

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

    // SafeShutdownPlan rejects self-replacement and CleanShutdown cannot drain again.
    assert_eq!(
        SafeShutdownPlan::new(1, 1),
        Err(ReplicationError::InvalidReplacementReplica { replica_id: 1 })
    );
    assert_eq!(
        active.start_safe_shutdown(&mut traffic, SafeShutdownPlan::new(1, 2).expect("plan")),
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
fn passive_applies_batch_downgrades_on_errors_and_honors_operator_recovery() {
    let r1 = record(1, [0; 32]);
    let r2 = record(2, r1.record_hash);
    let r2_hash = r2.record_hash;
    let batch1 = CommittedBatch { records: vec![r1] };
    let batch2 = CommittedBatch { records: vec![r2] };

    let mut domain = TestDomain::default();
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    passive
        .apply_batch(
            &mut domain,
            &batch1,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("apply");
    assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
    assert_eq!(passive.watermark().committed_index, 1);
    assert_eq!(domain.applied_payloads, vec![vec![1]]);
    assert_eq!(domain.sync_count, 1);

    // FreshReadReplica downgrades to Stale on domain apply error.
    domain.fail_apply = true;
    assert!(matches!(
        passive.apply_batch(&mut domain, &batch2, DurabilityPolicy::LocalOnly),
        Err(ReplicationError::DomainApply(_))
    ));
    assert_eq!(passive.readiness(), ReplicaReadiness::Stale);

    // FreshReadReplica advances watermark (since domain apply succeeded) and downgrades to Stale
    // on sync_durable error, matching ReplicatedLmdbStore post-commit reconciliation (P1-6).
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
    assert_eq!(sync_passive.watermark().committed_index, 2);
    assert_eq!(sync_passive.watermark().applied_index, 2);
    assert_eq!(sync_passive.watermark().last_applied_hash, r2_hash);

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
        passive.readiness(),
        ReplicaReadiness::OperatorRecoveryRequired
    );

    // Direct mark_operator_recovery_required (P2-1) blocks apply_batch.
    let mut op_passive = PassiveReplicaState::new(3, SyncWatermark::default());
    op_passive.mark_operator_recovery_required();
    assert_eq!(
        op_passive.readiness(),
        ReplicaReadiness::OperatorRecoveryRequired
    );
    assert_eq!(
        op_passive.apply_batch(
            &mut TestDomain::default(),
            &batch1,
            DurabilityPolicy::LocalOnly
        ),
        Err(ReplicationError::ReplicaNotEligible {
            readiness: ReplicaReadiness::OperatorRecoveryRequired,
        })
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

    assert!(matches!(
        passive.install_snapshot(SyncWatermark {
            leader_epoch: 2,
            committed_index: 5,
            applied_index: 3,
            last_applied_hash: hash(3),
        }),
        Err(ReplicationError::StaleLocalWatermark { .. })
    ));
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
fn in_memory_log_enforces_genesis_merge_trim_epoch_and_byte_budget() {
    let mut log = InMemoryCommittedLog::default();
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

    let r1_superset = record_with_acks(1, [0; 32], [2, 3]);
    log.append(r1_superset).expect("superset merge");
    let fetched_r1 = log.fetch_after(SyncWatermark::default(), 1);
    assert_eq!(
        fetched_r1.records[0].proof.ack_replicas,
        BTreeSet::from([2, 3])
    );
    assert_eq!(fetched_r1.records[0].proof.durable_ack_count, 2);

    let conflicting = make_record(1, 1, [0; 32], 1, vec![99], [2, 3]);
    assert_eq!(
        log.append(conflicting),
        Err(ReplicationError::ConflictingRecord { index: 1 })
    );

    log.append(r2).expect("append 2");
    log.append(r3).expect("append 3");

    // Wrong leader_epoch at matching index/hash rejected as WatermarkDiverged.
    let bad_epoch = SyncWatermark {
        leader_epoch: 9,
        committed_index: 3,
        applied_index: 3,
        last_applied_hash: log.latest_watermark().last_applied_hash,
    };
    assert!(matches!(
        log.try_fetch_outcome_after(bad_epoch, 16),
        Err(ReplicationError::WatermarkDiverged {
            local_index: 3,
            remote_index: 3,
        })
    ));

    // Byte budget caps batch to 1 record when max_bytes is tiny, still allowing progress (P1-G).
    let capped = log
        .try_fetch_outcome_after_with_byte_limit(SyncWatermark::default(), 16, 1)
        .expect("byte-capped fetch");
    match capped {
        FetchOutcome::Batch(b) => assert_eq!(b.records.len(), 1),
        other => panic!("expected Batch, got {other:?}"),
    }

    // Tip hash mismatch rejected.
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

    // Ahead and unfresh watermarks rejected.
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
fn in_memory_log_trim_max_index_and_recovery_schedules() {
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
    log.append(r2.clone()).expect("append 2");
    log.append(r3.clone()).expect("append 3");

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
            local_index: 3,
            remote_index: LogIndex::MAX,
        })
    );

    // Reordered batch rejected cleanly, then recovered from log.
    let mut domain = TestDomain::default();
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    assert_eq!(
        passive.apply_batch(
            &mut domain,
            &CommittedBatch { records: vec![r2] },
            DurabilityPolicy::LocalOnly
        ),
        Err(ReplicationError::IndexGap {
            expected: 1,
            actual: 2
        })
    );
    passive
        .apply_batch(
            &mut domain,
            &log.fetch_after(passive.watermark(), 16),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
        )
        .expect("ordered recovery");
    assert_eq!(passive.watermark().committed_index, 3);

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
    assert_eq!(
        log.fetch_outcome_after(wm3, 16),
        FetchOutcome::Batch(CommittedBatch::empty())
    );
}

#[test]
fn divergence_classification_cases() {
    let domain = TestDomain::default();

    // Quarantine returning old leader's unacked suffix.
    let r3_unacked = record_with_acks(3, hash(2), [1]);
    let local = SyncWatermark {
        leader_epoch: 1,
        committed_index: 3,
        applied_index: 3,
        last_applied_hash: r3_unacked.record_hash,
    };
    let remote = SyncWatermark {
        leader_epoch: 2,
        committed_index: 2,
        applied_index: 2,
        last_applied_hash: hash(2),
    };
    assert_eq!(
        domain
            .classify_divergence(local, remote, &[r3_unacked], &[])
            .expect("classify"),
        MergeDecision::QuarantineUncommittedSuffixThenFastForward {
            quarantine_from_index: 3,
            records_to_apply: 0
        }
    );

    // Clean fast-forward from remote suffix.
    let local1 = SyncWatermark {
        leader_epoch: 1,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: hash(1),
    };
    let r2 = record(2, hash(1));
    let r3 = record(3, r2.record_hash);
    let remote3 = SyncWatermark {
        leader_epoch: 2,
        committed_index: 3,
        applied_index: 3,
        last_applied_hash: r3.record_hash,
    };
    assert_eq!(
        domain
            .classify_divergence(local1, remote3, &[], &[r2.clone(), r3.clone()])
            .expect("classify"),
        MergeDecision::FastForward {
            records_to_apply: 2
        }
    );

    // Same index, different hash => reject diverged committed lineage.
    assert_eq!(
        domain
            .classify_divergence(
                SyncWatermark {
                    leader_epoch: 2,
                    committed_index: 2,
                    applied_index: 2,
                    last_applied_hash: hash(2),
                },
                SyncWatermark {
                    leader_epoch: 2,
                    committed_index: 2,
                    applied_index: 2,
                    last_applied_hash: hash(9),
                },
                &[],
                &[],
            )
            .expect("classify"),
        MergeDecision::RejectDivergedCommittedLineage {
            local_index: 2,
            remote_index: 2
        }
    );

    // Conflicting unacked local suffix => quarantine then fast-forward.
    let local_r2 = record_with_local_only(2, hash(1));
    assert_eq!(
        domain
            .classify_divergence(
                SyncWatermark {
                    leader_epoch: 1,
                    committed_index: 2,
                    applied_index: 2,
                    last_applied_hash: local_r2.record_hash,
                },
                remote3,
                &[local_r2],
                &[r2, r3],
            )
            .expect("classify"),
        MergeDecision::QuarantineUncommittedSuffixThenFastForward {
            quarantine_from_index: 2,
            records_to_apply: 2
        }
    );
}

#[test]
fn passive_install_snapshot_rejects_invalid_genesis_and_epoch_zero_watermarks() {
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    let invalid_cases = [
        (
            SyncWatermark {
                leader_epoch: 2,
                committed_index: 0,
                applied_index: 0,
                last_applied_hash: [0; 32],
            },
            "InvalidLeaderEpoch",
        ),
        (
            SyncWatermark {
                leader_epoch: 0,
                committed_index: 0,
                applied_index: 0,
                last_applied_hash: [1; 32],
            },
            "DomainValidation",
        ),
        (
            SyncWatermark {
                leader_epoch: 0,
                committed_index: 1,
                applied_index: 1,
                last_applied_hash: [1; 32],
            },
            "InvalidLeaderEpoch",
        ),
    ];
    for (bad_wm, label) in invalid_cases {
        let err = passive
            .install_snapshot(bad_wm)
            .expect_err("invalid snapshot watermark must fail closed");
        let matched = match label {
            "InvalidLeaderEpoch" => matches!(err, ReplicationError::InvalidLeaderEpoch { .. }),
            "DomainValidation" => matches!(err, ReplicationError::DomainValidation(_)),
            _ => unreachable!(),
        };
        assert!(matched, "expected {label} for {bad_wm:?}, got {err:?}");
        assert_eq!(passive.watermark(), SyncWatermark::default());
        assert_eq!(passive.readiness(), ReplicaReadiness::NotReady);
    }
}

#[test]
fn passive_apply_prepared_reconciles_watermark_and_downgrades_on_sync_error() {
    let r1 = record(1, [0; 32]);
    let mut domain = TestDomain::default();
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    passive
        .apply_batch(
            &mut domain,
            &CommittedBatch { records: vec![r1] },
            DurabilityPolicy::LocalOnly,
        )
        .expect("promote passive to FreshReadReplica");
    assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);

    let active =
        ActiveReplicatorState::fenced(1, 2, passive.watermark(), DurabilityPolicy::LocalOnly)
            .expect("fence active");
    let prepared2 = active.prepare_payload(vec![2]).expect("prepare 2");
    domain.fail_sync = true;
    assert!(matches!(
        passive.apply_prepared(&mut domain, &prepared2),
        Err(ReplicationError::DomainSync(_))
    ));
    assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
    assert_eq!(passive.watermark().committed_index, 2);
    assert_eq!(passive.watermark().applied_index, 2);
    assert_eq!(passive.watermark().last_applied_hash, prepared2.record_hash);
}

#[test]
fn active_writer_clone_isolates_in_flight_commit_counter() {
    let mut active =
        ActiveReplicatorState::fenced(1, 1, SyncWatermark::default(), DurabilityPolicy::LocalOnly)
            .expect("fence");
    let guard = active.begin_commit().expect("begin commit");
    assert_eq!(active.in_flight_commits(), 1);

    let mut cloned = active.clone();
    assert_eq!(cloned.in_flight_commits(), 0);
    assert_ne!(active, cloned);
    cloned.start_draining().expect("drain clone");
    assert!(cloned.can_shutdown_cleanly());
    cloned.complete_clean_shutdown().expect("shutdown clone");

    // Live writer still tracks its pre-admitted commit guard.
    assert_eq!(active.in_flight_commits(), 1);
    active.start_draining().expect("drain live writer");
    assert!(!active.can_shutdown_cleanly());
    drop(guard);
    assert!(active.can_shutdown_cleanly());
    active.complete_clean_shutdown().expect("shutdown live");
}

#[test]
fn fenced_with_membership_rejects_unsatisfiable_min_acks() {
    let membership = ClusterMembership::new([1, 2]).expect("two-member cluster");
    assert!(matches!(
        ActiveReplicatorState::fenced_with_membership(
            1,
            1,
            SyncWatermark::default(),
            DurabilityPolicy::RequirePassiveAcks { min_acks: 2 },
            membership,
        ),
        Err(ReplicationError::InvalidDurabilityPolicy { .. })
    ));
}

#[test]
fn from_verified_acks_deduplicates_identical_acks_and_rejects_forged_duplicates() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingAuthenticator {
        calls: AtomicUsize,
        valid_tag: Vec<u8>,
    }

    impl AckAuthenticator for CountingAuthenticator {
        type Error = String;

        fn verify_ack(&self, ack: &ReplicaAck) -> Result<(), Self::Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if ack.auth_tag.as_deref() == Some(self.valid_tag.as_slice()) {
                Ok(())
            } else {
                Err("invalid tag".to_string())
            }
        }
    }

    let active = ActiveReplicatorState::fenced(
        1,
        1,
        SyncWatermark::default(),
        DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
    )
    .expect("fence");
    let prepared = active.prepare_payload(b"dup-test".to_vec()).expect("prep");
    let valid_ack = ReplicaAck::for_prepared(2, &prepared).with_auth_tag(b"good".to_vec());
    let forged_ack = ReplicaAck::for_prepared(2, &prepared).with_auth_tag(b"forged".to_vec());

    let auth = CountingAuthenticator {
        calls: AtomicUsize::new(0),
        valid_tag: b"good".to_vec(),
    };
    let proof =
        CommitProof::from_verified_acks(&prepared, &[valid_ack.clone(), valid_ack.clone()], &auth)
            .expect("identical duplicates should succeed");
    assert_eq!(proof.ack_replicas, BTreeSet::from([2]));
    assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

    let err = CommitProof::from_verified_acks(&prepared, &[valid_ack, forged_ack], &auth)
        .expect_err("forged duplicate for same replica must still fail");
    assert!(matches!(
        err,
        ReplicationError::AckAuthenticationFailed {
            replica_id: 2,
            index: 1,
            ..
        }
    ));
}

#[test]
fn fenced_at_genesis_preserves_valid_watermark_and_clean_shutdown() {
    let mut active =
        ActiveReplicatorState::fenced(1, 3, SyncWatermark::default(), DurabilityPolicy::LocalOnly)
            .expect("fence at genesis");
    assert_eq!(active.leader_epoch(), 3);
    assert_eq!(active.watermark(), SyncWatermark::default());

    active.start_draining().expect("drain");
    let shutdown_wm = active
        .complete_clean_shutdown()
        .expect("clean shutdown before first commit");
    assert_eq!(shutdown_wm, SyncWatermark::default());

    // Returned genesis watermark is directly accepted by PassiveReplicaState::install_snapshot
    // and InMemoryCommittedLog::try_fetch_outcome_after.
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    passive
        .install_snapshot(shutdown_wm)
        .expect("genesis shutdown watermark must satisfy watermark invariants");
    let log = InMemoryCommittedLog::default();
    assert_eq!(
        log.try_fetch_outcome_after(shutdown_wm, 8),
        Ok(FetchOutcome::Batch(CommittedBatch::empty()))
    );

    // Invalid genesis watermark with non-zero hash is rejected by both fenced and validate_committed_batch.
    let bad_genesis = SyncWatermark {
        leader_epoch: 0,
        committed_index: 0,
        applied_index: 0,
        last_applied_hash: hash(0xAA),
    };
    assert!(matches!(
        ActiveReplicatorState::fenced(1, 1, bad_genesis, DurabilityPolicy::LocalOnly),
        Err(ReplicationError::DomainValidation(_))
    ));
    let r1 = make_record(1, 1, hash(0xAA), 1, vec![1], []);
    assert!(matches!(
        validate_committed_batch(
            bad_genesis,
            &CommittedBatch { records: vec![r1] },
            DurabilityPolicy::LocalOnly,
        ),
        Err(ReplicationError::DomainValidation(_))
    ));
}

#[test]
fn fetch_watermark_rejects_epoch_zero_after_compaction() {
    let mut log = InMemoryCommittedLog::default();
    let r1 = record(1, [0; 32]);
    let r2 = record(2, r1.record_hash);
    let r3 = record(3, r2.record_hash);
    log.append(r1).unwrap();
    log.append(r2).unwrap();
    log.append(r3).unwrap();
    log.trim_before(4);

    let invalid_non_genesis = SyncWatermark {
        leader_epoch: 0,
        committed_index: 2,
        applied_index: 2,
        last_applied_hash: hash(2),
    };
    assert_eq!(
        log.try_fetch_outcome_after(invalid_non_genesis, 8),
        Err(ReplicationError::WatermarkDiverged {
            local_index: 3,
            remote_index: 2,
        })
    );
}

#[test]
fn start_safe_shutdown_rejects_self_replacement_plan_before_draining() {
    struct SpyTraffic {
        inner: InMemoryTrafficDrain,
        block_calls: usize,
        route_calls: usize,
    }

    impl TrafficDrain for SpyTraffic {
        type Error = ReplicationError;

        fn block_new_requests(&mut self, replica_id: ReplicaId) -> Result<(), Self::Error> {
            self.block_calls += 1;
            self.inner.block_new_requests(replica_id)
        }

        fn route_to_replacement(
            &mut self,
            draining_replica_id: ReplicaId,
            replacement_replica_id: ReplicaId,
        ) -> Result<(), Self::Error> {
            self.route_calls += 1;
            self.inner
                .route_to_replacement(draining_replica_id, replacement_replica_id)
        }

        fn verify_routed_away(
            &self,
            draining_replica_id: ReplicaId,
        ) -> Result<Option<ReplicaId>, Self::Error> {
            self.inner.verify_routed_away(draining_replica_id)
        }
    }

    let mut active =
        ActiveReplicatorState::fenced(1, 1, SyncWatermark::default(), DurabilityPolicy::LocalOnly)
            .expect("fence active");
    let mut traffic = SpyTraffic {
        inner: InMemoryTrafficDrain::new(1),
        block_calls: 0,
        route_calls: 0,
    };
    let plan = SafeShutdownPlan {
        draining_replica_id: 1,
        replacement_replica_id: 1,
    };

    assert_eq!(
        active.start_safe_shutdown(&mut traffic, plan),
        Err(ReplicationError::InvalidReplacementReplica { replica_id: 1 })
    );
    assert_eq!(active.readiness(), ReplicaReadiness::ActiveWriter);
    assert_eq!(traffic.block_calls, 0);
    assert_eq!(traffic.route_calls, 0);
    assert_eq!(traffic.inner.serving_replica_id(), 1);
    assert_eq!(traffic.verify_routed_away(1), Ok(None));
}

#[test]
fn install_snapshot_rejects_same_epoch_conflicting_committed_watermark() {
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    let rec_1a = make_record(2, 1, [0; 32], 1, vec![1], []);
    let wm_1a = SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: rec_1a.record_hash,
    };
    let mut domain = TestDomain::default();
    passive
        .apply_batch(
            &mut domain,
            &CommittedBatch {
                records: vec![rec_1a],
            },
            DurabilityPolicy::LocalOnly,
        )
        .expect("apply record 1a");
    assert_eq!(passive.watermark(), wm_1a);

    let hash_1b = compute_record_hash(2, 1, [0; 32], 1, &[2]);
    assert_ne!(hash_1b, wm_1a.last_applied_hash);
    let snap_1b = SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: hash_1b,
    };

    assert_eq!(
        passive.install_snapshot(snap_1b),
        Err(ReplicationError::ConflictingRecord { index: 1 })
    );
    assert_eq!(passive.watermark(), wm_1a);

    // Re-installing identical watermark succeeds.
    assert_eq!(passive.install_snapshot(wm_1a), Ok(()));
    assert_eq!(passive.watermark(), wm_1a);

    // Higher-epoch snapshot at the same index with a different hash succeeds.
    let snap_e3 = SyncWatermark {
        leader_epoch: 3,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: hash_1b,
    };
    assert_eq!(passive.install_snapshot(snap_e3), Ok(()));
    assert_eq!(passive.watermark(), snap_e3);

    // Same-epoch conflicting snapshot succeeds after mark_diverged.
    let hash_1c = compute_record_hash(3, 1, [0; 32], 1, &[3]);
    let snap_1c = SyncWatermark {
        leader_epoch: 3,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: hash_1c,
    };
    passive.mark_diverged();
    assert_eq!(passive.install_snapshot(snap_1c), Ok(()));
    assert_eq!(passive.watermark(), snap_1c);
}

#[test]
fn mark_diverged_does_not_downgrade_operator_recovery_required() {
    let mut passive = PassiveReplicaState::new(2, SyncWatermark::default());
    passive.mark_operator_recovery_required();
    assert_eq!(
        passive.readiness(),
        ReplicaReadiness::OperatorRecoveryRequired
    );
    passive.mark_diverged();
    assert_eq!(
        passive.readiness(),
        ReplicaReadiness::OperatorRecoveryRequired
    );
}
