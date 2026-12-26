use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;

use shared_lmdb::replication::{
    ClusterMembership, CommitProof, DurabilityPolicy, FetchOutcome, ReplicaReadiness,
    ReplicationError, ReplicationTransport,
};
use shared_lmdb::replication_store::{
    PersistedReadiness, REPL_LOG_DB_NAME, REPL_META_DB_NAME, ReplicatedLmdbStore,
    ReplicationStoreError,
};
use shared_lmdb::{DurabilityMode, LmdbError, MultiDbStoreConfig};
use tempfile::TempDir;

const KV_DB: &str = "kv";
const SNAP_DB: &str = "staging_snapshot";

fn open_store(
    dir: &Path,
    map_size_bytes: usize,
    durability: DurabilityMode,
) -> ReplicatedLmdbStore {
    let mut config = MultiDbStoreConfig::new([KV_DB]).with_durability(durability);
    // Tight budget: max_dbs == user db count proves internal reserved slots cover both repl DBs.
    config.max_dbs = 1;
    config.map_size_bytes = map_size_bytes;
    ReplicatedLmdbStore::open(dir, config, "repl-test").expect("open replicated store")
}

fn open_store_with_snap_db(dir: &Path) -> ReplicatedLmdbStore {
    let mut config =
        MultiDbStoreConfig::new([KV_DB, SNAP_DB]).with_durability(DurabilityMode::NoSync);
    config.max_dbs = 2;
    config.map_size_bytes = 4 * 1024 * 1024;
    ReplicatedLmdbStore::open(dir, config, "repl-snap-test").expect("open replicated store")
}

fn encode_kv_payload(key: &[u8], val: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + key.len() + val.len());
    out.extend_from_slice(&(key.len() as u32).to_le_bytes());
    out.extend_from_slice(key);
    out.extend_from_slice(&(val.len() as u32).to_le_bytes());
    out.extend_from_slice(val);
    out
}

fn decode_kv_payload(payload: &[u8]) -> (&[u8], &[u8]) {
    let klen = u32::from_le_bytes(payload[0..4].try_into().unwrap()) as usize;
    let key = &payload[4..4 + klen];
    let voff = 4 + klen;
    let vlen = u32::from_le_bytes(payload[voff..voff + 4].try_into().unwrap()) as usize;
    let val = &payload[voff + 4..voff + 4 + vlen];
    (key, val)
}

#[test]
fn atomic_rollback_on_domain_error_panic_and_map_full() {
    let dir = TempDir::new().unwrap();
    // Small map size (256 KiB, 16x 16 KiB pages on Apple Silicon) so an oversized value deterministically triggers MDB_MAP_FULL.
    let store = open_store(dir.path(), 256 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .expect("fence active");
    let initial_wm = active.watermark();

    // 1. Domain callback error rolls back domain, log, meta, watermark, and in-flight guard.
    let err = store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)?;
            Err(LmdbError::Validation("simulated domain error".to_string()))
        })
        .expect_err("domain error must abort write");
    assert!(matches!(err, ReplicationStoreError::Lmdb(_)));
    assert_eq!(store.store().read(KV_DB, b"k1").unwrap(), None);
    assert_eq!(store.read_log_record(1).unwrap(), None);
    assert_eq!(store.watermark().unwrap().committed_index, 0);
    assert_eq!(active.watermark(), initial_wm);
    assert_eq!(active.in_flight_commits(), 0);

    // 2. Panic inside domain callback rolls back everything and decrements in-flight guard.
    let panic_res = catch_unwind(AssertUnwindSafe(|| {
        let _ = store.execute_active_write(
            &mut active,
            encode_kv_payload(b"k_panic", b"boom"),
            |txn, p| {
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)?;
                panic!("simulated panic in apply_domain");
            },
        );
    }));
    assert!(panic_res.is_err());
    assert_eq!(store.store().read(KV_DB, b"k_panic").unwrap(), None);
    assert_eq!(store.read_log_record(1).unwrap(), None);
    assert_eq!(store.watermark().unwrap().committed_index, 0);
    assert_eq!(active.watermark(), initial_wm);
    assert_eq!(active.in_flight_commits(), 0);

    // 3. MDB_MAP_FULL rolls back domain + log + meta + active watermark + guard.
    let huge = vec![0xAB_u8; 512 * 1024];
    let map_full_err = store
        .execute_active_write(
            &mut active,
            encode_kv_payload(b"k_huge", &huge),
            |txn, p| {
                txn.put(KV_DB, b"small_before_huge", b"must_rollback")?;
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)
            },
        )
        .expect_err("oversized write must hit MDB_MAP_FULL");
    match map_full_err {
        ReplicationStoreError::Lmdb(e) => assert!(e.is_map_full(), "expected MapFull, got {e:?}"),
        other => panic!("expected Lmdb MapFull error, got {other:?}"),
    }
    assert_eq!(
        store.store().read(KV_DB, b"small_before_huge").unwrap(),
        None
    );
    assert_eq!(store.store().read(KV_DB, b"k_huge").unwrap(), None);
    assert_eq!(store.read_log_record(1).unwrap(), None);
    assert_eq!(store.watermark().unwrap().committed_index, 0);
    assert_eq!(active.watermark(), initial_wm);
    assert_eq!(active.in_flight_commits(), 0);

    // 4. The very next write succeeds cleanly at index 1.
    let rec = store
        .execute_active_write(
            &mut active,
            encode_kv_payload(b"k_ok", b"v_ok"),
            |txn, p| {
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)
            },
        )
        .expect("write after rollbacks must succeed at index 1");
    assert_eq!(rec.index, 1);
    assert_eq!(active.watermark().committed_index, 1);
    assert_eq!(active.in_flight_commits(), 0);
    assert_eq!(
        store.store().read(KV_DB, b"k_ok").unwrap().as_deref(),
        Some(b"v_ok".as_slice())
    );
    assert_eq!(store.read_log_record(1).unwrap().unwrap(), rec);
}

#[test]
fn two_node_require_passive_acks_survives_close_and_reopen() {
    let active_dir = TempDir::new().unwrap();
    let passive_dir = TempDir::new().unwrap();
    let membership = ClusterMembership::new([1, 2]).unwrap();
    let policy = DurabilityPolicy::RequirePassiveAcks { min_acks: 1 };

    let expected_records = {
        let active_store = open_store(active_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let passive_store = open_store(passive_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);

        let mut active = active_store
            .fence_active(1, 1, policy, Some(membership.clone()))
            .expect("fence active");
        let mut passive = passive_store
            .restore_passive_state(2)
            .expect("restore passive");

        // execute_active_write must refuse RequirePassiveAcks.
        let err = active_store
            .execute_active_write(
                &mut active,
                encode_kv_payload(b"bad", b"bad"),
                |_, _| Ok(()),
            )
            .expect_err("LocalOnly shortcut must reject RequirePassiveAcks");
        assert!(matches!(
            err,
            ReplicationStoreError::Replication(ReplicationError::InvalidDurabilityPolicy { .. })
        ));

        let mut committed = Vec::new();
        let mut expected_index = 0_u64;
        for (k, v) in [
            (b"alpha".as_slice(), b"one".as_slice()),
            (b"beta".as_slice(), b"two".as_slice()),
            (b"gamma".as_slice(), b"three".as_slice()),
        ] {
            let prepared = active_store
                .prepare_write(&active, encode_kv_payload(k, v))
                .expect("prepare write");
            let ack = passive_store
                .stage_prepared_atomic(&passive, &prepared, Some(&membership))
                .expect("passive stage-only prepare");
            // Idempotent re-stage returns the same ack without mutating state.
            let ack_again = passive_store
                .stage_prepared_atomic(&passive, &prepared, Some(&membership))
                .expect("idempotent re-stage");
            assert_eq!(ack, ack_again);
            // P0-2: zero dirty reads and watermarks do NOT advance during stage phase.
            assert_eq!(passive_store.read(KV_DB, k).unwrap(), None);
            assert_eq!(
                passive_store.watermark().unwrap().committed_index,
                expected_index
            );
            assert_eq!(passive.watermark().committed_index, expected_index);

            let proof = CommitProof::from_acks(&prepared, &[ack]).expect("build commit proof");

            // Active commits only with passive ack proof.
            let rec = active_store
                .commit_prepared_atomic(&mut active, prepared, proof, |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                })
                .expect("active atomic commit+sync");

            // Passive atomically applies domain + promotes staged proposal into committed log + advances watermark.
            passive_store
                .confirm_staged_committed_atomic(
                    &mut passive,
                    &rec,
                    policy,
                    Some(&membership),
                    |txn, r| {
                        let (pk, pv) = decode_kv_payload(&r.payload);
                        txn.put(KV_DB, pk, pv)
                    },
                )
                .expect("passive atomic confirm+apply");
            expected_index += 1;
            assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
            assert_eq!(passive.watermark().committed_index, expected_index);
            assert_eq!(passive_store.read(KV_DB, k).unwrap().as_deref(), Some(v));

            // Idempotent re-confirm does NOT re-run apply_domain and monotonically merges new ack_replicas.
            let mut rec_with_extra_ack = rec.clone();
            rec_with_extra_ack.proof = CommitProof::from_ack_replicas(
                rec.leader_epoch,
                rec.index,
                rec.record_hash,
                [2, 3],
            );
            let extended_membership = ClusterMembership::new([1, 2, 3]).unwrap();
            passive_store
                .confirm_staged_committed_atomic(
                    &mut passive,
                    &rec_with_extra_ack,
                    policy,
                    Some(&extended_membership),
                    |_, _| panic!("apply_domain must not re-run on idempotent confirm"),
                )
                .expect("idempotent confirm merges acks");
            let stored_passive = passive_store.read_log_record(rec.index).unwrap().unwrap();
            assert_eq!(
                stored_passive.proof.ack_replicas,
                [2, 3].into_iter().collect()
            );
            assert_eq!(stored_passive.proof.durable_ack_count, 2);

            committed.push(rec);
        }

        assert!(passive_store.list_staged_prepared().unwrap().is_empty());
        assert_eq!(
            active_store.watermark().unwrap(),
            passive_store.watermark().unwrap()
        );
        assert_eq!(active.in_flight_commits(), 0);
        committed
    };

    // Reopen both LMDB stores from scratch and verify identical state, logs, and watermarks.
    let active_reopened = open_store(active_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let passive_reopened = open_store(passive_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);

    assert_eq!(
        active_reopened.store().scan(KV_DB).unwrap(),
        passive_reopened.store().scan(KV_DB).unwrap()
    );
    assert_eq!(active_reopened.store().scan(KV_DB).unwrap().len(), 3);
    assert_eq!(
        active_reopened.watermark().unwrap(),
        passive_reopened.watermark().unwrap()
    );
    assert_eq!(active_reopened.watermark().unwrap().committed_index, 3);
    assert_eq!(active_reopened.highest_fenced_epoch().unwrap(), 1);
    for expected in &expected_records {
        assert_eq!(
            active_reopened
                .read_log_record(expected.index)
                .unwrap()
                .as_ref(),
            Some(expected)
        );
        let passive_rec = passive_reopened
            .read_log_record(expected.index)
            .unwrap()
            .unwrap();
        assert_eq!(passive_rec.record_hash, expected.record_hash);
        assert_eq!(passive_rec.payload, expected.payload);
        assert!(
            passive_rec
                .proof
                .ack_replicas
                .is_superset(&expected.proof.ack_replicas)
        );
    }
}

#[test]
fn persistent_fence_survives_reopen_with_zero_committed_records() {
    let dir = TempDir::new().unwrap();
    {
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let active = store
            .fence_active(1, 3, DurabilityPolicy::LocalOnly, None)
            .expect("fence at epoch 3");
        assert_eq!(active.leader_epoch(), 3);
        assert_eq!(store.highest_fenced_epoch().unwrap(), 3);
        assert_eq!(store.watermark().unwrap().committed_index, 0);
    }

    let reopened = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    assert_eq!(reopened.highest_fenced_epoch().unwrap(), 3);
    assert_eq!(reopened.watermark().unwrap().committed_index, 0);

    for stale_epoch in [1, 2, 3] {
        let err = reopened
            .fence_active(1, stale_epoch, DurabilityPolicy::LocalOnly, None)
            .expect_err("re-fencing at equal or lower epoch must fail");
        assert!(matches!(
            err,
            ReplicationStoreError::Replication(ReplicationError::StaleFence {
                current_epoch: 3,
                requested_epoch,
            }) if requested_epoch == stale_epoch
        ));
    }

    let active = reopened
        .fence_active(1, 4, DurabilityPolicy::LocalOnly, None)
        .expect("fencing at epoch 4 must succeed");
    assert_eq!(active.leader_epoch(), 4);
    assert_eq!(reopened.highest_fenced_epoch().unwrap(), 4);
}

#[test]
fn sticky_diverged_and_operator_recovery_persist_across_reopen() {
    // 1. Diverged persists across reopen, blocks reads/writes/fencing, recovers via snapshot.
    let div_dir = TempDir::new().unwrap();
    {
        let store = open_store(div_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = store.restore_passive_state(2).unwrap();
        store.mark_diverged(Some(&mut passive)).unwrap();
        assert_eq!(passive.readiness(), ReplicaReadiness::Diverged);
    }
    {
        let reopened = open_store(div_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        assert_eq!(
            reopened.persisted_readiness().unwrap(),
            PersistedReadiness::Diverged
        );
        let mut passive = reopened.restore_passive_state(2).unwrap();
        assert_eq!(passive.readiness(), ReplicaReadiness::Diverged);
        assert_eq!(
            reopened.effective_passive_readiness(&passive).unwrap(),
            ReplicaReadiness::Diverged
        );
        assert!(matches!(
            reopened.ensure_read_eligible(),
            Err(ReplicationStoreError::Replication(
                ReplicationError::ReplicaNotEligible {
                    readiness: ReplicaReadiness::Diverged
                }
            ))
        ));
        assert!(matches!(
            reopened.read(KV_DB, b"k"),
            Err(ReplicationStoreError::Replication(
                ReplicationError::ReplicaNotEligible {
                    readiness: ReplicaReadiness::Diverged
                }
            ))
        ));
        assert!(matches!(
            reopened.read_transaction(|txn| txn.get(KV_DB, b"k")),
            Err(ReplicationStoreError::Replication(
                ReplicationError::ReplicaNotEligible {
                    readiness: ReplicaReadiness::Diverged
                }
            ))
        ));
        assert!(matches!(
            reopened.fence_active(2, 1, DurabilityPolicy::LocalOnly, None),
            Err(ReplicationStoreError::Replication(
                ReplicationError::ReplicaNotEligible {
                    readiness: ReplicaReadiness::Diverged
                }
            ))
        ));

        // Trusted snapshot install clears Diverged back to Normal on disk and Stale in memory.
        reopened
            .install_snapshot_atomic(
                &mut passive,
                shared_lmdb::replication::SyncWatermark::default(),
                |_| Ok(()),
            )
            .expect("diverged replica may recover via snapshot");
        assert_eq!(
            reopened.persisted_readiness().unwrap(),
            PersistedReadiness::Normal
        );
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
        reopened.ensure_read_eligible().unwrap();
    }

    // 2. OperatorRecoveryRequired persists across reopen, restores onto passive, and blocks even snapshot install.
    let op_dir = TempDir::new().unwrap();
    {
        let store = open_store(op_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = store.restore_passive_state(2).unwrap();
        store
            .mark_operator_recovery_required(Some(&mut passive))
            .unwrap();
        assert_eq!(
            passive.readiness(),
            ReplicaReadiness::OperatorRecoveryRequired
        );
    }
    {
        let reopened = open_store(op_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = reopened.restore_passive_state(2).unwrap();
        assert_eq!(
            passive.readiness(),
            ReplicaReadiness::OperatorRecoveryRequired
        );
        assert_eq!(
            reopened.persisted_readiness().unwrap(),
            PersistedReadiness::OperatorRecoveryRequired
        );
        assert_eq!(
            reopened.effective_passive_readiness(&passive).unwrap(),
            ReplicaReadiness::OperatorRecoveryRequired
        );
        assert!(matches!(
            reopened.ensure_read_eligible(),
            Err(ReplicationStoreError::Replication(
                ReplicationError::ReplicaNotEligible {
                    readiness: ReplicaReadiness::OperatorRecoveryRequired
                }
            ))
        ));
        assert!(matches!(
            reopened.install_snapshot_atomic(
                &mut passive,
                shared_lmdb::replication::SyncWatermark::default(),
                |_| Ok(())
            ),
            Err(ReplicationStoreError::Replication(
                ReplicationError::ReplicaNotEligible {
                    readiness: ReplicaReadiness::OperatorRecoveryRequired
                }
            ))
        ));

        reopened.clear_persisted_readiness().unwrap();
        assert_eq!(
            reopened.persisted_readiness().unwrap(),
            PersistedReadiness::Normal
        );
        reopened.ensure_read_eligible().unwrap();
    }
}

#[test]
fn trim_compaction_snapshot_install_and_catchup_to_tip() {
    let active_dir = TempDir::new().unwrap();
    let passive_dir = TempDir::new().unwrap();

    let active_store = open_store(active_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let passive_store = open_store_with_snap_db(passive_dir.path());

    let mut active = active_store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let mut passive = passive_store.restore_passive_state(2).unwrap();

    // Commit indices 1..=5 on active.
    for i in 1..=5_u64 {
        let key = format!("k{i}");
        let val = format!("v{i}");
        active_store
            .execute_active_write(
                &mut active,
                encode_kv_payload(key.as_bytes(), val.as_bytes()),
                |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                },
            )
            .unwrap();
    }

    // Compact away indices < 4 (deletes 1, 2, 3; retains 4, 5).
    let deleted = active_store.trim_log_before(4).unwrap();
    assert_eq!(deleted, 3);
    assert_eq!(active_store.min_retained_index().unwrap(), 4);
    assert_eq!(active_store.read_log_record(3).unwrap(), None);
    assert!(active_store.read_log_record(4).unwrap().is_some());

    // Lagging passive at index 0 gets SnapshotRequired.
    match active_store.fetch_after(passive.watermark(), 10).unwrap() {
        FetchOutcome::SnapshotRequired {
            earliest_available_index,
            latest_watermark,
        } => {
            assert_eq!(earliest_available_index, 4);
            assert_eq!(latest_watermark.committed_index, 5);
        }
        other => panic!("expected SnapshotRequired, got {other:?}"),
    }

    // Prepare a snapshot at index 3 (before remaining retained records 4, 5)
    // inside passive's staging DB, and install it atomically with install_snapshot_from_db_atomic.
    let rec3_wm = {
        // Build a matching watermark at index 3 from a separate temp store? We can capture
        // the watermark BEFORE trimming, so let's instead commit 6..=7, trim < 6, and use
        // snapshot watermark at index 5!
        active_store.watermark().unwrap()
    };
    let snap_rows = active_store.store().scan(KV_DB).unwrap();
    assert_eq!(snap_rows.len(), 5);

    // Commit indices 6 and 7 on active so passive can catch up after snapshot at index 5.
    for i in 6..=7_u64 {
        let key = format!("k{i}");
        let val = format!("v{i}");
        active_store
            .execute_active_write(
                &mut active,
                encode_kv_payload(key.as_bytes(), val.as_bytes()),
                |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                },
            )
            .unwrap();
    }
    let deleted_more = active_store.trim_log_before(6).unwrap();
    assert_eq!(deleted_more, 2);
    assert_eq!(active_store.min_retained_index().unwrap(), 6);

    // Load snapshot at index 5 into passive's staging DB plus a stale row in KV_DB to verify clear.
    passive_store
        .store()
        .write_transaction(|txn| {
            txn.put(KV_DB, b"stale", b"should_be_cleared")?;
            for (k, v) in &snap_rows {
                txn.put(SNAP_DB, k, v)?;
            }
            Ok(())
        })
        .unwrap();

    passive_store
        .install_snapshot_from_db_atomic(&mut passive, rec3_wm, SNAP_DB, &[KV_DB], |txn, k, v| {
            txn.put(KV_DB, k, v)
        })
        .expect("atomic snapshot install from staging DB");
    assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
    assert_eq!(passive.watermark(), rec3_wm);
    assert_eq!(passive_store.store().read(KV_DB, b"stale").unwrap(), None);
    assert_eq!(passive_store.min_retained_index().unwrap(), 6);

    // Now passive fetches 6..=7 from active and catches up cleanly to FreshReadReplica!
    let batch = match active_store.fetch_after(passive.watermark(), 10).unwrap() {
        FetchOutcome::Batch(batch) => batch,
        other => panic!("expected Batch after snapshot install, got {other:?}"),
    };
    assert_eq!(batch.records.len(), 2);
    assert_eq!(batch.first_index(), Some(6));
    assert_eq!(batch.last_index(), Some(7));

    let applied = passive_store
        .apply_committed_batch_atomic(
            &mut passive,
            &batch,
            DurabilityPolicy::LocalOnly,
            None,
            |txn, records| {
                for rec in records {
                    let (pk, pv) = decode_kv_payload(&rec.payload);
                    txn.put(KV_DB, pk, pv)?;
                }
                Ok(())
            },
        )
        .expect("apply catch-up batch after snapshot");
    assert_eq!(applied.record_count, 2);
    assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
    assert_eq!(passive.watermark(), active_store.watermark().unwrap());
    assert_eq!(
        passive_store.store().scan(KV_DB).unwrap(),
        active_store.store().scan(KV_DB).unwrap()
    );

    // Fetching again returns empty batch.
    match active_store.fetch_after(passive.watermark(), 10).unwrap() {
        FetchOutcome::Batch(empty) => assert!(empty.records.is_empty()),
        other => panic!("expected empty Batch at tip, got {other:?}"),
    }
}

#[test]
fn corrupted_log_record_detected_by_blake3_checksum() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::Sync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    store
        .execute_active_write(&mut active, encode_kv_payload(b"k", b"v"), |txn, p| {
            let (pk, pv) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, pk, pv)
        })
        .unwrap();

    // Flip one byte in __shared_lmdb_repl_log record 1.
    let mut wtxn = store.env().write_txn().unwrap();
    let log_db = store
        .env()
        .open_database::<shared_lmdb::heed::types::Bytes, shared_lmdb::heed::types::Bytes>(
            &wtxn,
            Some(REPL_LOG_DB_NAME),
        )
        .unwrap()
        .unwrap();
    let key = 1_u64.to_be_bytes();
    let mut bytes = log_db.get(&wtxn, &key).unwrap().unwrap().to_vec();
    bytes[10] ^= 0xFF;
    log_db.put(&mut wtxn, &key, &bytes).unwrap();
    wtxn.commit().unwrap();

    // Both direct read and ReplicationTransport must reject the corrupted record.
    let read_err = store.read_log_record(1).unwrap_err();
    assert!(
        read_err.to_string().contains("BLAKE3"),
        "expected BLAKE3 integrity error, got {read_err}"
    );
    let fetch_err = store
        .fetch_after(shared_lmdb::replication::SyncWatermark::default(), 10)
        .unwrap_err();
    assert!(fetch_err.to_string().contains("BLAKE3"));

    // Verify internal meta DB is named as expected and not in user DB namespace.
    let rtxn = store.env().read_txn().unwrap();
    assert!(
        store
            .env()
            .open_database::<shared_lmdb::heed::types::Bytes, shared_lmdb::heed::types::Bytes>(
                &rtxn,
                Some(REPL_META_DB_NAME),
            )
            .unwrap()
            .is_some()
    );
}

#[test]
fn staged_proposal_membership_overwrite_fence_discard_and_snapshot_cleanup() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let membership = ClusterMembership::new([1, 2, 3]).unwrap();
    let mut passive = store.restore_passive_state(2).unwrap();

    // 1. stage_prepared_atomic rejects writer outside ClusterMembership (P1-H).
    let rogue_payload = encode_kv_payload(b"r", b"x");
    let rogue_hash =
        shared_lmdb::replication::compute_record_hash(1, 1, [0; 32], 99, &rogue_payload);
    let rogue = shared_lmdb::replication::PreparedRecord {
        leader_epoch: 1,
        index: 1,
        previous_hash: [0; 32],
        record_hash: rogue_hash,
        writer_replica_id: 99,
        payload: rogue_payload,
    };
    assert!(matches!(
        store.stage_prepared_atomic(&passive, &rogue, Some(&membership)),
        Err(ReplicationStoreError::Replication(
            ReplicationError::UnknownAckReplica {
                index: 1,
                replica_id: 99,
            }
        ))
    ));
    assert!(store.list_staged_prepared().unwrap().is_empty());

    // 2. Stage proposal from leader 1 at epoch 1.
    let p1_payload = encode_kv_payload(b"k1", b"epoch1");
    let p1_hash = shared_lmdb::replication::compute_record_hash(1, 1, [0; 32], 1, &p1_payload);
    let p1 = shared_lmdb::replication::PreparedRecord {
        leader_epoch: 1,
        index: 1,
        previous_hash: [0; 32],
        record_hash: p1_hash,
        writer_replica_id: 1,
        payload: p1_payload,
    };
    store
        .stage_prepared_atomic(&passive, &p1, Some(&membership))
        .expect("stage epoch 1");

    // 3. fence_active fails closed while staged proposal is pending (P0-2).
    assert!(matches!(
        store.fence_active(2, 2, DurabilityPolicy::LocalOnly, None),
        Err(ReplicationStoreError::Replication(
            ReplicationError::PendingStagedProposals { first_index: 1 }
        ))
    ));

    // 4. Equal-epoch conflicting proposal at same index is rejected.
    let conflict_payload = encode_kv_payload(b"k1", b"conflict");
    let conflict_hash =
        shared_lmdb::replication::compute_record_hash(1, 1, [0; 32], 1, &conflict_payload);
    let conflict = shared_lmdb::replication::PreparedRecord {
        leader_epoch: 1,
        index: 1,
        previous_hash: [0; 32],
        record_hash: conflict_hash,
        writer_replica_id: 1,
        payload: conflict_payload,
    };
    assert!(matches!(
        store.stage_prepared_atomic(&passive, &conflict, Some(&membership)),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ConflictingRecord { index: 1 }
        ))
    ));

    // 5. Higher leader_epoch overwrites dead leader's uncommitted staged proposal.
    let p2_payload = encode_kv_payload(b"k1", b"epoch2");
    let p2_hash = shared_lmdb::replication::compute_record_hash(2, 1, [0; 32], 3, &p2_payload);
    let p2 = shared_lmdb::replication::PreparedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: p2_hash,
        writer_replica_id: 3,
        payload: p2_payload,
    };
    store
        .stage_prepared_atomic(&passive, &p2, Some(&membership))
        .expect("epoch 2 overwrites uncommitted epoch 1 staged proposal");
    assert_eq!(store.read_staged_prepared(1).unwrap().as_ref(), Some(&p2));

    // 6. Because P0-2 persists the promised epoch 2 on stage_prepared_atomic, a genesis
    // snapshot at epoch 0 is rejected as LeaderEpochRegression, while a valid snapshot at
    // epoch 2 clears the pending staged proposal at index 1.
    assert!(matches!(
        store.install_snapshot_atomic(
            &mut passive,
            shared_lmdb::replication::SyncWatermark::default(),
            |_| Ok(()),
        ),
        Err(ReplicationStoreError::Replication(
            ReplicationError::LeaderEpochRegression {
                previous: 2,
                actual: 0,
            }
        ))
    ));
    assert_eq!(store.highest_fenced_epoch().unwrap(), 2);
    let snap_wm = shared_lmdb::replication::SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: p2_hash,
    };
    store
        .install_snapshot_atomic(&mut passive, snap_wm, |_| Ok(()))
        .expect("snapshot clears pending staged proposal");
    assert!(store.list_staged_prepared().unwrap().is_empty());

    // 7. Stage epoch 2 at index 2, discard via discard_staged_from, then fence_active at epoch 3 succeeds.
    let p3_payload = encode_kv_payload(b"k2", b"epoch2-discard");
    let p3_hash = shared_lmdb::replication::compute_record_hash(2, 2, p2_hash, 3, &p3_payload);
    let p3 = shared_lmdb::replication::PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: p2_hash,
        record_hash: p3_hash,
        writer_replica_id: 3,
        payload: p3_payload,
    };
    store
        .stage_prepared_atomic(&passive, &p3, Some(&membership))
        .unwrap();
    assert_eq!(store.discard_staged_from(2).unwrap(), 1);
    assert!(store.list_staged_prepared().unwrap().is_empty());
    assert_eq!(store.highest_fenced_epoch().unwrap(), 2);
    let _active = store
        .fence_active(2, 3, DurabilityPolicy::LocalOnly, Some(membership.clone()))
        .expect("fence succeeds after discard");

    // 8. confirm_staged_committed_atomic rejects leader_epoch < highest_fenced_epoch (P1-F).
    let stale_committed = p1.into_committed(CommitProof::from_ack_replicas(1, 1, p1_hash, [2]));
    assert!(matches!(
        store.confirm_staged_committed_atomic(
            &mut passive,
            &stale_committed,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            Some(&membership),
            |_, _| Ok(()),
        ),
        Err(ReplicationStoreError::Replication(
            ReplicationError::LeaderEpochRegression {
                previous: 3,
                actual: 1,
            }
        ))
    ));
}

#[test]
fn trim_log_before_refuses_compaction_on_diverged_and_operator_recovery() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    for i in 1..=3_u64 {
        let key = format!("k{i}");
        let val = format!("v{i}");
        store
            .execute_active_write(
                &mut active,
                encode_kv_payload(key.as_bytes(), val.as_bytes()),
                |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                },
            )
            .unwrap();
    }

    store.mark_diverged(None).unwrap();
    assert!(store.trim_log_before(2).is_err());
    assert!(store.read_log_record(1).unwrap().is_some());

    store.mark_operator_recovery_required(None).unwrap();
    assert!(store.trim_log_before(2).is_err());
    assert!(store.read_log_record(1).unwrap().is_some());

    store.clear_persisted_readiness().unwrap();
    assert_eq!(store.trim_log_before(2).unwrap(), 1);
    assert_eq!(store.read_log_record(1).unwrap(), None);
    assert!(store.read_log_record(2).unwrap().is_some());
}

#[test]
fn fetch_after_with_byte_limit_enforces_budget_and_forward_progress() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let big_val = vec![0x42_u8; 1024];
    for i in 1..=3_u64 {
        let key = format!("k{i}");
        store
            .execute_active_write(
                &mut active,
                encode_kv_payload(key.as_bytes(), &big_val),
                |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                },
            )
            .unwrap();
    }

    let wm0 = shared_lmdb::replication::SyncWatermark::default();
    // Tiny budget still returns 1 record so oversized single entries make forward progress.
    match store.fetch_after_with_byte_limit(wm0, 10, 100).unwrap() {
        FetchOutcome::Batch(b) => assert_eq!(b.records.len(), 1),
        other => panic!("expected Batch, got {other:?}"),
    }
    // Budget fitting 2 records stops before the 3rd.
    match store.fetch_after_with_byte_limit(wm0, 10, 2500).unwrap() {
        FetchOutcome::Batch(b) => {
            assert_eq!(b.records.len(), 2);
            assert_eq!(b.first_index(), Some(1));
            assert_eq!(b.last_index(), Some(2));
        }
        other => panic!("expected Batch, got {other:?}"),
    }
    // Generous budget returns all 3 records.
    match store.fetch_after_with_byte_limit(wm0, 10, 10_000).unwrap() {
        FetchOutcome::Batch(b) => assert_eq!(b.records.len(), 3),
        other => panic!("expected Batch, got {other:?}"),
    }
}

#[test]
fn internal_reserved_dbs_fits_all_four_internal_dbs_with_max_dbs_one() {
    use shared_lmdb::heed::types::Bytes;
    use shared_lmdb::{INTERNAL_RESERVED_DBS, META_DB_NAME};

    assert_eq!(INTERNAL_RESERVED_DBS, 4);

    let dir = TempDir::new().unwrap();
    // Opens KV_DB (1 user DB) plus REPL_META_DB_NAME and REPL_LOG_DB_NAME with max_dbs = 1.
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    // Also create the remaining two reserved internal DBs (schema meta + migration audit)
    // in the same environment to prove all 5 named DBs coexist without MDB_DBS_FULL.
    const AUDIT_DB_NAME: &str = "__shared_lmdb_migration_audit";
    let env = store.env();
    let mut wtxn = env.write_txn().unwrap();
    let schema_meta_db = env
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(META_DB_NAME))
        .expect("create schema meta db within reserved slots");
    let audit_db = env
        .create_database::<Bytes, Bytes>(&mut wtxn, Some(AUDIT_DB_NAME))
        .expect("create migration audit db within reserved slots");
    schema_meta_db.put(&mut wtxn, b"m", b"1").unwrap();
    audit_db.put(&mut wtxn, b"a", b"1").unwrap();
    wtxn.commit().unwrap();

    let rtxn = env.read_txn().unwrap();
    assert_eq!(
        schema_meta_db.get(&rtxn, b"m").unwrap(),
        Some(b"1".as_slice())
    );
    assert_eq!(audit_db.get(&rtxn, b"a").unwrap(), Some(b"1".as_slice()));
    drop(rtxn);
    assert_eq!(store.read(KV_DB, b"k1").unwrap(), Some(b"v1".to_vec()));
    assert!(store.read_log_record(1).unwrap().is_some());
    assert!(
        store
            .env()
            .open_database::<Bytes, Bytes>(
                &store.env().read_txn().unwrap(),
                Some(REPL_META_DB_NAME)
            )
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .env()
            .open_database::<Bytes, Bytes>(&store.env().read_txn().unwrap(), Some(REPL_LOG_DB_NAME))
            .unwrap()
            .is_some()
    );
}

#[test]
fn p0_1_genesis_snapshot_rejects_invalid_epoch_or_hash_without_bricking_store() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    {
        let store = open_store_with_snap_db(&path);
        let _active = store
            .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let mut passive = store.restore_passive_state(2).unwrap();

        let bad_epoch = shared_lmdb::replication::SyncWatermark {
            leader_epoch: 2,
            committed_index: 0,
            applied_index: 0,
            last_applied_hash: [0; 32],
        };
        let bad_hash = shared_lmdb::replication::SyncWatermark {
            leader_epoch: 0,
            committed_index: 0,
            applied_index: 0,
            last_applied_hash: [1; 32],
        };

        assert!(matches!(
            store.install_snapshot_atomic(&mut passive, bad_epoch, |_| Ok(())),
            Err(ReplicationStoreError::Replication(
                ReplicationError::InvalidLeaderEpoch { epoch: 2 }
            ))
        ));
        assert!(matches!(
            store.install_snapshot_atomic(&mut passive, bad_hash, |_| Ok(())),
            Err(ReplicationStoreError::Replication(
                ReplicationError::DomainValidation(_)
            ))
        ));
        assert!(matches!(
            store.install_snapshot_from_db_atomic(
                &mut passive,
                bad_epoch,
                SNAP_DB,
                &[KV_DB],
                |txn, k, v| txn.put(KV_DB, k, v)
            ),
            Err(ReplicationStoreError::Replication(
                ReplicationError::InvalidLeaderEpoch { epoch: 2 }
            ))
        ));
        let meta = store.load_meta().expect("load_meta must remain healthy");
        assert_eq!(meta.highest_fenced_epoch, 2);
        assert_eq!(meta.watermark.committed_index, 0);
    }

    let reopened = open_store_with_snap_db(&path);
    let meta = reopened
        .load_meta()
        .expect("reopen load_meta must not be poisoned");
    assert_eq!(meta.highest_fenced_epoch, 2);
    assert_eq!(meta.watermark.committed_index, 0);
}

#[test]
fn p0_2_stage_persists_promised_epoch_across_discard() {
    use shared_lmdb::replication::{CommittedBatch, PreparedRecord, compute_record_hash};

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let passive = store.restore_passive_state(2).unwrap();

    let payload2 = encode_kv_payload(b"k", b"epoch2");
    let hash2 = compute_record_hash(2, 1, [0; 32], 1, &payload2);
    let prep2 = PreparedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: hash2,
        writer_replica_id: 1,
        payload: payload2,
    };
    store
        .stage_prepared_atomic(&passive, &prep2, None)
        .expect("stage epoch 2");
    assert_eq!(store.highest_fenced_epoch().unwrap(), 2);

    // Discarding the staged entry MUST NOT erase the promised epoch 2.
    assert_eq!(store.discard_staged_from(1).unwrap(), 1);
    assert_eq!(store.highest_fenced_epoch().unwrap(), 2);

    let payload1 = encode_kv_payload(b"k", b"epoch1");
    let hash1 = compute_record_hash(1, 1, [0; 32], 1, &payload1);
    let prep1 = PreparedRecord {
        leader_epoch: 1,
        index: 1,
        previous_hash: [0; 32],
        record_hash: hash1,
        writer_replica_id: 1,
        payload: payload1,
    };
    assert!(matches!(
        store.stage_prepared_atomic(&passive, &prep1, None),
        Err(ReplicationStoreError::Replication(
            ReplicationError::LeaderEpochRegression {
                previous: 2,
                actual: 1,
            }
        ))
    ));

    let mut passive = passive;
    let stale_batch = CommittedBatch {
        records: vec![prep1.into_committed(CommitProof::from_ack_replicas(1, 1, hash1, [2]))],
    };
    assert!(matches!(
        store.apply_committed_batch_atomic(
            &mut passive,
            &stale_batch,
            DurabilityPolicy::LocalOnly,
            None,
            |_, _| Ok(()),
        ),
        Err(ReplicationStoreError::Replication(
            ReplicationError::LeaderEpochRegression {
                previous: 2,
                actual: 1,
            }
        ))
    ));
}

#[test]
fn p1_5_commit_prepared_with_guard_drains_pre_admitted_commit_and_rejects_foreign_guard() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();

    // Foreign guard from a different ActiveReplicatorState instance is rejected.
    let other_active = active.clone();
    let foreign_guard = other_active.begin_commit().unwrap();
    let prep_foreign = store
        .prepare_write(&active, encode_kv_payload(b"bad", b"guard"))
        .unwrap();
    let proof_foreign = CommitProof::local_only(
        prep_foreign.leader_epoch,
        prep_foreign.index,
        prep_foreign.record_hash,
    );
    assert!(matches!(
        store.commit_prepared_with_guard_atomic(
            &mut active,
            foreign_guard,
            prep_foreign,
            proof_foreign,
            |_, _| panic!("domain must not run with foreign guard"),
        ),
        Err(ReplicationStoreError::Replication(
            ReplicationError::NotActiveWriter
        ))
    ));
    assert_eq!(active.watermark().committed_index, 0);

    // Pre-admitted commit finishes cleanly after transitioning into Draining.
    let guard = active.begin_commit().unwrap();
    let prep = store
        .prepare_write(&active, encode_kv_payload(b"drain", b"ok"))
        .unwrap();
    let proof = CommitProof::local_only(prep.leader_epoch, prep.index, prep.record_hash);
    active.start_draining().unwrap();
    assert!(!active.can_shutdown_cleanly());

    let committed = store
        .commit_prepared_with_guard_atomic(&mut active, guard, prep, proof, |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .expect("pre-admitted commit must succeed during draining");
    assert_eq!(committed.index, 1);
    assert!(active.can_shutdown_cleanly());
    active.complete_clean_shutdown().unwrap();
    assert_eq!(
        store.store().read(KV_DB, b"drain").unwrap().as_deref(),
        Some(b"ok".as_slice())
    );
}

#[test]
fn p1_6_confirm_ack_merge_retry_promotes_stale_passive_to_fresh() {
    let active_dir = TempDir::new().unwrap();
    let passive_dir = TempDir::new().unwrap();
    let policy = DurabilityPolicy::RequirePassiveAcks { min_acks: 1 };
    let active_store = open_store(active_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let passive_store = open_store(passive_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);

    let mut active = active_store.fence_active(1, 1, policy, None).unwrap();
    let mut passive = passive_store.restore_passive_state(2).unwrap();

    // Commit record 1 on active using a passive stage ack.
    let prep1 = active_store
        .prepare_write(&active, encode_kv_payload(b"k1", b"v1"))
        .unwrap();
    let ack1 = passive_store
        .stage_prepared_atomic(&passive, &prep1, None)
        .unwrap();
    let proof1 = CommitProof::from_acks(&prep1, &[ack1]).unwrap();
    let rec1 = active_store
        .commit_prepared_atomic(&mut active, prep1, proof1, |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    // Passive applies rec1 and becomes FreshReadReplica.
    passive_store
        .confirm_staged_committed_atomic(&mut passive, &rec1, policy, None, |txn, r| {
            let (k, v) = decode_kv_payload(&r.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);

    // Transition a fresh PassiveReplicaState into Stale at wm1 via install_snapshot
    // while keeping rec1 intact in passive_store's log_db.
    let wm1 = passive.watermark();
    let mut stale_passive = shared_lmdb::replication::PassiveReplicaState::new(2, wm1);
    stale_passive.install_snapshot(wm1).unwrap();
    assert_eq!(stale_passive.readiness(), ReplicaReadiness::Stale);
    assert_eq!(
        stale_passive.watermark(),
        passive_store.watermark().unwrap()
    );

    // Retry confirm with an extra ack replica (needs_sync = true from ack-merge):
    // must STILL promote Stale -> FreshReadReplica without re-running apply_domain.
    let mut rec1_extra_ack = rec1.clone();
    rec1_extra_ack.proof =
        CommitProof::from_ack_replicas(rec1.leader_epoch, rec1.index, rec1.record_hash, [2, 3]);
    passive_store
        .confirm_staged_committed_atomic(
            &mut stale_passive,
            &rec1_extra_ack,
            policy,
            None,
            |_, _| panic!("apply_domain must not re-run during ack-merge retry"),
        )
        .unwrap();
    assert_eq!(
        stale_passive.readiness(),
        ReplicaReadiness::FreshReadReplica
    );
    let persisted = passive_store.read_log_record(1).unwrap().unwrap();
    assert_eq!(persisted.proof.ack_replicas, [2, 3].into_iter().collect());
}

#[test]
fn p2_5_passive_gated_reads_and_repl_meta_tamper_rollback() {
    use shared_lmdb::heed::types::Bytes;

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let mut passive = store.restore_passive_state(2).unwrap();

    // NotReady rejects read_as_passive / read_transaction_as_passive.
    assert!(matches!(
        store.read_as_passive(&passive, KV_DB, b"k"),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::NotReady
            }
        ))
    ));
    assert!(matches!(
        store.read_transaction_as_passive(&passive, |txn| txn.get(KV_DB, b"k")),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::NotReady
            }
        ))
    ));

    // Normal #23 write_txn_for domain write succeeds inside apply_domain.
    let env_ref = store.env();
    let kv_db = {
        let rtxn = env_ref.read_txn().unwrap();
        env_ref
            .open_database::<Bytes, Bytes>(&rtxn, Some(KV_DB))
            .unwrap()
            .unwrap()
    };
    let rec1 = store
        .execute_active_write(&mut active, encode_kv_payload(b"ok", b"yes"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            let wtxn = txn.write_txn_for(env_ref).expect("belongs to env");
            kv_db.put(wtxn, k, v).unwrap();
            Ok(())
        })
        .expect("normal #23 write_txn_for domain write must succeed");
    assert_eq!(rec1.index, 1);
    assert_eq!(
        store.read(KV_DB, b"ok").unwrap().as_deref(),
        Some(b"yes".as_slice())
    );

    // Domain callback mutating __shared_lmdb_repl_meta via write_txn_for MUST roll back!
    let meta_db = {
        let rtxn = env_ref.read_txn().unwrap();
        env_ref
            .open_database::<Bytes, Bytes>(&rtxn, Some(REPL_META_DB_NAME))
            .unwrap()
            .unwrap()
    };
    let tamper_err = store
        .execute_active_write(&mut active, encode_kv_payload(b"bad", b"meta"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)?;
            let wtxn = txn.write_txn_for(env_ref).expect("belongs to env");
            meta_db
                .put(wtxn, b"highest_fenced_epoch", b"corrupt")
                .unwrap();
            Ok(())
        })
        .expect_err("tampering with repl_meta must abort and roll back");
    assert!(matches!(tamper_err, ReplicationStoreError::Lmdb(_)));
    assert_eq!(store.read(KV_DB, b"bad").unwrap(), None);
    assert_eq!(store.highest_fenced_epoch().unwrap(), 1);
    assert_eq!(active.watermark().committed_index, 1);

    // Stale rejects read_as_passive; FreshReadReplica allows read_as_passive.
    let wm1 = store.watermark().unwrap();
    passive.install_snapshot(wm1).unwrap();
    assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
    assert!(matches!(
        store.read_as_passive(&passive, KV_DB, b"ok"),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::Stale
            }
        ))
    ));

    let p_dir = TempDir::new().unwrap();
    let p_store = open_store(p_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut p_state = p_store.restore_passive_state(2).unwrap();
    p_store
        .apply_committed_batch_atomic(
            &mut p_state,
            &shared_lmdb::replication::CommittedBatch {
                records: vec![rec1],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, recs| {
                for r in recs {
                    let (k, v) = decode_kv_payload(&r.payload);
                    txn.put(KV_DB, k, v)?;
                }
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(p_state.readiness(), ReplicaReadiness::FreshReadReplica);
    assert_eq!(
        p_store
            .read_as_passive(&p_state, KV_DB, b"ok")
            .unwrap()
            .as_deref(),
        Some(b"yes".as_slice())
    );
    assert_eq!(
        p_store
            .read_transaction_as_passive(&p_state, |txn| txn.get(KV_DB, b"ok"))
            .unwrap()
            .as_deref(),
        Some(b"yes".as_slice())
    );
}

#[test]
fn p2_6_fence_active_rejects_unsatisfiable_membership_without_persisting() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let membership = ClusterMembership::new([1, 2]).unwrap();
    let err = store
        .fence_active(
            1,
            5,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 2 },
            Some(membership),
        )
        .expect_err("min_acks > passive members must fail");
    assert!(matches!(
        err,
        ReplicationStoreError::Replication(ReplicationError::InvalidDurabilityPolicy { .. })
    ));
    assert_eq!(store.highest_fenced_epoch().unwrap(), 0);
}

#[test]
fn p2_7_snapshot_pre_check_preserves_dest_db_and_missing_head_record_fails_closed() {
    use shared_lmdb::heed::types::Bytes;

    let dir = TempDir::new().unwrap();
    let store = open_store_with_snap_db(dir.path());
    let mut active = store
        .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    store
        .execute_active_write(&mut active, encode_kv_payload(b"k2", b"v2"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    // Pre-check inside install_snapshot_from_db_checked rejects epoch regression BEFORE clearing
    // destination DBs. Use a fresh epoch-0 passive state so dry_run passes and the on-disk LMDB
    // pre_check is what rejects the regressed snapshot.
    let mut passive = shared_lmdb::replication::PassiveReplicaState::new(
        2,
        shared_lmdb::replication::SyncWatermark::default(),
    );
    let regressed_wm = shared_lmdb::replication::SyncWatermark {
        leader_epoch: 1,
        committed_index: 2,
        applied_index: 2,
        last_applied_hash: [0x99; 32],
    };
    assert!(matches!(
        store.install_snapshot_from_db_atomic(
            &mut passive,
            regressed_wm,
            SNAP_DB,
            &[KV_DB],
            |txn, k, v| txn.put(KV_DB, k, v),
        ),
        Err(ReplicationStoreError::Replication(
            ReplicationError::LeaderEpochRegression {
                previous: 2,
                actual: 1,
            }
        ))
    ));
    // Destination DB must remain completely intact!
    assert_eq!(
        store.read(KV_DB, b"k1").unwrap().as_deref(),
        Some(b"v1".as_slice())
    );
    assert_eq!(
        store.read(KV_DB, b"k2").unwrap().as_deref(),
        Some(b"v2".as_slice())
    );

    // Deleting head log record 1 while min_retained_index == 0 must fail as corrupt Validation,
    // not be masked as FetchOutcome::SnapshotRequired.
    let mut wtxn = store.env().write_txn().unwrap();
    let log_db = store
        .env()
        .open_database::<Bytes, Bytes>(&wtxn, Some(REPL_LOG_DB_NAME))
        .unwrap()
        .unwrap();
    assert!(log_db.delete(&mut wtxn, &1_u64.to_be_bytes()).unwrap());
    wtxn.commit().unwrap();

    let err = store
        .fetch_after(shared_lmdb::replication::SyncWatermark::default(), 10)
        .expect_err("missing head log record must fail closed");
    assert!(matches!(
        err,
        ReplicationStoreError::Lmdb(LmdbError::Validation(_))
    ));
    assert!(err.to_string().contains("missing head record"));
}

#[test]
fn snapshot_and_batch_and_confirm_bump_highest_fenced_epoch_and_block_regression() {
    use shared_lmdb::replication::{
        CommittedBatch, PassiveReplicaState, PreparedRecord, SyncWatermark, compute_record_hash,
    };

    // 1. Snapshot install bumps highest_fenced_epoch and blocks stale-epoch higher-index snapshot.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = store.restore_passive_state(2).unwrap();
        let snap5 = SyncWatermark {
            leader_epoch: 5,
            committed_index: 5,
            applied_index: 5,
            last_applied_hash: [0x55; 32],
        };
        store
            .install_snapshot_atomic(&mut passive, snap5, |_| Ok(()))
            .unwrap();
        assert_eq!(store.highest_fenced_epoch().unwrap(), 5);

        let mut cold_passive = PassiveReplicaState::new(2, SyncWatermark::default());
        let stale_snap = SyncWatermark {
            leader_epoch: 2,
            committed_index: 6,
            applied_index: 6,
            last_applied_hash: [0x22; 32],
        };
        assert!(matches!(
            store.install_snapshot_atomic(&mut cold_passive, stale_snap, |_| Ok(())),
            Err(ReplicationStoreError::Replication(
                ReplicationError::LeaderEpochRegression {
                    previous: 5,
                    actual: 2,
                }
            ))
        ));
    }

    // 2. apply_committed_batch_atomic bumps highest_fenced_epoch and blocks stale-epoch snapshot.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = store.restore_passive_state(2).unwrap();
        let payload = encode_kv_payload(b"k1", b"v1");
        let h1 = compute_record_hash(4, 1, [0; 32], 1, &payload);
        let rec1 = PreparedRecord {
            leader_epoch: 4,
            index: 1,
            previous_hash: [0; 32],
            record_hash: h1,
            writer_replica_id: 1,
            payload,
        }
        .into_committed(CommitProof::local_only(4, 1, h1));
        store
            .apply_committed_batch_atomic(
                &mut passive,
                &CommittedBatch {
                    records: vec![rec1],
                },
                DurabilityPolicy::LocalOnly,
                None,
                |txn, recs| {
                    for r in recs {
                        let (k, v) = decode_kv_payload(&r.payload);
                        txn.put(KV_DB, k, v)?;
                    }
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(store.highest_fenced_epoch().unwrap(), 4);

        let mut cold_passive = PassiveReplicaState::new(2, SyncWatermark::default());
        let stale_snap = SyncWatermark {
            leader_epoch: 2,
            committed_index: 5,
            applied_index: 5,
            last_applied_hash: [0x22; 32],
        };
        assert!(matches!(
            store.install_snapshot_atomic(&mut cold_passive, stale_snap, |_| Ok(())),
            Err(ReplicationStoreError::Replication(
                ReplicationError::LeaderEpochRegression {
                    previous: 4,
                    actual: 2,
                }
            ))
        ));
    }
}

#[test]
fn discard_staged_from_prevents_same_epoch_equivocation_and_allows_idempotent_or_higher_epoch() {
    use shared_lmdb::replication::{PreparedRecord, compute_record_hash};

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive = store.restore_passive_state(2).unwrap();

    let payload_a = encode_kv_payload(b"k1", b"val-a");
    let hash_a = compute_record_hash(2, 1, [0; 32], 1, &payload_a);
    let prep_a = PreparedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: hash_a,
        writer_replica_id: 1,
        payload: payload_a,
    };
    let ack_a = store
        .stage_prepared_atomic(&passive, &prep_a, None)
        .expect("stage A");
    assert_eq!(store.discard_staged_from(1).unwrap(), 1);
    assert_eq!(store.highest_fenced_epoch().unwrap(), 2);
    assert!(store.list_staged_prepared().unwrap().is_empty());

    // Conflicting proposal B at the exact same (leader_epoch=2, index=1) MUST fail closed!
    let payload_b = encode_kv_payload(b"k1", b"val-b");
    let hash_b = compute_record_hash(2, 1, [0; 32], 1, &payload_b);
    let prep_b = PreparedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: hash_b,
        writer_replica_id: 1,
        payload: payload_b,
    };
    assert!(matches!(
        store.stage_prepared_atomic(&passive, &prep_b, None),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ConflictingRecord { index: 1 }
        ))
    ));

    // Idempotent retry of the exact same proposal A succeeds.
    let ack_a_retry = store
        .stage_prepared_atomic(&passive, &prep_a, None)
        .expect("idempotent re-stage of A after discard");
    assert_eq!(ack_a_retry, ack_a);
    let rec_a = prep_a
        .clone()
        .into_committed(CommitProof::from_acks(&prep_a, &[ack_a_retry]).unwrap());
    store
        .confirm_staged_committed_atomic(
            &mut passive,
            &rec_a,
            DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
            None,
            |txn, r| {
                let (k, v) = decode_kv_payload(&r.payload);
                txn.put(KV_DB, k, v)
            },
        )
        .expect("confirm A");

    // Stage & discard index 2 at epoch 2, verify strictly higher epoch 3 overwrites cleanly,
    // then discard again and verify fence_active at epoch 4 succeeds.
    let payload_2_e2 = encode_kv_payload(b"k2", b"e2");
    let hash_2_e2 = compute_record_hash(2, 2, hash_a, 1, &payload_2_e2);
    let prep_2_e2 = PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: hash_a,
        record_hash: hash_2_e2,
        writer_replica_id: 1,
        payload: payload_2_e2,
    };
    store
        .stage_prepared_atomic(&passive, &prep_2_e2, None)
        .unwrap();
    assert_eq!(store.discard_staged_from(2).unwrap(), 1);

    // Even re-installing a snapshot at index 1 (epoch 2) preserves the index-2 epoch-2 tombstone.
    let wm1 = store.watermark().unwrap();
    store
        .install_snapshot_atomic(&mut passive, wm1, |txn| txn.put(KV_DB, b"k1", b"val-a"))
        .unwrap();
    let payload_2_conflict = encode_kv_payload(b"k2", b"e2-conflict");
    let hash_2_conflict = compute_record_hash(2, 2, hash_a, 1, &payload_2_conflict);
    let prep_2_conflict = PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: hash_a,
        record_hash: hash_2_conflict,
        writer_replica_id: 1,
        payload: payload_2_conflict,
    };
    assert!(matches!(
        store.stage_prepared_atomic(&passive, &prep_2_conflict, None),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ConflictingRecord { index: 2 }
        ))
    ));

    let payload_2_e3 = encode_kv_payload(b"k2", b"e3");
    let hash_2_e3 = compute_record_hash(3, 2, hash_a, 1, &payload_2_e3);
    let prep_2_e3 = PreparedRecord {
        leader_epoch: 3,
        index: 2,
        previous_hash: hash_a,
        record_hash: hash_2_e3,
        writer_replica_id: 1,
        payload: payload_2_e3,
    };
    store
        .stage_prepared_atomic(&passive, &prep_2_e3, None)
        .expect("higher epoch 3 overwrites discarded epoch 2");
    assert_eq!(store.highest_fenced_epoch().unwrap(), 3);
    assert_eq!(store.discard_staged_from(2).unwrap(), 1);
    store
        .fence_active(2, 4, DurabilityPolicy::LocalOnly, None)
        .expect("fence at epoch 4 succeeds");
}

#[test]
fn fetch_after_fails_closed_on_empty_log_missing_tail_and_orphan_records() {
    use shared_lmdb::heed::types::Bytes;
    use shared_lmdb::replication::{LogIndex, SyncWatermark};

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let mut recs = Vec::new();
    for i in 1..=3_u64 {
        let k = format!("k{i}");
        let v = format!("v{i}");
        let r = store
            .execute_active_write(
                &mut active,
                encode_kv_payload(k.as_bytes(), v.as_bytes()),
                |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                },
            )
            .unwrap();
        recs.push(r);
    }

    let env = store.env();
    let log_db = {
        let rtxn = env.read_txn().unwrap();
        env.open_database::<Bytes, Bytes>(&rtxn, Some(REPL_LOG_DB_NAME))
            .unwrap()
            .unwrap()
    };

    // 1. Orphan record above committed_index (insert raw key 4 copying rec3 bytes; caught by earliest_available_index).
    let rec3_raw = {
        let rtxn = env.read_txn().unwrap();
        log_db
            .get(&rtxn, &3_u64.to_be_bytes())
            .unwrap()
            .unwrap()
            .to_vec()
    };
    {
        let mut wtxn = env.write_txn().unwrap();
        log_db
            .put(&mut wtxn, &4_u64.to_be_bytes(), &rec3_raw)
            .unwrap();
        wtxn.commit().unwrap();
    }
    for max_recs in [0_u16, 10] {
        let err = store
            .fetch_after_with_byte_limit(SyncWatermark::default(), max_recs, 64 * 1024)
            .expect_err("orphan log record above committed_index must fail closed");
        assert!(err.to_string().contains("orphan record"), "got {err}");
    }
    {
        let mut wtxn = env.write_txn().unwrap();
        log_db.delete(&mut wtxn, &4_u64.to_be_bytes()).unwrap();
        wtxn.commit().unwrap();
    }

    // 2. Missing tail record (delete record 3 while committed_index == 3 and 1..=2 remain).
    {
        let mut wtxn = env.write_txn().unwrap();
        log_db.delete(&mut wtxn, &3_u64.to_be_bytes()).unwrap();
        wtxn.commit().unwrap();
    }
    let err_from_0 = store
        .fetch_after(SyncWatermark::default(), 10)
        .expect_err("missing tail record 3 must fail closed from genesis");
    assert!(
        err_from_0.to_string().contains("missing tail record"),
        "got {err_from_0}"
    );
    let wm2 = SyncWatermark {
        leader_epoch: 1,
        committed_index: 2,
        applied_index: 2,
        last_applied_hash: recs[1].record_hash,
    };
    let err_from_2 = store
        .fetch_after(wm2, 10)
        .expect_err("missing tail record 3 must fail closed from wm2");
    assert!(
        err_from_2.to_string().contains("missing tail record"),
        "got {err_from_2}"
    );

    // 3. Completely wiped log_db while min_retained_index == 0 and committed_index == 3.
    {
        let mut wtxn = env.write_txn().unwrap();
        log_db.clear(&mut wtxn).unwrap();
        wtxn.commit().unwrap();
    }
    let wiped_err = store
        .fetch_after(SyncWatermark::default(), 10)
        .expect_err("completely wiped log_db must fail closed");
    assert!(
        wiped_err.to_string().contains("log is empty"),
        "got {wiped_err}"
    );

    // 4. Snapshot at LogIndex::MAX (valid empty log_db with min_retained_index == LogIndex::MAX)
    // must NOT fail as corrupt — fetching from < LogIndex::MAX returns SnapshotRequired.
    let max_dir = TempDir::new().unwrap();
    let max_store = open_store(max_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut max_passive = max_store.restore_passive_state(2).unwrap();
    let wm_max = SyncWatermark {
        leader_epoch: 2,
        committed_index: LogIndex::MAX,
        applied_index: LogIndex::MAX,
        last_applied_hash: [0xEE; 32],
    };
    max_store
        .install_snapshot_atomic(&mut max_passive, wm_max, |_| Ok(()))
        .unwrap();
    let before_max = SyncWatermark {
        leader_epoch: 2,
        committed_index: LogIndex::MAX - 1,
        applied_index: LogIndex::MAX - 1,
        last_applied_hash: [0xDD; 32],
    };
    for cursor_wm in [SyncWatermark::default(), before_max] {
        assert_eq!(
            max_store.fetch_after(cursor_wm, 10).unwrap(),
            FetchOutcome::SnapshotRequired {
                earliest_available_index: LogIndex::MAX,
                latest_watermark: wm_max,
            }
        );
    }
    assert_eq!(
        max_store.fetch_after(wm_max, 10).unwrap(),
        FetchOutcome::Batch(shared_lmdb::replication::CommittedBatch::empty())
    );
}

#[test]
fn snapshot_install_tombstones_pending_staged_entries_and_blocks_equivocation() {
    use shared_lmdb::replication::{
        CommittedBatch, CommittedRecord, PreparedRecord, SyncWatermark, compute_record_hash,
    };

    let dir = TempDir::new().unwrap();
    let store = open_store_with_snap_db(dir.path());
    store
        .store()
        .write_transaction(|txn| txn.put(SNAP_DB, b"snap_k", b"snap_v"))
        .unwrap();

    let mut passive = store.restore_passive_state(2).unwrap();

    // Commit index 1 at epoch 2 so passive watermark is (epoch=2, index=1, h1).
    let h1 = compute_record_hash(2, 1, [0; 32], 1, b"rec1");
    let rec1 = CommittedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: h1,
        writer_replica_id: 1,
        payload: b"rec1".to_vec(),
        proof: CommitProof::local_only(2, 1, h1),
    };
    let wm1 = SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: h1,
    };
    store
        .apply_committed_batch_atomic(
            &mut passive,
            &CommittedBatch {
                records: vec![rec1],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, _| txn.put(KV_DB, b"k1", b"v1"),
        )
        .unwrap();

    // Stage prep_2a = (epoch=2, index=2, h2a) and durably ack it.
    let h2a = compute_record_hash(2, 2, h1, 1, b"payload_2a");
    let prep_2a = PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: h1,
        record_hash: h2a,
        writer_replica_id: 1,
        payload: b"payload_2a".to_vec(),
    };
    store
        .stage_prepared_atomic(&passive, &prep_2a, None)
        .expect("stage prep_2a");

    // Snapshot install at (epoch=2, index=1, h1) MUST tombstone staged:2 as discarded:2=(2, h2a).
    store
        .install_snapshot_atomic(&mut passive, wm1, |txn| txn.put(KV_DB, b"k1", b"snap1"))
        .expect("install snapshot at wm1");
    assert_eq!(store.read_staged_prepared(2).unwrap(), None);

    // Re-staging conflicting prep_2b = (epoch=2, index=2, h2b) MUST fail closed with ConflictingRecord.
    let h2b = compute_record_hash(2, 2, h1, 1, b"payload_2b");
    let prep_2b = PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: h1,
        record_hash: h2b,
        writer_replica_id: 1,
        payload: b"payload_2b".to_vec(),
    };
    let err = store
        .stage_prepared_atomic(&passive, &prep_2b, None)
        .expect_err("snapshot install must preserve same-epoch tombstone for staged:2");
    assert!(
        matches!(
            err,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 2 })
        ),
        "expected ConflictingRecord {{ index: 2 }}, got {err:?}"
    );

    // Same check for install_snapshot_from_db_atomic:
    // Re-stage identical prep_2a (allowed by tombstone), then install_snapshot_from_db_atomic at wm1.
    store
        .stage_prepared_atomic(&passive, &prep_2a, None)
        .expect("re-stage identical prep_2a");
    store
        .install_snapshot_from_db_atomic(&mut passive, wm1, SNAP_DB, &[KV_DB], |txn, k, v| {
            txn.put(KV_DB, k, v)
        })
        .expect("install snapshot from db at wm1");
    assert_eq!(store.read_staged_prepared(2).unwrap(), None);
    let err_db = store
        .stage_prepared_atomic(&passive, &prep_2b, None)
        .expect_err("install_snapshot_from_db_atomic must preserve same-epoch tombstone");
    assert!(
        matches!(
            err_db,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 2 })
        ),
        "expected ConflictingRecord {{ index: 2 }}, got {err_db:?}"
    );

    // Strictly higher epoch (epoch=3, index=2) cleanly supersedes the tombstone.
    let h2_e3 = compute_record_hash(3, 2, h1, 1, b"payload_2_e3");
    let prep_2_e3 = PreparedRecord {
        leader_epoch: 3,
        index: 2,
        previous_hash: h1,
        record_hash: h2_e3,
        writer_replica_id: 1,
        payload: b"payload_2_e3".to_vec(),
    };
    store
        .stage_prepared_atomic(&passive, &prep_2_e3, None)
        .expect("higher epoch must supersede tombstone");
}

#[test]
fn apply_committed_batch_rejects_same_epoch_conflict_against_staged_and_discarded() {
    use shared_lmdb::replication::{
        CommittedBatch, CommittedRecord, PreparedRecord, compute_record_hash,
    };

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive = store.restore_passive_state(2).unwrap();

    // Case 1: Conflicting record against active staged:1 at the same epoch.
    let h1a = compute_record_hash(2, 1, [0; 32], 1, b"prep_a");
    let prep_a = PreparedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: h1a,
        writer_replica_id: 1,
        payload: b"prep_a".to_vec(),
    };
    store
        .stage_prepared_atomic(&passive, &prep_a, None)
        .expect("stage prep_a");

    let h1b = compute_record_hash(2, 1, [0; 32], 1, b"rec_b");
    let rec_b = CommittedRecord {
        leader_epoch: 2,
        index: 1,
        previous_hash: [0; 32],
        record_hash: h1b,
        writer_replica_id: 1,
        payload: b"rec_b".to_vec(),
        proof: CommitProof::local_only(2, 1, h1b),
    };
    let err_staged = store
        .apply_committed_batch_atomic(
            &mut passive,
            &CommittedBatch {
                records: vec![rec_b.clone()],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, _| txn.put(KV_DB, b"k", b"bad"),
        )
        .expect_err("apply_committed_batch must reject same-epoch conflict with staged:1");
    assert!(
        matches!(
            err_staged,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 1 })
        ),
        "expected ConflictingRecord {{ index: 1 }}, got {err_staged:?}"
    );
    assert_eq!(store.read(KV_DB, b"k").unwrap(), None);
    assert_eq!(store.read_staged_prepared(1).unwrap(), Some(prep_a.clone()));
    assert_eq!(store.watermark().unwrap().committed_index, 0);

    // Case 2: Discard staged:1 into discarded:1; conflicting same-epoch batch MUST still fail.
    assert_eq!(store.discard_staged_from(1).unwrap(), 1);
    let err_disc = store
        .apply_committed_batch_atomic(
            &mut passive,
            &CommittedBatch {
                records: vec![rec_b],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, _| txn.put(KV_DB, b"k", b"bad"),
        )
        .expect_err("apply_committed_batch must reject same-epoch conflict with discarded:1");
    assert!(
        matches!(
            err_disc,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 1 })
        ),
        "expected ConflictingRecord {{ index: 1 }}, got {err_disc:?}"
    );
    assert_eq!(store.read(KV_DB, b"k").unwrap(), None);
    assert_eq!(store.watermark().unwrap().committed_index, 0);

    // Case 3: Strictly higher epoch (epoch=3) cleanly supersedes discarded:1.
    let h1_e3 = compute_record_hash(3, 1, [0; 32], 1, b"rec_e3");
    let rec_e3 = CommittedRecord {
        leader_epoch: 3,
        index: 1,
        previous_hash: [0; 32],
        record_hash: h1_e3,
        writer_replica_id: 1,
        payload: b"rec_e3".to_vec(),
        proof: CommitProof::local_only(3, 1, h1_e3),
    };
    store
        .apply_committed_batch_atomic(
            &mut passive,
            &CommittedBatch {
                records: vec![rec_e3],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, _| txn.put(KV_DB, b"k", b"ok_e3"),
        )
        .expect("higher epoch batch must supersede discarded tombstone");
    assert_eq!(
        store.read(KV_DB, b"k").unwrap().as_deref(),
        Some(b"ok_e3".as_slice())
    );
}

#[test]
fn fetch_after_rejects_uncompacted_record_below_min_retained_index() {
    use heed::types::Bytes;
    use shared_lmdb::replication::SyncWatermark;

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();

    for (k, v) in [("a", "1"), ("b", "2"), ("c", "3")] {
        store
            .execute_active_write(
                &mut active,
                encode_kv_payload(k.as_bytes(), v.as_bytes()),
                |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                },
            )
            .unwrap();
    }

    let env = store.env();
    let log_db = {
        let rtxn = env.read_txn().unwrap();
        env.open_database::<Bytes, Bytes>(&rtxn, Some(REPL_LOG_DB_NAME))
            .unwrap()
            .unwrap()
    };
    let rec1_raw = {
        let rtxn = env.read_txn().unwrap();
        log_db
            .get(&rtxn, &1_u64.to_be_bytes())
            .unwrap()
            .unwrap()
            .to_vec()
    };
    assert_eq!(store.trim_log_before(2).unwrap(), 1);
    assert_eq!(store.min_retained_index().unwrap(), 2);

    // Re-insert valid committed record 1 below min_retained_index == 2.
    {
        let mut wtxn = env.write_txn().unwrap();
        log_db
            .put(&mut wtxn, &1_u64.to_be_bytes(), &rec1_raw)
            .unwrap();
        wtxn.commit().unwrap();
    }

    let err = store
        .fetch_after(SyncWatermark::default(), 10)
        .expect_err("uncompacted record below min_retained_index must fail closed");
    assert!(
        err.to_string().contains("min_retained_index"),
        "expected min_retained_index validation error, got {err}"
    );
}

#[test]
fn execute_active_write_rejects_conflicting_staged_and_discarded_same_epoch_and_higher_epoch_supersedes()
 {
    use shared_lmdb::replication::{PreparedRecord, compute_record_hash};

    // Subcase A: staged:1 conflicts at same epoch=2, then epoch=3 supersedes cleanly.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut active = store
            .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let passive = store.restore_passive_state(2).unwrap();

        let other_payload = encode_kv_payload(b"k", b"other");
        let other_hash = compute_record_hash(2, 1, [0; 32], 3, &other_payload);
        let other_prep = PreparedRecord {
            leader_epoch: 2,
            index: 1,
            previous_hash: [0; 32],
            record_hash: other_hash,
            writer_replica_id: 3,
            payload: other_payload,
        };
        store
            .stage_prepared_atomic(&passive, &other_prep, None)
            .unwrap();

        let mine_payload = encode_kv_payload(b"k", b"mine");
        let err = store
            .execute_active_write(&mut active, mine_payload.clone(), |txn, p| {
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)
            })
            .expect_err("active write must reject conflicting same-epoch staged:1");
        assert!(
            matches!(
                err,
                ReplicationStoreError::Replication(ReplicationError::ConflictingRecord {
                    index: 1
                })
            ),
            "expected ConflictingRecord {{ index: 1 }} against staged:1, got {err:?}"
        );
        assert_eq!(store.read(KV_DB, b"k").unwrap(), None);
        assert_eq!(store.read_log_record(1).unwrap(), None);
        assert_eq!(store.watermark().unwrap().committed_index, 0);
        assert_eq!(active.watermark().committed_index, 0);
        assert_eq!(active.in_flight_commits(), 0);

        // Discard staged:1 before fencing higher epoch=3 (fence_active enforces no pending staged).
        assert_eq!(store.discard_staged_from(1).unwrap(), 1);

        // Strictly higher epoch=3 cleanly supersedes uncommitted epoch-2 discarded:1.
        let mut active_e3 = store
            .fence_active(1, 3, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let rec = store
            .execute_active_write(&mut active_e3, mine_payload, |txn, p| {
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)
            })
            .expect("epoch-3 active write must supersede discarded epoch-2 proposal");
        assert_eq!(rec.leader_epoch, 3);
        assert_eq!(rec.index, 1);
        assert_eq!(
            store.read(KV_DB, b"k").unwrap().as_deref(),
            Some(b"mine".as_slice())
        );
    }

    // Subcase B: discarded:1 conflicts at same epoch=2, then epoch=3 supersedes cleanly.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut active = store
            .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let passive = store.restore_passive_state(2).unwrap();

        let other_payload = encode_kv_payload(b"k", b"other");
        let other_hash = compute_record_hash(2, 1, [0; 32], 3, &other_payload);
        let other_prep = PreparedRecord {
            leader_epoch: 2,
            index: 1,
            previous_hash: [0; 32],
            record_hash: other_hash,
            writer_replica_id: 3,
            payload: other_payload,
        };
        store
            .stage_prepared_atomic(&passive, &other_prep, None)
            .unwrap();
        assert_eq!(store.discard_staged_from(1).unwrap(), 1);

        let mine_payload = encode_kv_payload(b"k", b"mine");
        let err = store
            .execute_active_write(&mut active, mine_payload.clone(), |txn, p| {
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)
            })
            .expect_err("active write must reject conflicting same-epoch discarded:1");
        assert!(
            matches!(
                err,
                ReplicationStoreError::Replication(ReplicationError::ConflictingRecord {
                    index: 1
                })
            ),
            "expected ConflictingRecord {{ index: 1 }} against discarded:1, got {err:?}"
        );
        assert_eq!(store.read(KV_DB, b"k").unwrap(), None);
        assert_eq!(store.read_log_record(1).unwrap(), None);
        assert_eq!(store.watermark().unwrap().committed_index, 0);
        assert_eq!(active.watermark().committed_index, 0);
        assert_eq!(active.in_flight_commits(), 0);

        // Strictly higher epoch=3 cleanly supersedes uncommitted epoch-2 discarded:1.
        let mut active_e3 = store
            .fence_active(1, 3, DurabilityPolicy::LocalOnly, None)
            .unwrap();
        let rec = store
            .execute_active_write(&mut active_e3, mine_payload, |txn, p| {
                let (k, v) = decode_kv_payload(&p.payload);
                txn.put(KV_DB, k, v)
            })
            .expect("epoch-3 active write must supersede epoch-2 discarded:1");
        assert_eq!(rec.leader_epoch, 3);
        assert_eq!(rec.index, 1);
        assert_eq!(
            store.read(KV_DB, b"k").unwrap().as_deref(),
            Some(b"mine".as_slice())
        );
    }
}

#[test]
fn fetch_after_rejects_diverged_and_operator_recovery_required() {
    use shared_lmdb::replication::SyncWatermark;

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec = store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    assert_eq!(rec.index, 1);

    let wm0 = SyncWatermark::default();

    store.mark_diverged(None).unwrap();
    for res in [
        store.fetch_after(wm0, 10),
        store.fetch_after_with_byte_limit(wm0, 10, 64 * 1024),
    ] {
        assert!(
            matches!(
                res,
                Err(ReplicationStoreError::Replication(
                    ReplicationError::ReplicaNotEligible {
                        readiness: ReplicaReadiness::Diverged,
                    }
                ))
            ),
            "expected ReplicaNotEligible(Diverged), got {res:?}"
        );
    }

    store.mark_operator_recovery_required(None).unwrap();
    for res in [
        store.fetch_after(wm0, 10),
        store.fetch_after_with_byte_limit(wm0, 10, 64 * 1024),
    ] {
        assert!(
            matches!(
                res,
                Err(ReplicationStoreError::Replication(
                    ReplicationError::ReplicaNotEligible {
                        readiness: ReplicaReadiness::OperatorRecoveryRequired,
                    }
                ))
            ),
            "expected ReplicaNotEligible(OperatorRecoveryRequired), got {res:?}"
        );
    }

    store.clear_persisted_readiness().unwrap();
    match store.fetch_after(wm0, 10).unwrap() {
        FetchOutcome::Batch(batch) => assert_eq!(batch.records, vec![rec]),
        other => panic!("expected Batch after clearing readiness, got {other:?}"),
    }
}

#[test]
fn confirm_staged_does_not_promote_not_ready_or_stale_on_historical_or_superseded_replay() {
    use std::collections::BTreeSet;

    use shared_lmdb::replication::{PreparedRecord, compute_record_hash};

    let policy = DurabilityPolicy::RequirePassiveAcks { min_acks: 1 };
    let membership = ClusterMembership::new([1, 2, 3]).unwrap();

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive = store.restore_passive_state(2).unwrap();

    let payload1 = encode_kv_payload(b"k1", b"v1");
    let h1 = compute_record_hash(1, 1, [0; 32], 1, &payload1);
    let p1 = PreparedRecord {
        leader_epoch: 1,
        index: 1,
        previous_hash: [0; 32],
        record_hash: h1,
        writer_replica_id: 1,
        payload: payload1,
    };
    store
        .stage_prepared_atomic(&passive, &p1, Some(&membership))
        .unwrap();
    let rec1 = p1
        .clone()
        .into_committed(CommitProof::from_ack_replicas(1, 1, h1, [1, 2]));
    store
        .confirm_staged_committed_atomic(
            &mut passive,
            &rec1,
            policy,
            Some(&membership),
            |txn, r| {
                let (k, v) = decode_kv_payload(&r.payload);
                txn.put(KV_DB, k, v)
            },
        )
        .unwrap();

    let payload2 = encode_kv_payload(b"k2", b"v2");
    let h2 = compute_record_hash(1, 2, h1, 1, &payload2);
    let p2 = PreparedRecord {
        leader_epoch: 1,
        index: 2,
        previous_hash: h1,
        record_hash: h2,
        writer_replica_id: 1,
        payload: payload2,
    };
    store
        .stage_prepared_atomic(&passive, &p2, Some(&membership))
        .unwrap();
    let rec2 = p2
        .clone()
        .into_committed(CommitProof::from_ack_replicas(1, 2, h2, [1, 2]));
    store
        .confirm_staged_committed_atomic(
            &mut passive,
            &rec2,
            policy,
            Some(&membership),
            |txn, r| {
                let (k, v) = decode_kv_payload(&r.payload);
                txn.put(KV_DB, k, v)
            },
        )
        .unwrap();

    // Case 1: Replay historical rec1 while passive is NotReady at wm2.
    let mut restored = store.restore_passive_state(2).unwrap();
    assert_eq!(restored.readiness(), ReplicaReadiness::NotReady);
    store
        .confirm_staged_committed_atomic(&mut restored, &rec1, policy, Some(&membership), |_, _| {
            panic!("apply_domain must not run on historical replay")
        })
        .unwrap();
    assert_eq!(restored.readiness(), ReplicaReadiness::NotReady);
    assert!(matches!(
        store.read_as_passive(&restored, KV_DB, b"k1"),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::NotReady,
            }
        ))
    ));

    // Case 3: Confirming tip rec2 at current epoch still promotes NotReady -> FreshReadReplica.
    store
        .confirm_staged_committed_atomic(&mut restored, &rec2, policy, Some(&membership), |_, _| {
            panic!("apply_domain must not run on idempotent tip replay")
        })
        .unwrap();
    assert_eq!(restored.readiness(), ReplicaReadiness::FreshReadReplica);
    assert_eq!(
        store.read_as_passive(&restored, KV_DB, b"k1").unwrap(),
        Some(b"v1".to_vec())
    );

    // Case 2: Superseded-epoch replay after fencing at epoch 3 merges acks without promoting NotReady.
    let dir2 = TempDir::new().unwrap();
    let store2 = open_store(dir2.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive2 = store2.restore_passive_state(2).unwrap();
    store2
        .stage_prepared_atomic(&passive2, &p1, Some(&membership))
        .unwrap();
    store2
        .confirm_staged_committed_atomic(
            &mut passive2,
            &rec1,
            policy,
            Some(&membership),
            |txn, r| {
                let (k, v) = decode_kv_payload(&r.payload);
                txn.put(KV_DB, k, v)
            },
        )
        .unwrap();
    let _active_e3 = store2
        .fence_active(1, 3, DurabilityPolicy::LocalOnly, Some(membership.clone()))
        .unwrap();
    let mut passive_after_fence = store2.restore_passive_state(2).unwrap();
    assert_eq!(passive_after_fence.readiness(), ReplicaReadiness::NotReady);

    let rec1_extra_ack =
        p1.clone()
            .into_committed(CommitProof::from_ack_replicas(1, 1, h1, [1, 2, 3]));
    store2
        .confirm_staged_committed_atomic(
            &mut passive_after_fence,
            &rec1_extra_ack,
            policy,
            Some(&membership),
            |_, _| panic!("apply_domain must not run on superseded-epoch ack merge"),
        )
        .unwrap();
    let stored = store2.read_log_record(1).unwrap().unwrap();
    assert_eq!(stored.proof.ack_replicas, BTreeSet::from([1, 2, 3]));
    assert_eq!(passive_after_fence.readiness(), ReplicaReadiness::NotReady);
    assert!(matches!(
        store2.read_as_passive(&passive_after_fence, KV_DB, b"k1"),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::NotReady,
            }
        ))
    ));
}

#[test]
fn install_snapshot_rejects_conflicting_same_epoch_staged_and_discarded_records() {
    use shared_lmdb::replication::{PreparedRecord, SyncWatermark, compute_record_hash};

    let dir = TempDir::new().unwrap();
    let store = open_store_with_snap_db(dir.path());
    store
        .store()
        .write_transaction(|txn| txn.put(SNAP_DB, b"sk", b"sv"))
        .unwrap();

    let mut active = store
        .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1 = store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    let wm1 = SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: rec1.record_hash,
    };

    let mut passive = store.restore_passive_state(2).unwrap();
    let payload_2a = encode_kv_payload(b"k2", b"v2a");
    let h2a = compute_record_hash(2, 2, rec1.record_hash, 1, &payload_2a);
    let prep_2a = PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: rec1.record_hash,
        record_hash: h2a,
        writer_replica_id: 1,
        payload: payload_2a,
    };
    store
        .stage_prepared_atomic(&passive, &prep_2a, None)
        .unwrap();

    let h2b = compute_record_hash(2, 2, rec1.record_hash, 1, b"conflicting-2b");
    assert_ne!(h2a, h2b);
    let snap_2b = SyncWatermark {
        leader_epoch: 2,
        committed_index: 2,
        applied_index: 2,
        last_applied_hash: h2b,
    };

    // 1. Both snapshot install entrypoints reject conflicting same-epoch staged:2.
    let err1 = store
        .install_snapshot_atomic(&mut passive, snap_2b, |txn| {
            txn.put(KV_DB, b"k2", b"snap2b")
        })
        .expect_err("install_snapshot_atomic must reject conflicting staged:2");
    assert!(
        matches!(
            err1,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 2 })
        ),
        "expected ConflictingRecord {{ index: 2 }}, got {err1:?}"
    );
    let err2 = store
        .install_snapshot_from_db_atomic(&mut passive, snap_2b, SNAP_DB, &[KV_DB], |txn, k, v| {
            txn.put(KV_DB, k, v)
        })
        .expect_err("install_snapshot_from_db_atomic must reject conflicting staged:2");
    assert!(
        matches!(
            err2,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 2 })
        ),
        "expected ConflictingRecord {{ index: 2 }}, got {err2:?}"
    );
    assert_eq!(store.watermark().unwrap(), wm1);
    assert_eq!(store.read_staged_prepared(2).unwrap(), Some(prep_2a));

    // 2. Discarded tombstone at index 2 still rejects conflicting same-epoch snap_2b.
    assert_eq!(store.discard_staged_from(2).unwrap(), 1);
    let err3 = store
        .install_snapshot_atomic(&mut passive, snap_2b, |txn| {
            txn.put(KV_DB, b"k2", b"snap2b")
        })
        .expect_err("install_snapshot_atomic must reject conflicting discarded:2");
    assert!(
        matches!(
            err3,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 2 })
        ),
        "expected ConflictingRecord {{ index: 2 }}, got {err3:?}"
    );
    let err4 = store
        .install_snapshot_from_db_atomic(&mut passive, snap_2b, SNAP_DB, &[KV_DB], |txn, k, v| {
            txn.put(KV_DB, k, v)
        })
        .expect_err("install_snapshot_from_db_atomic must reject conflicting discarded:2");
    assert!(
        matches!(
            err4,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 2 })
        ),
        "expected ConflictingRecord {{ index: 2 }}, got {err4:?}"
    );
    assert_eq!(store.watermark().unwrap(), wm1);

    // 3a. Strictly higher epoch snapshot succeeds.
    let snap_e3 = SyncWatermark {
        leader_epoch: 3,
        committed_index: 2,
        applied_index: 2,
        last_applied_hash: h2b,
    };
    store
        .install_snapshot_atomic(&mut passive, snap_e3, |txn| {
            txn.put(KV_DB, b"k2", b"snap_e3")
        })
        .expect("strictly higher epoch snapshot must succeed");
    assert_eq!(store.watermark().unwrap(), snap_e3);

    // 3b. Divergence recovery still allows same-epoch conflicting snapshot install.
    let dir2 = TempDir::new().unwrap();
    let store2 = open_store(dir2.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active2 = store2
        .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1_2 = store2
        .execute_active_write(&mut active2, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    let mut passive2 = store2.restore_passive_state(2).unwrap();
    let payload_2a_2 = encode_kv_payload(b"k2", b"v2a");
    let h2a_2 = compute_record_hash(2, 2, rec1_2.record_hash, 1, &payload_2a_2);
    let prep_2a_2 = PreparedRecord {
        leader_epoch: 2,
        index: 2,
        previous_hash: rec1_2.record_hash,
        record_hash: h2a_2,
        writer_replica_id: 1,
        payload: payload_2a_2,
    };
    store2
        .stage_prepared_atomic(&passive2, &prep_2a_2, None)
        .unwrap();
    store2.mark_diverged(Some(&mut passive2)).unwrap();
    store2
        .install_snapshot_atomic(&mut passive2, snap_2b, |txn| {
            txn.put(KV_DB, b"k2", b"recovered")
        })
        .expect("divergence recovery snapshot must override same-epoch staged:2");
    assert_eq!(store2.watermark().unwrap(), snap_2b);
}

#[test]
fn confirm_staged_checks_watermark_mismatch_on_idempotent_path() {
    use shared_lmdb::replication::{PassiveReplicaState, SyncWatermark};

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = store
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1 = store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    let _rec2 = store
        .execute_active_write(&mut active, encode_kv_payload(b"k2", b"v2"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    let mut stale_passive = PassiveReplicaState::new(2, SyncWatermark::default());
    let err = store
        .confirm_staged_committed_atomic(
            &mut stale_passive,
            &rec1,
            DurabilityPolicy::LocalOnly,
            None,
            |_, _| Ok(()),
        )
        .expect_err("confirm_staged must reject mismatched passive watermark on None branch");
    assert!(
        matches!(
            err,
            ReplicationStoreError::Replication(ReplicationError::WatermarkDiverged {
                local_index: 2,
                remote_index: 0,
            })
        ),
        "expected WatermarkDiverged(2, 0), got {err:?}"
    );
}

#[test]
fn install_snapshot_rejects_same_epoch_conflicting_committed_watermark() {
    use shared_lmdb::replication::{PassiveReplicaState, SyncWatermark, compute_record_hash};

    let dir = TempDir::new().unwrap();
    let store = open_store_with_snap_db(dir.path());
    store
        .store()
        .write_transaction(|txn| txn.put(SNAP_DB, b"k1", b"snap-v1"))
        .unwrap();

    let mut active = store
        .fence_active(1, 2, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1 = store
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1a"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    let wm_1a = SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: rec1.record_hash,
    };

    let h_1b = compute_record_hash(2, 1, [0; 32], 1, b"conflicting-1b");
    assert_ne!(h_1b, wm_1a.last_applied_hash);
    let snap_1b = SyncWatermark {
        leader_epoch: 2,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: h_1b,
    };

    let mut passive = store.restore_passive_state(2).unwrap();
    let err = store
        .install_snapshot_atomic(&mut passive, snap_1b, |txn| txn.put(KV_DB, b"k1", b"v1b"))
        .expect_err("install_snapshot_atomic must reject conflicting committed watermark");
    assert!(
        matches!(
            err,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 1 })
        ),
        "expected ConflictingRecord {{ index: 1 }}, got {err:?}"
    );
    assert_eq!(store.watermark().unwrap(), wm_1a);

    // Cold passive handle must also be rejected against persisted meta.watermark.
    let mut cold_passive = PassiveReplicaState::new(2, SyncWatermark::default());
    let err_cold = store
        .install_snapshot_atomic(&mut cold_passive, snap_1b, |txn| {
            txn.put(KV_DB, b"k1", b"v1b")
        })
        .expect_err("cold passive must still reject conflicting committed watermark");
    assert!(
        matches!(
            err_cold,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 1 })
        ),
        "expected ConflictingRecord {{ index: 1 }}, got {err_cold:?}"
    );
    assert_eq!(store.watermark().unwrap(), wm_1a);

    let err_from_db = store
        .install_snapshot_from_db_atomic(&mut passive, snap_1b, SNAP_DB, &[KV_DB], |txn, k, v| {
            txn.put(KV_DB, k, v)
        })
        .expect_err("install_snapshot_from_db_atomic must reject conflicting committed watermark");
    assert!(
        matches!(
            err_from_db,
            ReplicationStoreError::Replication(ReplicationError::ConflictingRecord { index: 1 })
        ),
        "expected ConflictingRecord {{ index: 1 }}, got {err_from_db:?}"
    );
    assert_eq!(store.watermark().unwrap(), wm_1a);

    // Re-installing identical H_1A succeeds.
    store
        .install_snapshot_atomic(&mut passive, wm_1a, |txn| txn.put(KV_DB, b"k1", b"v1a"))
        .expect("re-installing identical watermark must succeed");
    assert_eq!(store.watermark().unwrap(), wm_1a);

    // Higher-epoch snapshot at index 1 with H_1B succeeds.
    let snap_e3 = SyncWatermark {
        leader_epoch: 3,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: h_1b,
    };
    store
        .install_snapshot_atomic(&mut passive, snap_e3, |txn| {
            txn.put(KV_DB, b"k1", b"v1b-e3")
        })
        .expect("higher-epoch snapshot at index 1 must succeed");
    assert_eq!(store.watermark().unwrap(), snap_e3);

    // Same-epoch conflicting snapshot succeeds after mark_diverged.
    let h_1c = compute_record_hash(3, 1, [0; 32], 1, b"conflicting-1c");
    let snap_1c = SyncWatermark {
        leader_epoch: 3,
        committed_index: 1,
        applied_index: 1,
        last_applied_hash: h_1c,
    };
    store.mark_diverged(Some(&mut passive)).unwrap();
    store
        .install_snapshot_atomic(&mut passive, snap_1c, |txn| txn.put(KV_DB, b"k1", b"v1c"))
        .expect("diverged replica must allow same-epoch conflicting snapshot");
    assert_eq!(store.watermark().unwrap(), snap_1c);
}

#[test]
fn read_as_passive_rejects_stale_passive_watermark_after_snapshot_install() {
    use shared_lmdb::replication::{CommittedBatch, SyncWatermark};

    let dir_src = TempDir::new().unwrap();
    let src = open_store(dir_src.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = src
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1 = src
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive_a = store.restore_passive_state(2).unwrap();
    store
        .apply_committed_batch_atomic(
            &mut passive_a,
            &CommittedBatch {
                records: vec![rec1.clone()],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, records| {
                for r in records {
                    let (k, v) = decode_kv_payload(&r.payload);
                    txn.put(KV_DB, k, v)?;
                }
                Ok(())
            },
        )
        .expect("apply record 1 with passive_a");
    assert_eq!(passive_a.readiness(), ReplicaReadiness::FreshReadReplica);
    assert_eq!(
        store.read_as_passive(&passive_a, KV_DB, b"k1").unwrap(),
        Some(b"v1".to_vec())
    );

    let mut passive_b = store.restore_passive_state(3).unwrap();
    let wm5 = SyncWatermark {
        leader_epoch: 1,
        committed_index: 5,
        applied_index: 5,
        last_applied_hash: [0x55; 32],
    };
    store
        .install_snapshot_atomic(&mut passive_b, wm5, |txn| {
            txn.put(KV_DB, b"k1", b"unverified-snap-v5")
        })
        .expect("install snapshot wm5 via passive_b");
    assert_eq!(passive_b.readiness(), ReplicaReadiness::Stale);
    assert_eq!(
        store.load_meta().unwrap().readiness,
        PersistedReadiness::Normal
    );

    let err_get = store
        .read_as_passive(&passive_a, KV_DB, b"k1")
        .expect_err("stale FreshReadReplica passive_a must not read wm5 snapshot");
    assert!(
        matches!(
            err_get,
            ReplicationStoreError::Replication(ReplicationError::WatermarkDiverged {
                local_index: 5,
                remote_index: 1,
            })
        ),
        "expected WatermarkDiverged(5, 1), got {err_get:?}"
    );

    let err_txn = store
        .read_transaction_as_passive(&passive_a, |txn| txn.get(KV_DB, b"k1"))
        .expect_err("stale FreshReadReplica passive_a must not run read txn on wm5 snapshot");
    assert!(
        matches!(
            err_txn,
            ReplicationStoreError::Replication(ReplicationError::WatermarkDiverged {
                local_index: 5,
                remote_index: 1,
            })
        ),
        "expected WatermarkDiverged(5, 1), got {err_txn:?}"
    );
}

#[test]
fn fresh_read_replica_downgrades_to_stale_on_post_validation_apply_failure() {
    use shared_lmdb::replication::{CommittedBatch, SyncWatermark};

    let src_dir = TempDir::new().unwrap();
    let src = open_store(src_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = src
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1 = src
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    let rec2 = src
        .execute_active_write(&mut active, encode_kv_payload(b"k2", b"v2"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();
    let rec3 = src
        .execute_active_write(&mut active, encode_kv_payload(b"k3", b"v3"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    let helper_make_fresh = |store: &ReplicatedLmdbStore| {
        let mut passive = store.restore_passive_state(2).unwrap();
        store
            .apply_committed_batch_atomic(
                &mut passive,
                &CommittedBatch {
                    records: vec![rec1.clone()],
                },
                DurabilityPolicy::LocalOnly,
                None,
                |txn, records| {
                    for r in records {
                        let (k, v) = decode_kv_payload(&r.payload);
                        txn.put(KV_DB, k, v)?;
                    }
                    Ok(())
                },
            )
            .expect("apply rec1 to reach FreshReadReplica");
        assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
        passive
    };

    // 1. Pre-check failure (invalid proof) leaves FreshReadReplica intact.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = helper_make_fresh(&store);
        let wm1 = passive.watermark();
        let mut bad_rec2 = rec2.clone();
        bad_rec2.proof.ack_replicas.clear();
        let err = store
            .apply_committed_batch_atomic(
                &mut passive,
                &CommittedBatch {
                    records: vec![bad_rec2],
                },
                DurabilityPolicy::RequirePassiveAcks { min_acks: 1 },
                None,
                |_, _| Ok(()),
            )
            .expect_err("invalid proof must fail pre-check");
        assert!(matches!(err, ReplicationStoreError::Replication(_)));
        assert_eq!(passive.readiness(), ReplicaReadiness::FreshReadReplica);
        assert_eq!(passive.watermark(), wm1);
        assert_eq!(
            store.read_as_passive(&passive, KV_DB, b"k1").unwrap(),
            Some(b"v1".to_vec())
        );
    }

    // 2. apply_committed_batch_atomic post-validation failure downgrades to Stale.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = helper_make_fresh(&store);
        let wm1 = passive.watermark();
        let err = store
            .apply_committed_batch_atomic(
                &mut passive,
                &CommittedBatch {
                    records: vec![rec2.clone()],
                },
                DurabilityPolicy::LocalOnly,
                None,
                |_, _| Err(LmdbError::Validation("batch domain failure".to_string())),
            )
            .expect_err("batch domain error must fail");
        assert!(matches!(err, ReplicationStoreError::Lmdb(_)));
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
        assert_eq!(passive.watermark(), wm1);
        let read_err = store
            .read_as_passive(&passive, KV_DB, b"k1")
            .expect_err("downgraded Stale replica must reject reads");
        assert!(matches!(
            read_err,
            ReplicationStoreError::Replication(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::Stale
            })
        ));
    }

    // 3. confirm_staged_committed_atomic post-validation failure downgrades to Stale.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = helper_make_fresh(&store);
        let wm1 = passive.watermark();
        let prepared = shared_lmdb::replication::PreparedRecord {
            leader_epoch: rec2.leader_epoch,
            index: rec2.index,
            previous_hash: rec2.previous_hash,
            record_hash: rec2.record_hash,
            writer_replica_id: rec2.writer_replica_id,
            payload: rec2.payload.clone(),
        };
        store
            .stage_prepared_atomic(&passive, &prepared, None)
            .expect("stage rec2");
        let err = store
            .confirm_staged_committed_atomic(
                &mut passive,
                &rec2,
                DurabilityPolicy::LocalOnly,
                None,
                |_, _| Err(LmdbError::Validation("confirm domain failure".to_string())),
            )
            .expect_err("confirm domain error must fail");
        assert!(matches!(err, ReplicationStoreError::Lmdb(_)));
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
        assert_eq!(passive.watermark(), wm1);
        let read_err = store
            .read_as_passive(&passive, KV_DB, b"k1")
            .expect_err("downgraded Stale replica must reject reads");
        assert!(matches!(
            read_err,
            ReplicationStoreError::Replication(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::Stale
            })
        ));
    }

    // 4. install_snapshot_atomic post-validation failure downgrades to Stale.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = helper_make_fresh(&store);
        let wm1 = passive.watermark();
        let snap_wm = SyncWatermark {
            leader_epoch: rec3.leader_epoch,
            committed_index: rec3.index,
            applied_index: rec3.index,
            last_applied_hash: rec3.record_hash,
        };
        let err = store
            .install_snapshot_atomic(&mut passive, snap_wm, |_| {
                Err(LmdbError::Validation("snapshot domain failure".to_string()))
            })
            .expect_err("snapshot domain error must fail");
        assert!(matches!(err, ReplicationStoreError::Lmdb(_)));
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
        assert_eq!(passive.watermark(), wm1);
        let read_err = store
            .read_as_passive(&passive, KV_DB, b"k1")
            .expect_err("downgraded Stale replica must reject reads");
        assert!(matches!(
            read_err,
            ReplicationStoreError::Replication(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::Stale
            })
        ));
    }

    // 5. install_snapshot_from_db_atomic post-validation failure downgrades to Stale.
    {
        let dir = TempDir::new().unwrap();
        let store = open_store_with_snap_db(dir.path());
        let mut passive = helper_make_fresh(&store);
        let wm1 = passive.watermark();
        store
            .store()
            .write_transaction(|txn| txn.put(SNAP_DB, b"sk1", b"sv1"))
            .unwrap();
        let snap_wm = SyncWatermark {
            leader_epoch: rec3.leader_epoch,
            committed_index: rec3.index,
            applied_index: rec3.index,
            last_applied_hash: rec3.record_hash,
        };
        let err = store
            .install_snapshot_from_db_atomic(&mut passive, snap_wm, SNAP_DB, &[KV_DB], |_, _, _| {
                Err(LmdbError::Validation(
                    "snapshot-from-db apply_row failure".to_string(),
                ))
            })
            .expect_err("snapshot-from-db apply_row error must fail");
        assert!(matches!(err, ReplicationStoreError::Lmdb(_)));
        assert_eq!(passive.readiness(), ReplicaReadiness::Stale);
        assert_eq!(passive.watermark(), wm1);
        let read_err = store
            .read_as_passive(&passive, KV_DB, b"k1")
            .expect_err("downgraded Stale replica must reject reads");
        assert!(matches!(
            read_err,
            ReplicationStoreError::Replication(ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::Stale
            })
        ));
    }
}

#[test]
fn mark_diverged_rejects_operator_recovery_required() {
    use shared_lmdb::replication::SyncWatermark;

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive = store.restore_passive_state(2).unwrap();

    store
        .mark_operator_recovery_required(Some(&mut passive))
        .expect("mark operator recovery required");
    assert_eq!(
        store.persisted_readiness().unwrap(),
        PersistedReadiness::OperatorRecoveryRequired
    );
    assert_eq!(
        passive.readiness(),
        ReplicaReadiness::OperatorRecoveryRequired
    );

    let err = store
        .mark_diverged(Some(&mut passive))
        .expect_err("mark_diverged must not downgrade OperatorRecoveryRequired");
    assert!(matches!(err, LmdbError::Validation(_)));
    assert_eq!(
        store.persisted_readiness().unwrap(),
        PersistedReadiness::OperatorRecoveryRequired
    );
    assert_eq!(
        passive.readiness(),
        ReplicaReadiness::OperatorRecoveryRequired
    );

    let snap_wm = SyncWatermark {
        leader_epoch: 1,
        committed_index: 5,
        applied_index: 5,
        last_applied_hash: [0x44; 32],
    };
    let snap_err = store
        .install_snapshot_atomic(&mut passive, snap_wm, |txn| txn.put(KV_DB, b"k", b"v"))
        .expect_err("snapshot install must still be blocked by OperatorRecoveryRequired");
    assert!(matches!(
        snap_err,
        ReplicationStoreError::Replication(ReplicationError::ReplicaNotEligible {
            readiness: ReplicaReadiness::OperatorRecoveryRequired
        })
    ));
}

#[test]
fn effective_passive_readiness_returns_stale_on_watermark_mismatch() {
    use shared_lmdb::replication::{CommittedBatch, SyncWatermark};

    let dir_src = TempDir::new().unwrap();
    let src = open_store(dir_src.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut active = src
        .fence_active(1, 1, DurabilityPolicy::LocalOnly, None)
        .unwrap();
    let rec1 = src
        .execute_active_write(&mut active, encode_kv_payload(b"k1", b"v1"), |txn, p| {
            let (k, v) = decode_kv_payload(&p.payload);
            txn.put(KV_DB, k, v)
        })
        .unwrap();

    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive_a = store.restore_passive_state(2).unwrap();
    store
        .apply_committed_batch_atomic(
            &mut passive_a,
            &CommittedBatch {
                records: vec![rec1],
            },
            DurabilityPolicy::LocalOnly,
            None,
            |txn, records| {
                for r in records {
                    let (k, v) = decode_kv_payload(&r.payload);
                    txn.put(KV_DB, k, v)?;
                }
                Ok(())
            },
        )
        .expect("apply record 1 with passive_a");
    assert_eq!(
        store.effective_passive_readiness(&passive_a).unwrap(),
        ReplicaReadiness::FreshReadReplica
    );

    let mut passive_b = store.restore_passive_state(3).unwrap();
    let wm5 = SyncWatermark {
        leader_epoch: 1,
        committed_index: 5,
        applied_index: 5,
        last_applied_hash: [0x55; 32],
    };
    store
        .install_snapshot_atomic(&mut passive_b, wm5, |txn| txn.put(KV_DB, b"k1", b"v5"))
        .expect("install snapshot wm5 via passive_b");

    assert_eq!(
        store.effective_passive_readiness(&passive_a).unwrap(),
        ReplicaReadiness::Stale
    );
}

#[test]
fn in_memory_operator_recovery_required_takes_precedence_over_persisted_diverged() {
    let dir = TempDir::new().unwrap();
    let store = open_store(dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
    let mut passive = store.restore_passive_state(2).unwrap();

    store.mark_diverged(None).expect("mark store diverged");
    passive.mark_operator_recovery_required();

    assert_eq!(
        store.effective_passive_readiness(&passive).unwrap(),
        ReplicaReadiness::OperatorRecoveryRequired
    );
    assert!(matches!(
        store.read_as_passive(&passive, KV_DB, b"k"),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::OperatorRecoveryRequired
            }
        ))
    ));
    assert!(matches!(
        store.read_transaction_as_passive(&passive, |txn| txn.get(KV_DB, b"k")),
        Err(ReplicationStoreError::Replication(
            ReplicationError::ReplicaNotEligible {
                readiness: ReplicaReadiness::OperatorRecoveryRequired
            }
        ))
    ));
}
