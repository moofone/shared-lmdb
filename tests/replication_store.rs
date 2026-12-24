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

    // 6. install_snapshot_atomic at index 0 clears pending staged proposal at index 1.
    store
        .install_snapshot_atomic(
            &mut passive,
            shared_lmdb::replication::SyncWatermark::default(),
            |_| Ok(()),
        )
        .expect("snapshot clears pending staged proposal");
    assert!(store.list_staged_prepared().unwrap().is_empty());

    // 7. Re-stage epoch 1, discard via discard_staged_from, then fence_active at epoch 2 succeeds.
    store
        .stage_prepared_atomic(&passive, &p1, Some(&membership))
        .unwrap();
    assert_eq!(store.discard_staged_from(1).unwrap(), 1);
    assert!(store.list_staged_prepared().unwrap().is_empty());
    let _active = store
        .fence_active(2, 2, DurabilityPolicy::LocalOnly, Some(membership.clone()))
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
                previous: 2,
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
