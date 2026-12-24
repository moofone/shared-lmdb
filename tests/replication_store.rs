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
        for (k, v) in [
            (b"alpha".as_slice(), b"one".as_slice()),
            (b"beta".as_slice(), b"two".as_slice()),
            (b"gamma".as_slice(), b"three".as_slice()),
        ] {
            let prepared = active_store
                .prepare_write(&active, encode_kv_payload(k, v))
                .expect("prepare write");
            let ack = passive_store
                .apply_prepared_atomic(&mut passive, &prepared, |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                })
                .expect("passive atomic prepare+apply+sync");
            let proof = CommitProof::from_acks(&prepared, &[ack]).expect("build commit proof");

            // Active commits only with passive ack proof.
            let rec = active_store
                .commit_prepared_atomic(&mut active, prepared, proof, |txn, p| {
                    let (pk, pv) = decode_kv_payload(&p.payload);
                    txn.put(KV_DB, pk, pv)
                })
                .expect("active atomic commit+sync");

            // Passive promotes staged proposal into its committed log.
            passive_store
                .confirm_staged_committed_atomic(&rec, policy, Some(&membership))
                .expect("passive promote staged to committed log");
            // Idempotent re-confirm succeeds.
            passive_store
                .confirm_staged_committed_atomic(&rec, policy, Some(&membership))
                .expect("idempotent confirm");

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
        assert_eq!(
            passive_reopened
                .read_log_record(expected.index)
                .unwrap()
                .as_ref(),
            Some(expected)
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

    // 2. OperatorRecoveryRequired persists across reopen and blocks even snapshot install.
    let op_dir = TempDir::new().unwrap();
    {
        let store = open_store(op_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        store.mark_operator_recovery_required().unwrap();
    }
    {
        let reopened = open_store(op_dir.path(), 4 * 1024 * 1024, DurabilityMode::NoSync);
        let mut passive = reopened.restore_passive_state(2).unwrap();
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
