use shared_lmdb::{
    LmdbError, LmdbMultiDbStore, MultiDbStoreConfig, verify_and_extract_snapshot_envelope,
};
use std::ops::ControlFlow;
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

fn temp_dir(name: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(name)
        .tempdir()
        .expect("tempdir")
}

fn open_store(root: &std::path::Path) -> LmdbMultiDbStore {
    let cfg = MultiDbStoreConfig::new(["raft_log", "auth_events", "watermarks"]);
    LmdbMultiDbStore::open(root, cfg, "multi-db-test").expect("open multi db")
}

fn data_file_bytes(root: &std::path::Path) -> Vec<u8> {
    std::fs::read(root.join("data.mdb")).expect("read LMDB data file")
}

fn directory_entries(root: &std::path::Path) -> Vec<std::ffi::OsString> {
    let mut entries = std::fs::read_dir(root)
        .expect("read LMDB directory")
        .map(|entry| entry.expect("read LMDB directory entry").file_name())
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

fn named_database_exists(root: &std::path::Path, db_name: &str) -> bool {
    let env = unsafe {
        let mut options = heed::EnvOpenOptions::new();
        options
            .max_dbs(8)
            .max_readers(256)
            .flags(heed::EnvFlags::READ_ONLY);
        options.open(root)
    }
    .expect("open existing LMDB environment read-only");
    let rtxn = env.read_txn().expect("open inspection read transaction");
    env.open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(db_name))
        .expect("inspect named database")
        .is_some()
}

#[test]
fn read_only_existing_store_reads_and_scans_but_rejects_mutation() {
    let dir = temp_dir("shared-lmdb-existing-read-only");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0002", b"log-entry-2")?;
            txn.put("raft_log", b"0001", b"log-entry-1")?;
            txn.put("watermarks", b"applied", b"0002")
        })
        .expect("seed existing store");
    store.force_sync().expect("sync seeded store");
    drop(store);

    let data_before = data_file_bytes(dir.path());
    let read_only = LmdbMultiDbStore::open_existing_read_only(
        dir.path(),
        MultiDbStoreConfig::new(["raft_log", "auth_events", "watermarks"]),
        "existing-read-only",
    )
    .expect("open all existing databases read-only");

    assert_eq!(
        read_only
            .read("watermarks", b"applied")
            .expect("read existing row"),
        Some(b"0002".to_vec())
    );
    assert_eq!(
        read_only.scan("raft_log").expect("scan existing rows"),
        vec![
            (b"0001".to_vec(), b"log-entry-1".to_vec()),
            (b"0002".to_vec(), b"log-entry-2".to_vec()),
        ]
    );

    let mutation = read_only
        .write_transaction(|txn| txn.put("watermarks", b"applied", b"0003"))
        .expect_err("read-only store must reject a write transaction");
    assert!(matches!(mutation, LmdbError::Heed { .. }));
    drop(read_only);

    assert_eq!(data_file_bytes(dir.path()), data_before);
    let reopened = LmdbMultiDbStore::open_existing_read_only(
        dir.path(),
        MultiDbStoreConfig::new(["raft_log", "auth_events", "watermarks"]),
        "reopened-read-only",
    )
    .expect("reopen unchanged existing store");
    assert_eq!(
        reopened
            .read("watermarks", b"applied")
            .expect("read unchanged row"),
        Some(b"0002".to_vec())
    );
}

#[test]
fn read_only_existing_store_rejects_a_missing_named_db_without_creating_or_modifying_anything() {
    let dir = temp_dir("shared-lmdb-existing-read-only-missing-db");
    let store = LmdbMultiDbStore::open(
        dir.path(),
        MultiDbStoreConfig::new(["present"]),
        "seed-existing-store",
    )
    .expect("create existing store");
    store
        .write_transaction(|txn| txn.put("present", b"key", b"value"))
        .expect("seed existing row");
    store.force_sync().expect("sync seeded store");
    drop(store);

    let entries_before = directory_entries(dir.path());
    let data_before = data_file_bytes(dir.path());
    let error = LmdbMultiDbStore::open_existing_read_only(
        dir.path(),
        MultiDbStoreConfig::new(["present", "missing"]),
        "existing-read-only-missing-db",
    )
    .expect_err("every configured named database must already exist");

    assert!(
        matches!(&error, LmdbError::Validation(message) if message.contains("missing")),
        "unexpected missing-database error: {error}"
    );
    assert_eq!(directory_entries(dir.path()), entries_before);
    assert_eq!(data_file_bytes(dir.path()), data_before);
    assert!(!named_database_exists(dir.path(), "missing"));
    assert!(named_database_exists(dir.path(), "present"));
}

#[test]
fn completed_reads_release_slots_while_reader_threads_remain_alive() {
    let dir = temp_dir("shared-lmdb-live-reader-slots");
    let mut cfg = MultiDbStoreConfig::new(["current"]);
    cfg.max_readers = 4;
    let store = LmdbMultiDbStore::open(dir.path(), cfg, "live-reader-slots")
        .expect("open constrained multi db");
    store
        .write_transaction(|txn| txn.put("current", b"authority", b"record"))
        .expect("seed current record");

    let barrier = Arc::new(Barrier::new(5));
    let readers = (0..4)
        .map(|_| {
            let store = store.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                assert_eq!(
                    store.read("current", b"authority").expect("thread read"),
                    Some(b"record".to_vec())
                );
                barrier.wait();
                barrier.wait();
            })
        })
        .collect::<Vec<_>>();

    barrier.wait();
    let read_after_threads_completed = store.read("current", b"authority");
    barrier.wait();
    for reader in readers {
        reader.join().expect("reader thread");
    }

    assert_eq!(
        read_after_threads_completed.expect("completed reads must release their LMDB slots"),
        Some(b"record".to_vec())
    );
}

#[test]
fn multi_db_transaction_commits_all_named_dbs_atomically() {
    let dir = temp_dir("shared-lmdb-multi-db-commit");
    let store = open_store(dir.path());

    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"log-entry-1")?;
            txn.put("auth_events", b"0001", b"event-1")?;
            txn.put("watermarks", b"applied", b"0001")?;
            Ok(())
        })
        .expect("commit transaction");

    assert_eq!(
        store.read("raft_log", b"0001").expect("read log"),
        Some(b"log-entry-1".to_vec())
    );
    assert_eq!(
        store.read("auth_events", b"0001").expect("read event"),
        Some(b"event-1".to_vec())
    );
    assert_eq!(
        store
            .read("watermarks", b"applied")
            .expect("read watermark"),
        Some(b"0001".to_vec())
    );
}

#[test]
fn multi_db_transaction_rolls_back_all_dbs_on_error() {
    let dir = temp_dir("shared-lmdb-multi-db-rollback");
    let store = open_store(dir.path());

    let err = store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"log-entry-1")?;
            txn.put("auth_events", b"0001", b"event-1")?;
            Err::<(), _>(LmdbError::Conflict("abort transaction".to_string()))
        })
        .expect_err("transaction should abort");

    assert!(err.to_string().contains("abort transaction"));
    assert_eq!(store.read("raft_log", b"0001").expect("read log"), None);
    assert_eq!(
        store.read("auth_events", b"0001").expect("read event"),
        None
    );
}

#[test]
fn write_txn_walks_a_prefix_in_order_from_an_inclusive_start_key() {
    let dir = temp_dir("shared-lmdb-multi-db-txn-walk");
    let store = open_store(dir.path());
    let rows = store
        .write_transaction(|txn| {
            txn.put("raft_log", b"tmp/0003", b"three")?;
            txn.put("raft_log", b"tmp/0001", b"one")?;
            txn.put("raft_log", b"tmp/0002", b"two")?;
            txn.put("raft_log", b"tmp-other/0000", b"other")?;

            let mut rows = Vec::new();
            txn.walk_prefix("raft_log", b"tmp/", b"tmp/0002", |key, value| {
                rows.push((key.to_vec(), value.to_vec()));
                Ok(())
            })?;
            Ok(rows)
        })
        .expect("walk temporary rows");

    assert_eq!(
        rows,
        vec![
            (b"tmp/0002".to_vec(), b"two".to_vec()),
            (b"tmp/0003".to_vec(), b"three".to_vec()),
        ]
    );
}

#[test]
fn write_txn_prefix_delete_returns_count_and_rolls_back_atomically() {
    let dir = temp_dir("shared-lmdb-multi-db-txn-prefix-delete");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"tmp/0001", b"one")?;
            txn.put("raft_log", b"tmp/0002", b"two")?;
            txn.put("raft_log", b"keep", b"keep")
        })
        .expect("seed temporary rows");

    let deleted = store
        .write_transaction(|txn| txn.delete_prefix("raft_log", b"tmp/"))
        .expect("delete temporary rows");
    assert_eq!(deleted, 2);
    assert_eq!(
        store
            .read("raft_log", b"tmp/0001")
            .expect("read deleted row"),
        None
    );
    assert_eq!(
        store.read("raft_log", b"keep").expect("read retained row"),
        Some(b"keep".to_vec())
    );

    store
        .write_transaction(|txn| txn.put("raft_log", b"tmp/0003", b"three"))
        .expect("seed row for rollback");
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"tmp/0004", b"four")?;
            txn.put("auth_events", b"event", b"event")?;
            let _ = txn.delete_prefix("raft_log", b"tmp/")?;
            Err::<(), _>(LmdbError::Conflict("abort temporary cleanup".to_string()))
        })
        .expect_err("failed cleanup must abort the whole transaction");

    assert_eq!(
        store
            .read("raft_log", b"tmp/0003")
            .expect("read rolled-back row"),
        Some(b"three".to_vec())
    );
    assert_eq!(
        store
            .read("raft_log", b"tmp/0004")
            .expect("read uncommitted row"),
        None
    );
    assert_eq!(
        store
            .read("auth_events", b"event")
            .expect("read rolled-back event"),
        None
    );
}

#[test]
fn multi_db_transaction_can_validate_existing_values_before_write() {
    let dir = temp_dir("shared-lmdb-multi-db-validate");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| txn.put("watermarks", b"applied", b"0001"))
        .expect("seed");

    store
        .write_transaction(|txn| {
            let current = txn.get("watermarks", b"applied")?;
            if current.as_deref() != Some(b"0001".as_slice()) {
                return Err(LmdbError::Conflict("unexpected watermark".to_string()));
            }
            txn.put("auth_events", b"0002", b"event-2")?;
            txn.put("watermarks", b"applied", b"0002")
        })
        .expect("validated commit");

    assert_eq!(
        store
            .read("watermarks", b"applied")
            .expect("read watermark"),
        Some(b"0002".to_vec())
    );
    assert_eq!(
        store.read("auth_events", b"0002").expect("read event"),
        Some(b"event-2".to_vec())
    );
}

#[test]
fn multi_db_scan_returns_sorted_rows_for_one_named_db() {
    let dir = temp_dir("shared-lmdb-multi-db-scan");
    let store = open_store(dir.path());

    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0002", b"log-entry-2")?;
            txn.put("auth_events", b"0001", b"event-1")?;
            txn.put("raft_log", b"0001", b"log-entry-1")
        })
        .expect("seed rows");

    assert_eq!(
        store.scan("raft_log").expect("scan raft log"),
        vec![
            (b"0001".to_vec(), b"log-entry-1".to_vec()),
            (b"0002".to_vec(), b"log-entry-2".to_vec()),
        ]
    );
}

#[test]
fn multi_db_store_can_force_a_committed_transaction_to_stable_storage() {
    let dir = temp_dir("shared-lmdb-multi-db-force-sync");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| txn.put("watermarks", b"applied", b"0001"))
        .expect("commit transaction");

    store.force_sync().expect("force stable-storage sync");
}

#[test]
fn snapshot_install_streams_a_stable_source_and_replaces_destinations_atomically() {
    let dir = temp_dir("shared-lmdb-snapshot-install");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"snapshot-row-1")?;
            txn.put("raft_log", b"0002", b"snapshot-row-2")?;
            txn.put("auth_events", b"stale", b"stale-event")?;
            txn.put("watermarks", b"stale", b"stale-watermark")
        })
        .expect("seed source and stale destinations");

    let installed_rows = store
        .install_snapshot_from_db(
            "raft_log",
            &["raft_log", "auth_events", "watermarks"],
            |txn, key, value| {
                txn.put("raft_log", key, value)?;
                txn.put("auth_events", key, value)
            },
            |txn| {
                txn.put("watermarks", b"installed", b"0002")?;
                Ok(2_usize)
            },
        )
        .expect("install snapshot");

    assert_eq!(installed_rows, 2);
    assert_eq!(
        store.scan("raft_log").expect("scan replaced source"),
        vec![
            (b"0001".to_vec(), b"snapshot-row-1".to_vec()),
            (b"0002".to_vec(), b"snapshot-row-2".to_vec()),
        ]
    );
    assert_eq!(
        store
            .scan("auth_events")
            .expect("scan replaced destination"),
        vec![
            (b"0001".to_vec(), b"snapshot-row-1".to_vec()),
            (b"0002".to_vec(), b"snapshot-row-2".to_vec()),
        ]
    );
    assert_eq!(
        store
            .scan("watermarks")
            .expect("scan finalized destination"),
        vec![(b"installed".to_vec(), b"0002".to_vec())]
    );
}

#[test]
fn snapshot_install_rolls_back_clears_and_rows_when_a_row_callback_fails() {
    let dir = temp_dir("shared-lmdb-snapshot-row-rollback");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"snapshot-row-1")?;
            txn.put("raft_log", b"0002", b"snapshot-row-2")?;
            txn.put("auth_events", b"old", b"old-event")?;
            txn.put("watermarks", b"installed", b"old-position")
        })
        .expect("seed source and installed state");

    let err = store
        .install_snapshot_from_db(
            "raft_log",
            &["auth_events", "watermarks"],
            |txn, key, value| {
                if key == b"0002" {
                    return Err(LmdbError::Conflict("reject snapshot row".to_string()));
                }
                txn.put("auth_events", key, value)
            },
            |_| Ok(()),
        )
        .expect_err("row rejection must abort the whole install");

    assert!(err.to_string().contains("reject snapshot row"));
    assert_eq!(
        store.scan("auth_events").expect("scan rolled-back events"),
        vec![(b"old".to_vec(), b"old-event".to_vec())]
    );
    assert_eq!(
        store
            .scan("watermarks")
            .expect("scan rolled-back watermark"),
        vec![(b"installed".to_vec(), b"old-position".to_vec())]
    );
}

#[test]
fn snapshot_install_rolls_back_when_the_finalize_callback_fails() {
    let dir = temp_dir("shared-lmdb-snapshot-finalize-rollback");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"snapshot-row-1")?;
            txn.put("auth_events", b"old", b"old-event")?;
            txn.put("watermarks", b"installed", b"old-position")
        })
        .expect("seed source and installed state");

    let err = store
        .install_snapshot_from_db(
            "raft_log",
            &["auth_events", "watermarks"],
            |txn, key, value| txn.put("auth_events", key, value),
            |txn| {
                txn.put("watermarks", b"installed", b"new-position")?;
                Err::<(), _>(LmdbError::Conflict("reject final state".to_string()))
            },
        )
        .expect_err("finalize rejection must abort the whole install");

    assert!(err.to_string().contains("reject final state"));
    assert_eq!(
        store.scan("auth_events").expect("scan rolled-back events"),
        vec![(b"old".to_vec(), b"old-event".to_vec())]
    );
    assert_eq!(
        store
            .scan("watermarks")
            .expect("scan rolled-back watermark"),
        vec![(b"installed".to_vec(), b"old-position".to_vec())]
    );
}

/// Callers that are handed an already-open store (shared-sync's
/// `from_lmdb_at`) must prove which on-disk image backs it. The store reports
/// the canonical directory its environment was opened at, so a caller can
/// compare the `data.mdb` it expects with the one actually mapped.
#[test]
fn env_path_is_the_canonical_directory_the_env_was_opened_at() {
    let dir = temp_dir("shared-lmdb-env-path");
    let root = dir.path().join("image");
    let store = open_store(&root);
    let canonical = root.canonicalize().expect("canonical image root");
    assert_eq!(store.env_path(), canonical.as_path());
    assert!(store.env_path().join("data.mdb").is_file());

    // Opened through a symlink, the reported path is still the real directory.
    #[cfg(unix)]
    {
        drop(store);
        let link = dir.path().join("image-link");
        std::os::unix::fs::symlink(&root, &link).expect("symlink to image");
        let through_link = open_store(&link);
        assert_eq!(through_link.env_path(), canonical.as_path());
    }
}

/// Page readers (shared-sync current-state paging) need `get` + a borrowed
/// prefix walk over one coherent snapshot WITHOUT holding the LMDB writer
/// lock. A read transaction must let a concurrent writer commit, and must keep
/// seeing its own snapshot while it does.
#[test]
fn read_transaction_walks_a_snapshot_without_blocking_writers() {
    let dir = temp_dir("shared-lmdb-read-txn");
    let store = Arc::new(open_store(dir.path()));
    store
        .write_transaction(|txn| {
            txn.put("auth_events", b"p/1", b"one")?;
            txn.put("auth_events", b"p/2", b"two")?;
            txn.put("auth_events", b"q/1", b"outside")?;
            txn.put("watermarks", b"p/1", b"v1")
        })
        .expect("seed");

    let writer_store = Arc::clone(&store);
    let (seen, committed_during_read) = store
        .read_transaction(|txn| {
            let mut seen = Vec::new();
            txn.walk_prefix("auth_events", b"p/", b"p/", |key, value| {
                seen.push((key.to_vec(), value.to_vec()));
                Ok(())
            })?;
            // A writer on another thread must commit while this read is open.
            let writer = std::thread::spawn(move || {
                writer_store.write_transaction(|txn| txn.put("auth_events", b"p/3", b"three"))
            });
            let committed = writer.join().expect("writer thread").is_ok();
            // Still the original snapshot: p/3 is not visible here.
            assert_eq!(txn.get("auth_events", b"p/3")?, None);
            assert_eq!(txn.get("watermarks", b"p/1")?.as_deref(), Some(&b"v1"[..]));
            Ok((seen, committed))
        })
        .expect("read transaction");

    assert!(
        committed_during_read,
        "a writer must not wait on an open read transaction"
    );
    assert_eq!(
        seen,
        vec![
            (b"p/1".to_vec(), b"one".to_vec()),
            (b"p/2".to_vec(), b"two".to_vec())
        ]
    );
    assert_eq!(
        store.read("auth_events", b"p/3").unwrap().as_deref(),
        Some(&b"three"[..])
    );
}

#[test]
fn read_transaction_walk_starts_at_the_inclusive_start_key_and_stops_at_the_prefix() {
    let dir = temp_dir("shared-lmdb-read-txn-start");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            for key in [&b"p/1"[..], b"p/2", b"p/3", b"pz", b"q/1"] {
                txn.put("auth_events", key, b"v")?;
            }
            Ok(())
        })
        .expect("seed");
    let keys = store
        .read_transaction(|txn| {
            let mut keys = Vec::new();
            txn.walk_prefix("auth_events", b"p/", b"p/2", |key, _| {
                keys.push(key.to_vec());
                Ok(())
            })?;
            Ok(keys)
        })
        .expect("read transaction");
    assert_eq!(keys, vec![b"p/2".to_vec(), b"p/3".to_vec()]);
}

#[test]
fn domain_and_current_rows_share_commit_and_rollback() {
    let dir = temp_dir("domain-and-current");
    // SAFETY: the test owns this directory and opens its environment once.
    let env = unsafe {
        shared_lmdb::heed::EnvOpenOptions::new()
            .read_txn_without_tls()
            .max_dbs(4)
            .open(dir.path())
            .unwrap()
    };
    let mut setup = env.write_txn().unwrap();
    let observations = env
        .create_database::<shared_lmdb::heed::types::Bytes, shared_lmdb::heed::types::Bytes>(
            &mut setup,
            Some("observations"),
        )
        .unwrap();
    setup.commit().unwrap();
    let store = LmdbMultiDbStore::from_env(env.clone(), ["watermarks"], "history").unwrap();
    let other_dir = temp_dir("other-domain");
    let other = open_store(other_dir.path());
    other
        .write_transaction(|txn| {
            assert!(!txn.belongs_to_env(&env));
            assert!(txn.write_txn_for(&env).is_none());
            Ok(())
        })
        .unwrap();
    for fail in [true, false] {
        let result = store.write_transaction(|txn| {
            assert!(txn.belongs_to_env(&env));
            observations
                .put(txn.write_txn_for(&env).unwrap(), b"interval", b"candle")
                .expect("write through borrowed transaction");
            txn.put("watermarks", b"source", b"position")?;
            if fail {
                return Err(LmdbError::Validation("reject batch".into()));
            }
            Ok(())
        });
        assert_eq!(result.is_err(), fail);
        assert_eq!(
            observations
                .get(&env.read_txn().unwrap(), b"interval")
                .unwrap(),
            (!fail).then_some(b"candle".as_slice())
        );
        assert_eq!(
            store.read("watermarks", b"source").unwrap(),
            (!fail).then(|| b"position".to_vec())
        );
    }
}

#[test]
fn empty_prefix_and_start_key_work_across_all_five_prefix_apis() {
    let dir = temp_dir("shared-lmdb-empty-prefix");
    let store = open_store(dir.path());

    // 1) Empty DB behavior across all 5 prefix APIs.
    assert!(
        store
            .scan_prefix_with_limit("raft_log", b"", b"", 10)
            .expect("empty scan_prefix_with_limit")
            .is_empty()
    );
    store
        .read_transaction(|txn| {
            txn.walk_prefix_while("raft_log", b"", b"", |_, _| {
                panic!("empty DB must not yield rows in walk_prefix_while")
            })?;
            txn.walk_prefix("raft_log", b"", b"", |_, _| {
                panic!("empty DB must not yield rows in walk_prefix")
            })
        })
        .expect("empty read_txn prefix walks");
    store
        .write_transaction(|txn| {
            txn.walk_prefix("raft_log", b"", b"", |_, _| {
                panic!("empty DB must not yield rows in write walk_prefix")
            })?;
            assert_eq!(txn.delete_prefix("raft_log", b"")?, 0);
            Ok(())
        })
        .expect("empty write_txn prefix walk and delete");

    // 2) Populated DB behavior across all 5 prefix APIs.
    let expected = vec![
        (b"a".to_vec(), b"one".to_vec()),
        (b"b".to_vec(), b"two".to_vec()),
        (b"c".to_vec(), b"three".to_vec()),
    ];
    store
        .write_transaction(|txn| {
            for (k, v) in &expected {
                txn.put("raft_log", k, v)?;
            }
            Ok(())
        })
        .expect("seed rows");

    assert_eq!(
        store
            .scan_prefix_with_limit("raft_log", b"", b"", 10)
            .expect("populated scan_prefix_with_limit"),
        expected
    );
    assert_eq!(
        store
            .scan_prefix_with_limit("raft_log", b"", b"b", 10)
            .expect("scan_prefix_with_limit empty prefix with start_key"),
        expected[1..].to_vec()
    );

    store
        .read_transaction(|txn| {
            let mut while_rows = Vec::new();
            txn.walk_prefix_while("raft_log", b"", b"", |k, v| {
                while_rows.push((k.to_vec(), v.to_vec()));
                Ok(ControlFlow::Continue(()))
            })?;
            assert_eq!(while_rows, expected);

            let mut while_seek = Vec::new();
            txn.walk_prefix_while("raft_log", b"", b"b", |k, v| {
                while_seek.push((k.to_vec(), v.to_vec()));
                Ok(ControlFlow::Continue(()))
            })?;
            assert_eq!(while_seek, expected[1..].to_vec());

            let mut walk_rows = Vec::new();
            txn.walk_prefix("raft_log", b"", b"", |k, v| {
                walk_rows.push((k.to_vec(), v.to_vec()));
                Ok(())
            })?;
            assert_eq!(walk_rows, expected);
            Ok(())
        })
        .expect("populated read_txn prefix walks");

    let deleted = store
        .write_transaction(|txn| {
            let mut walk_rows = Vec::new();
            txn.walk_prefix("raft_log", b"", b"", |k, v| {
                walk_rows.push((k.to_vec(), v.to_vec()));
                Ok(())
            })?;
            assert_eq!(walk_rows, expected);
            txn.delete_prefix("raft_log", b"")
        })
        .expect("populated write_txn walk_prefix and delete_prefix");
    assert_eq!(deleted, 3);
    assert!(
        store
            .scan("raft_log")
            .expect("scan after delete")
            .is_empty()
    );
}

#[test]
fn delete_prefix_with_callback_and_bounded_record_tombstones_and_rollback() {
    let dir = temp_dir("shared-lmdb-prefix-delete-callback-bounded");
    let store = open_store(dir.path());
    store
        .write_transaction(|txn| {
            for key in [&b"p/1"[..], b"p/2", b"p/3", b"p/4", b"p/5", b"q/1"] {
                txn.put("raft_log", key, b"val")?;
            }
            Ok(())
        })
        .expect("seed rows");

    // Callback error must roll back deletions already executed earlier in the cursor loop.
    let err = store
        .write_transaction(|txn| {
            let mut tombstones = Vec::new();
            txn.delete_prefix_with_callback("raft_log", b"p/", |key| {
                tombstones.push(key.to_vec());
                if key == b"p/2" {
                    return Err(LmdbError::Conflict("abort tombstone".to_string()));
                }
                Ok(())
            })
        })
        .expect_err("callback failure must abort");
    assert!(matches!(err, LmdbError::Conflict(msg) if msg == "abort tombstone"));
    assert_eq!(
        store.scan("raft_log").expect("scan after rollback").len(),
        6
    );

    // Bounded delete validation & zero bound.
    store
        .write_transaction(|txn| {
            assert!(matches!(
                txn.delete_prefix_bounded("unknown", b"p/", 0),
                Err(LmdbError::InvalidKey(_))
            ));
            assert!(txn.delete_prefix_bounded("raft_log", b"p/", 0)?.is_empty());
            Ok(())
        })
        .expect("bounded delete zero/invalid checks");

    // Bounded delete removes at most max_delete keys and returns them in order.
    let first_batch = store
        .write_transaction(|txn| txn.delete_prefix_bounded("raft_log", b"p/", 2))
        .expect("first bounded delete");
    assert_eq!(first_batch, vec![b"p/1".to_vec(), b"p/2".to_vec()]);

    // Successful delete_prefix_with_callback on remaining p/ keys records every tombstone.
    let tombstones = store
        .write_transaction(|txn| {
            let mut deleted_keys = Vec::new();
            let count = txn.delete_prefix_with_callback("raft_log", b"p/", |key| {
                deleted_keys.push(key.to_vec());
                Ok(())
            })?;
            assert_eq!(count, 3);
            Ok(deleted_keys)
        })
        .expect("delete remaining prefix with callback");
    assert_eq!(
        tombstones,
        vec![b"p/3".to_vec(), b"p/4".to_vec(), b"p/5".to_vec()]
    );

    // Empty-prefix bounded delete drains the remaining row.
    let final_batch = store
        .write_transaction(|txn| txn.delete_prefix_bounded("raft_log", b"", 10))
        .expect("bounded delete empty prefix");
    assert_eq!(final_batch, vec![b"q/1".to_vec()]);
    assert!(store.scan("raft_log").expect("scan empty").is_empty());
}

#[test]
fn scan_prefix_with_limit_and_delete_keys_batch_edge_cases() {
    let dir = temp_dir("shared-lmdb-scan-limit-delete-batch");
    let store = open_store(dir.path());

    // Invalid db_name must fail even when limit == 0 or keys is empty.
    assert!(matches!(
        store.scan_prefix_with_limit("missing", b"", b"", 0),
        Err(LmdbError::InvalidKey(_))
    ));
    assert!(matches!(
        store.delete_keys_batch("missing", &[]),
        Err(LmdbError::InvalidKey(_))
    ));

    assert!(
        store
            .scan_prefix_with_limit("raft_log", b"k/", b"", 0)
            .expect("limit 0 valid db")
            .is_empty()
    );
    assert_eq!(
        store
            .delete_keys_batch("raft_log", &[])
            .expect("empty delete valid db"),
        0
    );

    store
        .write_transaction(|txn| {
            for key in [&b"k/1"[..], b"k/2", b"k/3", b"k/4", b"k/5", b"z/1"] {
                txn.put("raft_log", key, key)?;
            }
            Ok(())
        })
        .expect("seed rows");

    // Multi-page pagination using exclusive cursor advance (`last_key || 0x00`).
    let mut start = Vec::new();
    let mut paged_keys = Vec::new();
    loop {
        let page = store
            .scan_prefix_with_limit("raft_log", b"k/", &start, 2)
            .expect("scan page");
        if page.is_empty() {
            break;
        }
        let mut next = page.last().expect("non-empty page").0.clone();
        next.push(0);
        paged_keys.extend(page.into_iter().map(|(k, _)| k));
        start = next;
    }
    assert_eq!(
        paged_keys,
        vec![
            b"k/1".to_vec(),
            b"k/2".to_vec(),
            b"k/3".to_vec(),
            b"k/4".to_vec(),
            b"k/5".to_vec(),
        ]
    );

    // Mixed present, absent, and duplicate keys.
    let deleted = store
        .delete_keys_batch(
            "raft_log",
            &[
                b"k/2".to_vec(),
                b"k/2".to_vec(),
                b"k/4".to_vec(),
                b"absent".to_vec(),
            ],
        )
        .expect("bulk delete mixed keys");
    assert_eq!(deleted, 2);
    let remaining = store
        .scan("raft_log")
        .expect("scan remaining")
        .into_iter()
        .map(|(k, _)| k)
        .collect::<Vec<_>>();
    assert_eq!(
        remaining,
        vec![
            b"k/1".to_vec(),
            b"k/3".to_vec(),
            b"k/5".to_vec(),
            b"z/1".to_vec(),
        ]
    );
}

#[test]
fn multi_db_open_rejects_invalid_db_names_without_creating_directory() {
    let parent = temp_dir("shared-lmdb-multi-db-name-validation");
    let invalid_cases: [(&str, Vec<&str>); 5] = [
        ("empty-list", vec![]),
        ("empty-name", vec![""]),
        ("interior-nul", vec!["a\0b"]),
        ("duplicate-names", vec!["dup", "dup"]),
        ("reserved-prefix", vec!["__shared_lmdb_x"]),
    ];

    for (case, names) in invalid_cases {
        let target = parent.path().join(case);
        let err = LmdbMultiDbStore::open(&target, MultiDbStoreConfig::new(names), case)
            .expect_err("invalid DB names must fail");
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "{case}: unexpected error {err}"
        );
        assert!(
            !target.exists(),
            "{case}: validation error must not create target directory"
        );
    }
}

#[test]
fn copy_env_image_fast_rejects_invalid_targets_and_copies_openable_image() {
    let dir = temp_dir("shared-lmdb-fast-copy");
    let src_dir = dir.path().join("src");
    let store = open_store(&src_dir);
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"entry-1")?;
            txn.put("watermarks", b"applied", b"0001")
        })
        .expect("seed source store");

    // Reject overwriting live data.mdb.
    let live_data = store.env_path().join("data.mdb");
    let self_err = store
        .copy_env_image_fast(&live_data)
        .expect_err("must refuse to overwrite live data.mdb");
    assert!(matches!(self_err, LmdbError::Validation(_)));

    // Reject directory target.
    let subdir = dir.path().join("target-dir");
    std::fs::create_dir_all(&subdir).expect("create target dir");
    let dir_err = store
        .copy_env_image_fast(&subdir)
        .expect_err("must reject directory target");
    assert!(matches!(dir_err, LmdbError::Validation(_)));

    // Reject symlink target on Unix.
    #[cfg(unix)]
    {
        let backing = dir.path().join("backing.mdb");
        std::fs::write(&backing, b"keep").expect("create backing file");
        let link = dir.path().join("link.mdb");
        std::os::unix::fs::symlink(&backing, &link).expect("create symlink");
        let link_err = store
            .copy_env_image_fast(&link)
            .expect_err("must reject symlink target");
        assert!(matches!(link_err, LmdbError::Validation(_)));
        assert_eq!(std::fs::read(&backing).expect("read backing"), b"keep");
    }

    // Valid atomic copy opens cleanly in a new directory.
    let copy_dir = dir.path().join("copied");
    std::fs::create_dir_all(&copy_dir).expect("create copy dir");
    let copy_data = copy_dir.join("data.mdb");
    store
        .copy_env_image_fast(&copy_data)
        .expect("copy env image");
    assert!(copy_data.is_file());

    let reopened = LmdbMultiDbStore::open_existing_read_only(
        &copy_dir,
        MultiDbStoreConfig::new(["raft_log", "auth_events", "watermarks"]),
        "copied-ro",
    )
    .expect("open copied env read-only");
    assert_eq!(
        reopened.read("raft_log", b"0001").expect("read copied log"),
        Some(b"entry-1".to_vec())
    );
    assert_eq!(
        reopened
            .read("watermarks", b"applied")
            .expect("read copied watermark"),
        Some(b"0001".to_vec())
    );
}

#[test]
fn snapshot_envelope_round_trips_and_fails_closed_on_tamper_or_page_mismatch() {
    let dir = temp_dir("shared-lmdb-snapshot-envelope");
    let src_dir = dir.path().join("src");
    let store = open_store(&src_dir);
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"envelope-row-1")?;
            txn.put("auth_events", b"e1", b"envelope-event-1")
        })
        .expect("seed source");

    let envelope_path = dir.path().join("snapshot.slmb");
    let exported = store
        .export_snapshot_envelope(&envelope_path)
        .expect("export snapshot envelope");
    assert_eq!(exported.format_version, 1);
    assert!(exported.page_size > 0);
    assert!(exported.payload_len > 0);

    // Valid extraction opens cleanly.
    let extracted_dir = dir.path().join("extracted");
    std::fs::create_dir_all(&extracted_dir).expect("create extracted dir");
    let extracted_data = extracted_dir.join("data.mdb");
    let verified = verify_and_extract_snapshot_envelope(
        &envelope_path,
        &extracted_data,
        Some(exported.page_size),
    )
    .expect("verify and extract valid envelope");
    assert_eq!(verified, exported);

    let reopened = LmdbMultiDbStore::open_existing_read_only(
        &extracted_dir,
        MultiDbStoreConfig::new(["raft_log", "auth_events", "watermarks"]),
        "envelope-ro",
    )
    .expect("open extracted snapshot");
    assert_eq!(
        reopened.read("raft_log", b"0001").expect("read log"),
        Some(b"envelope-row-1".to_vec())
    );
    assert_eq!(
        reopened.read("auth_events", b"e1").expect("read event"),
        Some(b"envelope-event-1".to_vec())
    );

    // Mismatched expected_page_size fails closed without leaving partial output.
    let bad_page_dir = dir.path().join("bad-page");
    std::fs::create_dir_all(&bad_page_dir).expect("create bad-page dir");
    let bad_page_data = bad_page_dir.join("data.mdb");
    let page_err = verify_and_extract_snapshot_envelope(
        &envelope_path,
        &bad_page_data,
        Some(exported.page_size.saturating_add(4096)),
    )
    .expect_err("page size mismatch must fail");
    assert!(matches!(page_err, LmdbError::Validation(_)));
    assert!(!bad_page_data.exists());
    assert!(directory_entries(&bad_page_dir).is_empty());

    // Flipped payload byte fails BLAKE3 verification without leaving partial output.
    let tampered_path = dir.path().join("tampered.slmb");
    let mut envelope_bytes = std::fs::read(&envelope_path).expect("read envelope bytes");
    assert!(envelope_bytes.len() > 64);
    envelope_bytes[64] ^= 0xff;
    std::fs::write(&tampered_path, &envelope_bytes).expect("write tampered envelope");

    let tampered_dir = dir.path().join("tampered-out");
    std::fs::create_dir_all(&tampered_dir).expect("create tampered-out dir");
    let tampered_data = tampered_dir.join("data.mdb");
    let tamper_err = verify_and_extract_snapshot_envelope(
        &tampered_path,
        &tampered_data,
        Some(exported.page_size),
    )
    .expect_err("tampered payload must fail BLAKE3 check");
    assert!(matches!(tamper_err, LmdbError::Validation(_)));
    assert!(!tampered_data.exists());
    assert!(directory_entries(&tampered_dir).is_empty());
}

#[test]
fn snapshot_install_serializes_concurrent_writer_without_lost_update_and_validates_args() {
    let dir = temp_dir("shared-lmdb-snapshot-concurrent-errors");
    let store = Arc::new(open_store(dir.path()));

    // Error paths: empty destinations, duplicate destinations, unknown source/dest.
    assert!(matches!(
        store.install_snapshot_from_db("raft_log", &[], |_, _, _| Ok(()), |_| Ok(())),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        store.install_snapshot_from_db(
            "raft_log",
            &["auth_events", "auth_events"],
            |_, _, _| Ok(()),
            |_| Ok(()),
        ),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        store.install_snapshot_from_db("missing", &["auth_events"], |_, _, _| Ok(()), |_| Ok(()),),
        Err(LmdbError::InvalidKey(_))
    ));
    assert!(matches!(
        store.install_snapshot_from_db("raft_log", &["missing"], |_, _, _| Ok(()), |_| Ok(()),),
        Err(LmdbError::InvalidKey(_))
    ));

    // Seed source DB before concurrent install + writer race.
    store
        .write_transaction(|txn| {
            txn.put("raft_log", b"0001", b"snapshot-v1")?;
            txn.put("auth_events", b"stale", b"old")
        })
        .expect("seed");

    let start_barrier = Arc::new(Barrier::new(2));
    let (writer_done_tx, writer_done_rx) = mpsc::channel();
    let writer_store = Arc::clone(&store);
    let writer_barrier = Arc::clone(&start_barrier);
    let writer = std::thread::spawn(move || {
        // Wait until `install_snapshot_from_db` is already holding LMDB's write txn.
        writer_barrier.wait();
        let res =
            writer_store.write_transaction(|txn| txn.put("raft_log", b"0002", b"concurrent-write"));
        writer_done_tx.send(res).expect("report writer completion");
    });

    let mut checked_contention = false;
    store
        .install_snapshot_from_db(
            "raft_log",
            &["raft_log", "auth_events"],
            |txn, key, value| {
                if !checked_contention {
                    checked_contention = true;
                    start_barrier.wait();
                    // Concurrent writer must block on the write lock held by install_snapshot_from_db.
                    assert!(
                        matches!(
                            writer_done_rx.recv_timeout(Duration::from_millis(50)),
                            Err(mpsc::RecvTimeoutError::Timeout)
                        ),
                        "concurrent writer committed before snapshot install released write txn"
                    );
                }
                txn.put("raft_log", key, value)?;
                txn.put("auth_events", key, value)
            },
            |txn| txn.put("watermarks", b"installed", b"0001"),
        )
        .expect("install snapshot");
    assert!(checked_contention);

    writer_done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("concurrent writer must finish after install")
        .expect("concurrent writer commit");
    writer.join().expect("join writer");

    // No lost update: the concurrent write landed after the snapshot install.
    assert_eq!(
        store.scan("raft_log").expect("scan raft_log"),
        vec![
            (b"0001".to_vec(), b"snapshot-v1".to_vec()),
            (b"0002".to_vec(), b"concurrent-write".to_vec()),
        ]
    );
    assert_eq!(
        store.scan("auth_events").expect("scan auth_events"),
        vec![(b"0001".to_vec(), b"snapshot-v1".to_vec())]
    );
    assert_eq!(
        store.read("watermarks", b"installed").expect("read wm"),
        Some(b"0001".to_vec())
    );
}

#[test]
fn snapshot_targets_reject_live_lock_mdb_hardlinks_and_env_dir() {
    let dir = temp_dir("shared-lmdb-lock-protect");
    let src_dir = dir.path().join("src");
    let store = open_store(&src_dir);
    store
        .write_transaction(|txn| txn.put("raft_log", b"0001", b"val"))
        .expect("seed");

    let live_data = store.env_path().join("data.mdb");
    let live_lock = store.env_path().join("lock.mdb");
    let env_dir = store.env_path().to_path_buf();

    for target in [&live_data, &live_lock, &env_dir] {
        assert!(
            matches!(
                store.copy_env_image_fast(target),
                Err(LmdbError::Validation(_))
            ),
            "copy_env_image_fast must reject {}",
            target.display()
        );
        assert!(
            matches!(
                store.export_snapshot_envelope(target),
                Err(LmdbError::Validation(_))
            ),
            "export_snapshot_envelope must reject {}",
            target.display()
        );
    }

    #[cfg(unix)]
    {
        let data_link = dir.path().join("hardlink-data.mdb");
        let lock_link = dir.path().join("hardlink-lock.mdb");
        std::fs::hard_link(&live_data, &data_link).expect("hardlink data.mdb");
        std::fs::hard_link(&live_lock, &lock_link).expect("hardlink lock.mdb");

        for target in [&data_link, &lock_link] {
            assert!(
                matches!(
                    store.copy_env_image_fast(target),
                    Err(LmdbError::Validation(_))
                ),
                "copy_env_image_fast must reject hardlink {}",
                target.display()
            );
            assert!(
                matches!(
                    store.export_snapshot_envelope(target),
                    Err(LmdbError::Validation(_))
                ),
                "export_snapshot_envelope must reject hardlink {}",
                target.display()
            );
        }
    }
}

#[test]
fn snapshot_permissions_long_filename_and_malformed_envelopes() {
    let dir = temp_dir("shared-lmdb-snap-hardening");
    let src_dir = dir.path().join("src");
    let store = open_store(&src_dir);
    store
        .write_transaction(|txn| txn.put("raft_log", b"k", b"secret"))
        .expect("seed");

    let out_dir = dir.path().join("out");
    std::fs::create_dir_all(&out_dir).expect("create out dir");

    // 245-byte filename must not hit ENAMETOOLONG when creating sibling temp file.
    let long_name = format!("{}.slmb", "s".repeat(240));
    assert_eq!(long_name.len(), 245);
    let long_env_path = out_dir.join(&long_name);
    let header = store
        .export_snapshot_envelope(&long_env_path)
        .expect("export envelope with 245-byte filename");
    assert!(long_env_path.is_file());

    let copy_path = out_dir.join("copy.mdb");
    store
        .copy_env_image_fast(&copy_path)
        .expect("fast copy snapshot");

    let extracted_path = out_dir.join("extracted.mdb");
    let verified = verify_and_extract_snapshot_envelope(&long_env_path, &extracted_path, None)
        .expect("extract with host default page size");
    assert_eq!(verified, header);

    // Check 0o600 permissions on Unix.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [&long_env_path, &copy_path, &extracted_path] {
            let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "expected 0600 on {}", path.display());
        }
    }

    // Malformed headers and payloads must fail closed without leaving partial files.
    let valid_bytes = std::fs::read(&long_env_path).expect("read valid envelope");
    let mut bad_magic = valid_bytes.clone();
    bad_magic[0..8].copy_from_slice(b"BADMAGIC");
    let mut bad_ver = valid_bytes.clone();
    bad_ver[8..10].copy_from_slice(&2_u16.to_le_bytes());
    let mut bad_endian = valid_bytes.clone();
    bad_endian[10] = 9;
    let mut bad_ptr = valid_bytes.clone();
    bad_ptr[11] = 16;
    let mut bad_page = valid_bytes.clone();
    bad_page[12..16].copy_from_slice(&3000_u32.to_le_bytes());
    let mut bad_payload_small = valid_bytes.clone();
    bad_payload_small[24..32].copy_from_slice(&u64::from(header.page_size).to_le_bytes());
    let mut bad_payload_align = valid_bytes.clone();
    bad_payload_align[24..32].copy_from_slice(&(u64::from(header.page_size) * 2 + 1).to_le_bytes());
    let mut bad_map_small = valid_bytes.clone();
    bad_map_small[16..24].copy_from_slice(&u64::from(header.page_size).to_le_bytes());
    let mut bad_map_align = valid_bytes.clone();
    bad_map_align[16..24].copy_from_slice(&(header.map_size + 1).to_le_bytes());
    let truncated = valid_bytes[..valid_bytes.len() - 1].to_vec();
    let mut trailing = valid_bytes.clone();
    trailing.push(0xaa);

    for (name, bytes) in [
        ("bad_magic", bad_magic),
        ("bad_ver", bad_ver),
        ("bad_endian", bad_endian),
        ("bad_ptr", bad_ptr),
        ("bad_page", bad_page),
        ("bad_payload_small", bad_payload_small),
        ("bad_payload_align", bad_payload_align),
        ("bad_map_small", bad_map_small),
        ("bad_map_align", bad_map_align),
        ("truncated", truncated),
        ("trailing", trailing),
    ] {
        let env_file = dir.path().join(format!("{name}.slmb"));
        std::fs::write(&env_file, &bytes).unwrap();
        let target_dir = dir.path().join(format!("out-{name}"));
        std::fs::create_dir_all(&target_dir).unwrap();
        let target = target_dir.join("data.mdb");
        let err = verify_and_extract_snapshot_envelope(&env_file, &target, Some(header.page_size))
            .expect_err(&format!("{name} must fail"));
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "{name}: expected Validation, got {err}"
        );
        assert!(
            directory_entries(&target_dir).is_empty(),
            "{name} left files behind"
        );
    }
}

#[test]
fn all_0xff_prefix_walks_and_deletes_work_without_overflow() {
    let dir = temp_dir("shared-lmdb-0xff-prefix");
    let store = open_store(dir.path());
    let p_ff = [0xff_u8, 0xff];
    let k1 = [0xff_u8, 0xff, 0x01];
    let k2 = [0xff_u8, 0xff, 0x02];
    let k3 = [0xff_u8, 0xfe, 0xff];

    store
        .write_transaction(|txn| {
            txn.put("raft_log", &k3, b"before")?;
            txn.put("raft_log", &k1, b"one")?;
            txn.put("raft_log", &k2, b"two")
        })
        .unwrap();

    let scanned = store
        .scan_prefix_with_limit("raft_log", &p_ff, b"", 10)
        .unwrap();
    assert_eq!(
        scanned,
        vec![
            (k1.to_vec(), b"one".to_vec()),
            (k2.to_vec(), b"two".to_vec()),
        ]
    );

    store
        .read_transaction(|txn| {
            let mut seen = Vec::new();
            txn.walk_prefix("raft_log", &p_ff, &p_ff, |k, _| {
                seen.push(k.to_vec());
                Ok(())
            })?;
            assert_eq!(seen, vec![k1.to_vec(), k2.to_vec()]);
            Ok(())
        })
        .unwrap();

    let deleted = store
        .write_transaction(|txn| txn.delete_prefix("raft_log", &p_ff))
        .unwrap();
    assert_eq!(deleted, 2);
    assert_eq!(
        store.scan("raft_log").unwrap(),
        vec![(k3.to_vec(), b"before".to_vec())]
    );
}

#[test]
fn infer_durability_handles_map_async_and_all_modes() {
    use shared_lmdb::DurabilityMode;

    let cases = [
        (heed::EnvFlags::MAP_ASYNC, DurabilityMode::NoSync),
        (heed::EnvFlags::NO_SYNC, DurabilityMode::NoSync),
        (heed::EnvFlags::NO_META_SYNC, DurabilityMode::NoMetaSync),
        (heed::EnvFlags::empty(), DurabilityMode::Sync),
    ];

    for (flags, expected) in cases {
        let dir = temp_dir("shared-lmdb-infer-durability");
        // SAFETY: dedicated tempdir, single open.
        let env = unsafe {
            let mut opts = heed::EnvOpenOptions::new().read_txn_without_tls();
            opts.max_dbs(4);
            if !flags.is_empty() {
                opts.flags(flags);
            }
            opts.open(dir.path())
        }
        .expect("open env");
        let store = LmdbMultiDbStore::from_env(env, ["db1"], "infer-test").expect("from_env");
        assert_eq!(store.durability(), expected, "flags={flags:?}");
    }
}

#[test]
fn on_disk_map_size_and_prepare_for_closing_and_renamed_dir_double_open_guard() {
    let dir = temp_dir("shared-lmdb-ondisk-mapsize");
    let custom_map_size = 64 * 1024 * 1024;
    let img_dir = dir.path().join("img");

    // Read-write open must reject with_on_disk_map_size() (map_size_bytes == 0).
    let rw_err = LmdbMultiDbStore::open(
        &img_dir,
        MultiDbStoreConfig::new(["db1"]).with_on_disk_map_size(),
        "rw-zero",
    )
    .expect_err("rw open must reject zero map size");
    assert!(matches!(rw_err, LmdbError::Validation(_)));

    let mut cfg = MultiDbStoreConfig::new(["db1"]);
    cfg.map_size_bytes = custom_map_size;
    let store = LmdbMultiDbStore::open(&img_dir, cfg, "custom-map").expect("open custom map");
    store
        .write_transaction(|txn| txn.put("db1", b"k", b"v"))
        .expect("seed");
    store.force_sync().expect("sync");
    store.prepare_for_closing().wait();

    // Open read-only adopting the on-disk map size.
    let ro = LmdbMultiDbStore::open_existing_read_only(
        &img_dir,
        MultiDbStoreConfig::new(["db1"]).with_on_disk_map_size(),
        "ro-ondisk",
    )
    .expect("open read-only with on-disk map size");
    assert_eq!(ro.read("db1", b"k").unwrap(), Some(b"v".to_vec()));
    drop(ro);

    // On Unix, opening the same (dev, ino) via a renamed directory while open must fail.
    #[cfg(unix)]
    {
        let dir_a = dir.path().join("dir_a");
        let dir_b = dir.path().join("dir_b");
        let live = LmdbMultiDbStore::open(&dir_a, MultiDbStoreConfig::new(["db1"]), "live-a")
            .expect("open dir_a");
        live.write_transaction(|txn| txn.put("db1", b"k", b"still-alive"))
            .unwrap();
        std::fs::rename(&dir_a, &dir_b).expect("rename open env dir");

        let double_open_err =
            LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["db1"]), "reopen-b")
                .expect_err("different-path reopen of same (dev, ino) must fail");
        assert!(matches!(double_open_err, LmdbError::Validation(_)));

        // Original handle remains usable and unaffected.
        assert_eq!(
            live.read("db1", b"k").unwrap(),
            Some(b"still-alive".to_vec())
        );
        live.prepare_for_closing().wait();

        // After closing the original handle, opening dir_b succeeds.
        let reopened = LmdbMultiDbStore::open(
            &dir_b,
            MultiDbStoreConfig::new(["db1"]),
            "reopen-after-close",
        )
        .expect("reopen after close");
        assert_eq!(
            reopened.read("db1", b"k").unwrap(),
            Some(b"still-alive".to_vec())
        );
    }
}

#[test]
fn multi_db_open_guards_against_migration_journal_and_lock() {
    let parent = temp_dir("shared-lmdb-multidb-mig-guard");
    let target = parent.path().join("mydb");
    let seed = open_store(&target);
    seed.write_transaction(|txn| txn.put("raft_log", b"k", b"v"))
        .expect("seed");
    seed.force_sync().expect("sync");
    seed.prepare_for_closing().wait();

    let journal = parent.path().join(".mydb.migration.journal");
    std::fs::write(&journal, b"cutover-in-progress").expect("write journal");

    for res in [
        LmdbMultiDbStore::open(
            &target,
            MultiDbStoreConfig::new(["raft_log"]),
            "rw-journal-blocked",
        ),
        LmdbMultiDbStore::open_existing_read_only(
            &target,
            MultiDbStoreConfig::new(["raft_log"]),
            "ro-journal-blocked",
        ),
    ] {
        assert!(matches!(res, Err(LmdbError::Validation(_))));
    }

    // Symlink to the same directory must NOT bypass the journal check.
    #[cfg(unix)]
    {
        let link = parent.path().join("mydb-link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink mydb");
        assert!(matches!(
            LmdbMultiDbStore::open(&link, MultiDbStoreConfig::new(["raft_log"]), "link-rw"),
            Err(LmdbError::Validation(_))
        ));
        assert!(matches!(
            LmdbMultiDbStore::open_existing_read_only(
                &link,
                MultiDbStoreConfig::new(["raft_log"]),
                "link-ro"
            ),
            Err(LmdbError::Validation(_))
        ));
    }

    // Child process opening "." must also detect the canonical sibling journal.
    let child_env = "SHARED_LMDB_DOT_JOURNAL_CHILD";
    let status = std::process::Command::new(std::env::current_exe().expect("current_exe"))
        .args([
            "--exact",
            "multi_db_open_dot_with_journal_child",
            "--nocapture",
        ])
        .current_dir(&target)
        .env(child_env, "1")
        .status()
        .expect("spawn dot-journal child");
    assert!(status.success(), "dot-journal child failed: {status}");

    std::fs::remove_file(&journal).expect("remove journal");

    // Held exclusive sibling `.mydb.migration.lock` must block both rw and ro opens.
    let lock_path = parent.path().join(".mydb.migration.lock");
    let lock_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .expect("create migration lock");
    lock_file.try_lock().expect("acquire exclusive lock");
    assert!(matches!(
        LmdbMultiDbStore::open(&target, MultiDbStoreConfig::new(["raft_log"]), "rw-locked"),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        LmdbMultiDbStore::open_existing_read_only(
            &target,
            MultiDbStoreConfig::new(["raft_log"]),
            "ro-locked"
        ),
        Err(LmdbError::Validation(_))
    ));
    drop(lock_file);

    // After lock is released and journal is gone, open succeeds cleanly.
    let reopened = open_store(&target);
    assert_eq!(
        reopened.read("raft_log", b"k").unwrap(),
        Some(b"v".to_vec())
    );
}

#[test]
fn multi_db_open_dot_with_journal_child() {
    if std::env::var("SHARED_LMDB_DOT_JOURNAL_CHILD").as_deref() != Ok("1") {
        return;
    }
    let dot = std::path::Path::new(".");
    assert!(matches!(
        LmdbMultiDbStore::open(dot, MultiDbStoreConfig::new(["raft_log"]), "dot-rw"),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        LmdbMultiDbStore::open_existing_read_only(
            dot,
            MultiDbStoreConfig::new(["raft_log"]),
            "dot-ro"
        ),
        Err(LmdbError::Validation(_))
    ));
}

#[test]
fn verify_and_extract_rejects_forged_payload_len_live_env_and_supports_rw_reopen() {
    let dir = temp_dir("shared-lmdb-extract-hardening");
    let src_dir = dir.path().join("src");
    let store = open_store(&src_dir);
    store
        .write_transaction(|txn| txn.put("raft_log", b"k1", b"v1"))
        .expect("seed");

    let envelope_path = dir.path().join("snap.slmb");
    let header = store
        .export_snapshot_envelope(&envelope_path)
        .expect("export envelope");

    // 1. Forged payload_len larger than file length fails before creating any temp file.
    let forged_path = dir.path().join("forged.slmb");
    let mut forged = std::fs::read(&envelope_path).expect("read valid envelope");
    let fake_len = header
        .payload_len
        .saturating_add(u64::from(header.page_size));
    forged[24..32].copy_from_slice(&fake_len.to_le_bytes());
    std::fs::write(&forged_path, &forged).expect("write forged envelope");

    let forged_out_dir = dir.path().join("forged-out");
    std::fs::create_dir_all(&forged_out_dir).expect("create forged-out dir");
    let forged_err =
        verify_and_extract_snapshot_envelope(&forged_path, &forged_out_dir.join("data.mdb"), None)
            .expect_err("forged payload_len must fail");
    assert!(matches!(forged_err, LmdbError::Validation(_)));
    assert!(directory_entries(&forged_out_dir).is_empty());

    // 2. On Unix, extracting over live data.mdb, lock.mdb, or hardlinks to them fails closed.
    #[cfg(unix)]
    {
        let live_data = store.env_path().join("data.mdb");
        let live_lock = store.env_path().join("lock.mdb");
        let data_link = dir.path().join("live-data-link.mdb");
        let lock_link = dir.path().join("live-lock-link.mdb");
        std::fs::hard_link(&live_data, &data_link).expect("hardlink data.mdb");
        std::fs::hard_link(&live_lock, &lock_link).expect("hardlink lock.mdb");

        for target in [&live_data, &live_lock, &data_link, &lock_link] {
            let err = verify_and_extract_snapshot_envelope(&envelope_path, target, None)
                .expect_err("must refuse extracting over live env file");
            assert!(
                matches!(err, LmdbError::Validation(_)),
                "target {}: got {err}",
                target.display()
            );
        }
    }

    // 3. Valid extracted data.mdb can be reopened read-write and mutated cleanly.
    let rw_dir = dir.path().join("reopened-rw");
    std::fs::create_dir_all(&rw_dir).expect("create rw dir");
    verify_and_extract_snapshot_envelope(&envelope_path, &rw_dir.join("data.mdb"), None)
        .expect("extract valid snapshot");
    let rw = open_store(&rw_dir);
    assert_eq!(rw.read("raft_log", b"k1").unwrap(), Some(b"v1".to_vec()));
    rw.write_transaction(|txn| txn.put("raft_log", b"k2", b"v2"))
        .expect("mutate extracted rw store");
    assert_eq!(rw.read("raft_log", b"k2").unwrap(), Some(b"v2".to_vec()));
}

#[cfg(unix)]
#[test]
fn from_env_registers_open_env_identity_guard() {
    let dir = temp_dir("shared-lmdb-from-env-guard");
    let dir_a = dir.path().join("a");
    let dir_b = dir.path().join("b");
    std::fs::create_dir_all(&dir_a).expect("create dir_a");

    // SAFETY: dedicated tempdir, single open.
    let env = unsafe {
        shared_lmdb::heed::EnvOpenOptions::new()
            .read_txn_without_tls()
            .max_dbs(4)
            .open(&dir_a)
            .expect("open env")
    };
    let live = LmdbMultiDbStore::from_env(env.clone(), ["db1"], "from-env-live")
        .expect("wrap with from_env");
    // Re-wrapping the same canonical path increments refcount cleanly.
    let live_dup =
        LmdbMultiDbStore::from_env(env, ["db1"], "from-env-dup").expect("second from_env");
    live.write_transaction(|txn| txn.put("db1", b"k", b"v"))
        .expect("write");

    std::fs::rename(&dir_a, &dir_b).expect("rename dir_a -> dir_b");
    let err = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["db1"]), "reopen-b")
        .expect_err("different-path reopen of from_env store must fail");
    assert!(matches!(err, LmdbError::Validation(_)));

    assert_eq!(live_dup.read("db1", b"k").unwrap(), Some(b"v".to_vec()));
    drop(live_dup);
    // Still blocked while first handle is alive.
    let err2 = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["db1"]), "reopen-b-2")
        .expect_err("still blocked while first from_env handle is alive");
    assert!(matches!(err2, LmdbError::Validation(_)));

    live.prepare_for_closing().wait();
    let reopened = LmdbMultiDbStore::open(
        &dir_b,
        MultiDbStoreConfig::new(["db1"]),
        "reopen-after-close",
    )
    .expect("reopen succeeds after close");
    assert_eq!(reopened.read("db1", b"k").unwrap(), Some(b"v".to_vec()));
}

#[cfg(unix)]
#[test]
fn open_env_guard_reaps_retired_handle_only_after_last_env_clone_drops() {
    let dir = temp_dir("shared-lmdb-retired-guard");
    let dir_a = dir.path().join("a");
    let dir_b = dir.path().join("b");
    let store = LmdbMultiDbStore::open(&dir_a, MultiDbStoreConfig::new(["db1"]), "retired-a")
        .expect("open dir_a");
    store
        .write_transaction(|txn| txn.put("db1", b"k", b"persisted"))
        .expect("write");

    let raw = store.env().clone();
    drop(store);
    std::fs::rename(&dir_a, &dir_b).expect("rename dir_a -> dir_b");

    // While the cloned raw heed::Env is still alive, the retired entry keeps
    // different-path reopens and snapshot overwrites blocked.
    let err = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["db1"]), "reopen-b")
        .expect_err("retired-but-still-open env must reject different-path reopen");
    assert!(matches!(err, LmdbError::Validation(_)));

    let other_dir = dir.path().join("other");
    let other = LmdbMultiDbStore::open(&other_dir, MultiDbStoreConfig::new(["db1"]), "other")
        .expect("open other");
    assert!(matches!(
        other.copy_env_image_fast(&dir_b.join("data.mdb")),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        other.export_snapshot_envelope(&dir_b.join("lock.mdb")),
        Err(LmdbError::Validation(_))
    ));
    drop(other);

    raw.prepare_for_closing().wait();

    // Once the last raw Env reference finishes closing, reopen succeeds cleanly.
    let reopened = LmdbMultiDbStore::open(
        &dir_b,
        MultiDbStoreConfig::new(["db1"]),
        "reopen-after-retired-close",
    )
    .expect("reopen succeeds once retired env closes");
    assert_eq!(
        reopened.read("db1", b"k").unwrap(),
        Some(b"persisted".to_vec())
    );
}

#[test]
fn snapshot_copy_and_export_reject_other_open_store_files() {
    let dir = temp_dir("shared-lmdb-cross-store-snapshot");
    let dir_a = dir.path().join("a");
    let dir_b = dir.path().join("b");
    let store_a = LmdbMultiDbStore::open(&dir_a, MultiDbStoreConfig::new(["db1"]), "snap-a")
        .expect("open store_a");
    let store_b = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["db1"]), "snap-b")
        .expect("open store_b");
    store_a
        .write_transaction(|txn| txn.put("db1", b"a", b"1"))
        .expect("seed a");
    store_b
        .write_transaction(|txn| txn.put("db1", b"b", b"2"))
        .expect("seed b");

    let b_data = store_b.env_path().join("data.mdb");
    let b_lock = store_b.env_path().join("lock.mdb");
    for target in [&b_data, &b_lock] {
        assert!(
            matches!(
                store_a.copy_env_image_fast(target),
                Err(LmdbError::Validation(_))
            ),
            "copy_env_image_fast must reject other open store file {}",
            target.display()
        );
        assert!(
            matches!(
                store_a.export_snapshot_envelope(target),
                Err(LmdbError::Validation(_))
            ),
            "export_snapshot_envelope must reject other open store file {}",
            target.display()
        );
    }

    #[cfg(unix)]
    {
        let data_link = dir.path().join("b-data-hardlink.mdb");
        let lock_link = dir.path().join("b-lock-hardlink.mdb");
        std::fs::hard_link(&b_data, &data_link).expect("hardlink b data.mdb");
        std::fs::hard_link(&b_lock, &lock_link).expect("hardlink b lock.mdb");
        for target in [&data_link, &lock_link] {
            assert!(matches!(
                store_a.copy_env_image_fast(target),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store_a.export_snapshot_envelope(target),
                Err(LmdbError::Validation(_))
            ));
        }
    }

    assert_eq!(store_b.read("db1", b"b").unwrap(), Some(b"2".to_vec()));
}

#[cfg(unix)]
#[test]
fn non_utf8_unix_dir_enforces_migration_journal_and_lock_guard() {
    use std::ffi::{OsStr, OsString};
    use std::os::unix::ffi::OsStrExt;

    let parent = temp_dir("shared-lmdb-non-utf8-mig-guard");
    // Always verify `sub/../` dot-dot normalization on every Unix filesystem (including APFS).
    let utf8_leaf = "db-dotdot";
    let utf8_journal = parent
        .path()
        .join(format!(".{utf8_leaf}.migration.journal"));
    std::fs::write(&utf8_journal, b"cutover-in-progress").expect("write dotdot journal");
    let dotted_utf8 = parent.path().join("sub").join("..").join(utf8_leaf);
    assert!(matches!(
        LmdbMultiDbStore::open(
            &dotted_utf8,
            MultiDbStoreConfig::new(["raft_log"]),
            "dotdot-guard"
        ),
        Err(LmdbError::Validation(_))
    ));
    std::fs::remove_file(&utf8_journal).expect("cleanup dotdot journal");

    let raw_name = OsStr::from_bytes(b"db-\xff\xfe");
    let target = parent.path().join(raw_name);
    if let Err(err) = std::fs::create_dir(&target) {
        // macOS APFS rejects non-UTF-8 filenames at the kernel VFS layer with EILSEQ (92);
        // Linux ext4/tmpfs permits raw non-UTF-8 bytes and executes the full on-disk check.
        if err.raw_os_error() == Some(libc::EILSEQ) {
            return;
        }
        panic!("unexpected create_dir failure for non-UTF-8 path: {err}");
    }
    let seed = open_store(&target);
    seed.write_transaction(|txn| txn.put("raft_log", b"k", b"v"))
        .expect("seed");
    seed.force_sync().expect("sync");
    seed.prepare_for_closing().wait();

    let mut journal_name = OsString::from(".");
    journal_name.push(raw_name);
    journal_name.push(".migration.journal");
    let journal = parent.path().join(journal_name);
    std::fs::write(&journal, b"cutover-in-progress").expect("write non-utf8 journal");

    assert!(matches!(
        LmdbMultiDbStore::open(&target, MultiDbStoreConfig::new(["raft_log"]), "nonutf8-rw"),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        LmdbMultiDbStore::open_existing_read_only(
            &target,
            MultiDbStoreConfig::new(["raft_log"]),
            "nonutf8-ro"
        ),
        Err(LmdbError::Validation(_))
    ));

    // Also verify normalized `..` traversal still detects the sibling journal.
    let dotted_target = parent.path().join("sub").join("..").join(raw_name);
    assert!(matches!(
        LmdbMultiDbStore::open(
            &dotted_target,
            MultiDbStoreConfig::new(["raft_log"]),
            "nonutf8-dotted"
        ),
        Err(LmdbError::Validation(_))
    ));
    std::fs::remove_file(&journal).expect("remove journal");

    let mut lock_name = OsString::from(".");
    lock_name.push(raw_name);
    lock_name.push(".migration.lock");
    let lock_path = parent.path().join(lock_name);
    let lock_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .expect("create non-utf8 lock");
    lock_file.try_lock().expect("lock exclusive");
    assert!(matches!(
        LmdbMultiDbStore::open(
            &target,
            MultiDbStoreConfig::new(["raft_log"]),
            "nonutf8-lock"
        ),
        Err(LmdbError::Validation(_))
    ));
    drop(lock_file);

    let reopened = open_store(&target);
    assert_eq!(
        reopened.read("raft_log", b"k").unwrap(),
        Some(b"v".to_vec())
    );
}

#[cfg(unix)]
#[test]
fn cross_kind_and_same_dir_inode_aliasing_is_rejected() {
    let dir = temp_dir("shared-lmdb-cross-kind-inode");
    let dir_a = dir.path().join("a");
    let dir_b = dir.path().join("b");
    let dir_c = dir.path().join("c");

    // 1. dir_b/lock.mdb hardlinked and symlinked to live dir_a/data.mdb.
    let store_a = open_store(&dir_a);
    store_a
        .write_transaction(|txn| txn.put("raft_log", b"k", b"intact"))
        .expect("seed a");
    store_a.force_sync().expect("sync a");
    let data_a_before = data_file_bytes(&dir_a);

    std::fs::create_dir_all(&dir_b).expect("create dir_b");
    std::fs::hard_link(dir_a.join("data.mdb"), dir_b.join("lock.mdb"))
        .expect("hardlink b/lock.mdb -> a/data.mdb");
    let err = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["raft_log"]), "b-hardlink")
        .expect_err("lock.mdb hardlinked to live data.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert_eq!(data_file_bytes(&dir_a), data_a_before);

    std::fs::remove_file(dir_b.join("lock.mdb")).expect("remove hardlink lock.mdb");
    std::os::unix::fs::symlink(dir_a.join("data.mdb"), dir_b.join("lock.mdb"))
        .expect("symlink b/lock.mdb -> a/data.mdb");
    let err = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["raft_log"]), "b-symlink")
        .expect_err("lock.mdb symlinked to live data.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert_eq!(data_file_bytes(&dir_a), data_a_before);
    std::fs::remove_file(dir_b.join("lock.mdb")).expect("remove symlink lock.mdb");

    // 2. dir_c/data.mdb hardlinked to live dir_a/lock.mdb (live and retired).
    std::fs::create_dir_all(&dir_c).expect("create dir_c");
    std::fs::hard_link(dir_a.join("lock.mdb"), dir_c.join("data.mdb"))
        .expect("hardlink c/data.mdb -> a/lock.mdb");
    let err = LmdbMultiDbStore::open(&dir_c, MultiDbStoreConfig::new(["raft_log"]), "c-live")
        .expect_err("data.mdb hardlinked to live lock.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );

    let raw_a = store_a.env().clone();
    drop(store_a);
    let err = LmdbMultiDbStore::open(&dir_c, MultiDbStoreConfig::new(["raft_log"]), "c-retired")
        .expect_err("data.mdb hardlinked to retired lock.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );

    // 2b. dir_b/lock.mdb hardlinked to retired dir_a/data.mdb.
    std::fs::hard_link(dir_a.join("data.mdb"), dir_b.join("lock.mdb"))
        .expect("hardlink b/lock.mdb -> retired a/data.mdb");
    let err = LmdbMultiDbStore::open(&dir_b, MultiDbStoreConfig::new(["raft_log"]), "b-retired")
        .expect_err("lock.mdb hardlinked to retired data.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    std::fs::remove_file(dir_b.join("lock.mdb")).expect("cleanup b/lock.mdb");

    raw_a.prepare_for_closing().wait();
    assert_eq!(data_file_bytes(&dir_a), data_a_before);

    // 3. Same-dir dir_a/lock.mdb hardlinked to dir_a/data.mdb after clean close.
    std::fs::remove_file(dir_a.join("lock.mdb")).expect("remove real a/lock.mdb");
    std::fs::hard_link(dir_a.join("data.mdb"), dir_a.join("lock.mdb"))
        .expect("hardlink a/lock.mdb -> a/data.mdb");
    let err = LmdbMultiDbStore::open(&dir_a, MultiDbStoreConfig::new(["raft_log"]), "a-same-dir")
        .expect_err("same-dir data.mdb == lock.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert_eq!(data_file_bytes(&dir_a), data_a_before);

    std::fs::remove_file(dir_a.join("lock.mdb")).expect("unlink bogus a/lock.mdb");
    let reopened = open_store(&dir_a);
    assert_eq!(
        reopened.read("raft_log", b"k").unwrap(),
        Some(b"intact".to_vec())
    );
}

#[cfg(unix)]
#[test]
fn open_rejects_symlink_data_and_lock_files_without_overwriting_or_creating_targets() {
    use shared_lmdb::{LmdbTimeseriesStore, RotationPolicy, StoreConfig};

    let dir = temp_dir("shared-lmdb-symlink-data-lock");
    let victim = dir.path().join("victim.txt");
    std::fs::write(&victim, b"precious-data").expect("write victim");
    let dangling_lock = dir.path().join("nonexistent_lock");
    let dangling_data = dir.path().join("nonexistent_data");

    // 1. Symlink lock.mdb -> existing unrelated file (victim.txt)
    let lock_victim_dir = dir.path().join("lock_victim");
    std::fs::create_dir_all(&lock_victim_dir).expect("create lock_victim_dir");
    std::os::unix::fs::symlink(&victim, lock_victim_dir.join("lock.mdb"))
        .expect("symlink lock.mdb -> victim");

    let err = LmdbMultiDbStore::open(
        &lock_victim_dir,
        MultiDbStoreConfig::new(["raft_log"]),
        "multi-lock-victim",
    )
    .expect_err("multi-db open must reject symlink lock.mdb -> victim");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert_eq!(
        std::fs::read(&victim).expect("read victim"),
        b"precious-data"
    );

    let err = LmdbTimeseriesStore::open(
        &lock_victim_dir,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "ts-lock-victim",
    )
    .expect_err("timeseries open must reject symlink lock.mdb -> victim");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert_eq!(
        std::fs::read(&victim).expect("read victim"),
        b"precious-data"
    );

    // 2. Dangling symlink lock.mdb -> nonexistent_lock
    let lock_dangling_dir = dir.path().join("lock_dangling");
    std::fs::create_dir_all(&lock_dangling_dir).expect("create lock_dangling_dir");
    std::os::unix::fs::symlink(&dangling_lock, lock_dangling_dir.join("lock.mdb"))
        .expect("symlink lock.mdb -> nonexistent_lock");

    let err = LmdbMultiDbStore::open(
        &lock_dangling_dir,
        MultiDbStoreConfig::new(["raft_log"]),
        "multi-lock-dangling",
    )
    .expect_err("multi-db open must reject dangling symlink lock.mdb");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert!(
        !dangling_lock.exists(),
        "dangling lock target must not be created"
    );

    let err = LmdbTimeseriesStore::open(
        &lock_dangling_dir,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "ts-lock-dangling",
    )
    .expect_err("timeseries open must reject dangling symlink lock.mdb");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert!(
        !dangling_lock.exists(),
        "dangling lock target must not be created"
    );

    // 3. Dangling symlink data.mdb -> nonexistent_data
    let data_dangling_dir = dir.path().join("data_dangling");
    std::fs::create_dir_all(&data_dangling_dir).expect("create data_dangling_dir");
    std::os::unix::fs::symlink(&dangling_data, data_dangling_dir.join("data.mdb"))
        .expect("symlink data.mdb -> nonexistent_data");

    let err = LmdbMultiDbStore::open(
        &data_dangling_dir,
        MultiDbStoreConfig::new(["raft_log"]),
        "multi-data-dangling",
    )
    .expect_err("multi-db open must reject dangling symlink data.mdb");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert!(
        !dangling_data.exists(),
        "dangling data target must not be created"
    );

    let err = LmdbTimeseriesStore::open(
        &data_dangling_dir,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "ts-data-dangling",
    )
    .expect_err("timeseries open must reject dangling symlink data.mdb");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert!(
        !dangling_data.exists(),
        "dangling data target must not be created"
    );
}

#[cfg(unix)]
#[test]
fn open_rejects_fifo_data_and_lock_files_without_blocking() {
    use shared_lmdb::{LmdbTimeseriesStore, RotationPolicy, StoreConfig};
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    fn mkfifo(path: &std::path::Path) {
        let c = CString::new(path.as_os_str().as_bytes()).expect("cstr");
        let rc = unsafe { libc::mkfifo(c.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
    }

    let dir = temp_dir("shared-lmdb-fifo-data-lock");

    // 1. FIFO at data.mdb with open_existing_read_only
    let data_fifo_dir = dir.path().join("data_fifo");
    std::fs::create_dir_all(&data_fifo_dir).expect("create data_fifo_dir");
    mkfifo(&data_fifo_dir.join("data.mdb"));

    let (tx, rx) = mpsc::channel();
    let path_for_thread = data_fifo_dir.clone();
    std::thread::spawn(move || {
        let res = LmdbMultiDbStore::open_existing_read_only(
            &path_for_thread,
            MultiDbStoreConfig::new(["raft_log"]),
            "ro-fifo-data",
        );
        let _ = tx.send(res.map(|_| ()));
    });
    let res = rx
        .recv_timeout(Duration::from_secs(2))
        .expect("open_existing_read_only on FIFO data.mdb must not block");
    let err = res.expect_err("FIFO data.mdb must be rejected");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );

    // 2. FIFO at lock.mdb with LmdbMultiDbStore::open and LmdbTimeseriesStore::open
    let lock_fifo_dir = dir.path().join("lock_fifo");
    std::fs::create_dir_all(&lock_fifo_dir).expect("create lock_fifo_dir");
    mkfifo(&lock_fifo_dir.join("lock.mdb"));

    let err = LmdbMultiDbStore::open(
        &lock_fifo_dir,
        MultiDbStoreConfig::new(["raft_log"]),
        "multi-fifo-lock",
    )
    .expect_err("FIFO lock.mdb must be rejected by multi-db open");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );

    let err = LmdbTimeseriesStore::open(
        &lock_fifo_dir,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "ts-fifo-lock",
    )
    .expect_err("FIFO lock.mdb must be rejected by timeseries open");
    assert!(
        matches!(err, LmdbError::Validation(_)),
        "expected Validation, got {err:?}"
    );
}
