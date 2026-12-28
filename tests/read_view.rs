use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use shared_lmdb::{LmdbError, LmdbMultiDbReadView, LmdbMultiDbStore, MultiDbStoreConfig};

fn store(map_size_bytes: usize) -> (tempfile::TempDir, LmdbMultiDbStore) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = MultiDbStoreConfig::new(["rows"]);
    config.map_size_bytes = map_size_bytes;
    let store = LmdbMultiDbStore::open(dir.path(), config, "read-view-test").unwrap();
    (dir, store)
}

fn write(store: &LmdbMultiDbStore, keys: std::ops::Range<u32>, fill: u8) -> Result<(), LmdbError> {
    store.write_transaction(|tx| {
        for key in keys {
            tx.put("rows", &key.to_be_bytes(), &[fill; 1000])?;
        }
        Ok(())
    })
}

#[test]
fn a_view_keeps_one_state_on_any_thread_while_writes_go_on() {
    let (_dir, store) = store(32 << 20);
    write(&store, 0..500, 1).unwrap();
    let view = store.open_read_view().unwrap();
    write(&store, 0..600, 2).unwrap();
    store
        .write_transaction(|tx| tx.delete("rows", &7_u32.to_be_bytes()))
        .unwrap();
    let rows = std::thread::spawn(move || {
        let mut rows = 0;
        view.txn()
            .walk_prefix_while("rows", b"", &[0], |_, value| {
                assert_eq!(value, [1; 1000]);
                rows += 1;
                Ok(std::ops::ControlFlow::Continue(()))
            })
            .unwrap();
        rows
    });
    assert_eq!(rows.join().unwrap(), 500);
    assert_eq!(store.read("rows", &7_u32.to_be_bytes()).unwrap(), None);
}

/// Without a view, rewriting the same rows reuses pages and the file stays as it
/// is. With one, it grows; once the view is gone, the pages are reused again.
#[test]
fn only_a_view_makes_rewrites_use_up_the_end_of_the_file() {
    let (_dir, store) = store(32 << 20);
    for fill in 0..5 {
        write(&store, 0..1000, fill).unwrap();
    }
    let before = store.never_used_bytes();
    assert!(before > 16 << 20 && before < 32 << 20, "{before}");
    for fill in 0..20 {
        write(&store, 0..1000, fill).unwrap();
    }
    assert_eq!(store.never_used_bytes(), before);
    let view = store.open_read_view().unwrap();
    for fill in 0..6 {
        write(&store, 0..1000, fill).unwrap();
    }
    let held = store.never_used_bytes();
    assert!(held < before - (4 << 20), "{held} of {before}");
    drop(view);
    for fill in 0..20 {
        write(&store, 0..1000, fill).unwrap();
    }
    assert_eq!(store.never_used_bytes(), held);
}

/// A store with a view that `when_full` drops, and whether it is still open.
fn with_view(store: &LmdbMultiDbStore) -> Arc<Mutex<Option<LmdbMultiDbReadView>>> {
    let view = Arc::new(Mutex::new(Some(store.open_read_view().unwrap())));
    let held = view.clone();
    store.when_full(move |_| drop(held.lock().unwrap().take()));
    view
}

/// A write that finds the map full ends the view and runs once more. Nothing of
/// its first run is left, and no write before it runs twice.
#[test]
fn a_write_without_room_ends_the_view_and_runs_once_more() {
    let (_dir, store) = store(8 << 20);
    write(&store, 0..2000, 1).unwrap();
    let view = with_view(&store);
    let mut all_runs = Vec::new();
    for fill in 0..20 {
        let runs = AtomicU32::new(0);
        store
            .write_transaction_with_retry(|tx| {
                runs.fetch_add(1, Relaxed);
                assert_eq!(tx.get("rows", b"run")?, None, "the first run left a row");
                tx.put("rows", b"run", b"")?;
                for key in 0..500_u32 {
                    tx.put("rows", &key.to_be_bytes(), &[fill; 1000])?;
                }
                tx.delete("rows", b"run")
            })
            .unwrap_or_else(|why| panic!("write {fill}: {why}"));
        all_runs.push(runs.into_inner());
    }
    assert_eq!(all_runs.iter().filter(|runs| **runs == 2).count(), 1);
    assert_eq!(all_runs.iter().sum::<u32>(), 21);
    assert!(view.lock().unwrap().is_none());
    for key in 0..500_u32 {
        let row = store.read("rows", &key.to_be_bytes()).unwrap();
        assert_eq!(row, Some(vec![19; 1000]));
    }
}

/// A map that is full without any view: one more run, and then the error. It
/// does not matter what the caller makes of the error of LMDB.
#[test]
fn a_write_to_a_full_map_fails_after_the_second_run() {
    let (_dir, store) = store(4 << 20);
    let runs = AtomicU32::new(0);
    let fill = || {
        store
            .write_transaction_with_retry(|tx| {
                runs.fetch_add(1, Relaxed);
                (0..8000_u32).try_for_each(|key| {
                    tx.put("rows", &key.to_be_bytes(), &[1; 1000])
                        .map_err(|_| LmdbError::Validation("no room".into()))
                })
            })
            .unwrap_err()
    };
    fill();
    assert_eq!(runs.swap(0, Relaxed), 1, "nothing to end");
    store.when_full(|_| {});
    assert!(matches!(fill(), LmdbError::Validation(_)));
    assert_eq!(runs.into_inner(), 2);
    assert_eq!(store.read("rows", &0_u32.to_be_bytes()).unwrap(), None);
    write(&store, 0..100, 1).unwrap();
}

/// Neither an error that has nothing to do with the room runs again, nor a
/// plain `write_transaction`.
#[test]
fn nothing_else_runs_twice() {
    let (_dir, store) = store(4 << 20);
    let view = with_view(&store);
    let runs = AtomicU32::new(0);
    store
        .write_transaction_with_retry(|_| {
            runs.fetch_add(1, Relaxed);
            Err::<(), _>(LmdbError::Conflict("no".into()))
        })
        .unwrap_err();
    assert_eq!(runs.swap(0, Relaxed), 1);
    write(&store, 0..8000, 1).unwrap_err();
    assert!(view.lock().unwrap().is_some());
}

/// The last pages may go to the rows, so that only the commit finds none.
#[test]
fn a_commit_without_room_ends_the_view_and_runs_once_more() {
    let mut at_commit = 0;
    for pages in 1..=256 {
        let (_dir, store) = store(1 << 20);
        write(&store, 0..400, 1).unwrap();
        // The view holds the pages of these rows, which are free without it.
        let view = with_view(&store);
        store
            .write_transaction(|tx| tx.delete_prefix("rows", &[0]))
            .unwrap();
        store
            .write_transaction(|tx| tx.put("rows", b"small", b""))
            .unwrap();
        let value = vec![7; pages * 4096 - 16];
        let all_put = AtomicU32::new(0);
        let written = store.write_transaction_with_retry(|tx| {
            tx.put("rows", b"large", &value)?;
            all_put.fetch_add(1, Relaxed);
            Ok(())
        });
        let stored = store.read("rows", b"large").unwrap();
        assert_eq!(stored, written.is_ok().then_some(value), "{pages} pages");
        if all_put.into_inner() == 2 {
            written.unwrap_or_else(|why| panic!("{pages} pages: {why}"));
            assert!(view.lock().unwrap().is_none());
            at_commit += 1;
        }
    }
    assert!(at_commit > 0, "no commit lacked room");
}

/// Code that writes through the transaction of heed itself is covered, and so is
/// code that says nothing about the error.
#[test]
fn it_does_not_matter_who_met_the_full_map_or_whether_it_told() {
    let dir = tempfile::tempdir().unwrap();
    let env = unsafe {
        heed::EnvOpenOptions::new()
            .read_txn_without_tls()
            .map_size(8 << 20)
            .max_dbs(4)
            .open(dir.path())
            .unwrap()
    };
    let store = LmdbMultiDbStore::from_env(env.clone(), ["rows"], "own-env").unwrap();
    let mut init = env.write_txn().unwrap();
    let own = env
        .create_database::<heed::types::Bytes, heed::types::Bytes>(&mut init, Some("own"))
        .unwrap();
    init.commit().unwrap();
    for fill in 0..40_u8 {
        if fill % 10 == 0 {
            with_view(&store);
        }
        store
            .write_transaction_with_retry(|tx| {
                let wtxn = tx.write_txn_for(&env).expect("the same file");
                for key in 0..500_u32 {
                    let _ = own.put(wtxn, &key.to_be_bytes(), &[fill; 1000]);
                }
                Ok(())
            })
            .unwrap_or_else(|why| panic!("write {fill}: {why}"));
        let read = env.read_txn().unwrap();
        let row = own.get(&read, &499_u32.to_be_bytes()).unwrap();
        assert_eq!(row, Some(&[fill; 1000][..]));
    }
}
