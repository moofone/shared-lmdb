use shared_lmdb::{LmdbError, LmdbMultiDbStore, MultiDbStoreConfig};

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
