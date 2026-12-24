use std::ffi::OsString;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::{Arc, Barrier};

use shared_lmdb::{
    DurabilityMode, KeyEncoding, LmdbError, LmdbTimeseriesStore, META_DB_NAME, RotationPolicy,
    StoreConfig, heed, resolve_data_dir,
};

const ALL_ENCODINGS: [KeyEncoding; 2] = [KeyEncoding::AsciiPadded20, KeyEncoding::BinaryBe64];

fn temp_dir(name: &str) -> tempfile::TempDir {
    tempfile::Builder::new()
        .prefix(name)
        .tempdir()
        .expect("tempdir")
}

fn open_store(root: &Path, policy: RotationPolicy) -> LmdbTimeseriesStore {
    let cfg = StoreConfig::new("ts", policy);
    LmdbTimeseriesStore::open(root, cfg, "test-store").expect("open store")
}

fn open_store_with_encoding(
    root: &Path,
    policy: RotationPolicy,
    encoding: KeyEncoding,
) -> LmdbTimeseriesStore {
    let cfg = StoreConfig::new("ts", policy).with_key_encoding(encoding);
    LmdbTimeseriesStore::open(root, cfg, "test-store").expect("open store")
}

fn payload(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn decode_u64(raw: &[u8]) -> u64 {
    let mut b = [0_u8; 8];
    b.copy_from_slice(raw);
    u64::from_le_bytes(b)
}

fn child_series_key(parent: &str, child: &str, encoding: KeyEncoding) -> String {
    let sep = encoding.separator_byte() as char;
    format!("{parent}{sep}{child}")
}

struct EnvVarGuard {
    key: &'static str,
    previous: Option<OsString>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &std::ffi::OsStr) -> Self {
        let previous = std::env::var_os(key);
        // SAFETY: tests using this guard use unique env keys not shared across tests.
        unsafe { std::env::set_var(key, value) };
        Self { key, previous }
    }

    fn remove(key: &'static str) -> Self {
        let previous = std::env::var_os(key);
        // SAFETY: tests using this guard use unique env keys not shared across tests.
        unsafe { std::env::remove_var(key) };
        Self { key, previous }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        // SAFETY: paired restoration for the test-local env key.
        unsafe {
            match &self.previous {
                Some(prev) => std::env::set_var(self.key, prev),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

#[test]
fn replace_then_load_is_sorted_and_filtered() {
    let dir = temp_dir("shared-lmdb-replace-load");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });
    let rows = [(3_u64, payload(30)), (1, payload(10)), (2, payload(20))];
    let refs = rows
        .iter()
        .map(|(ts, val)| (*ts, val.as_slice()))
        .collect::<Vec<_>>();
    store.replace_history("BTCUSDT", refs).expect("replace");

    let loaded = store.load_from("BTCUSDT", 2).expect("load from filtered");
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].0, 2);
    assert_eq!(loaded[1].0, 3);
    assert_eq!(decode_u64(&loaded[0].1), 20);
    assert_eq!(decode_u64(&loaded[1].1), 30);
}

#[test]
fn replace_only_affects_target_symbol() {
    let dir = temp_dir("shared-lmdb-symbol-isolation");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });

    store
        .replace_history("BTCUSDT", vec![(1_u64, payload(1).as_slice())])
        .expect("replace btc");
    store
        .replace_history("ETHUSDT", vec![(1_u64, payload(2).as_slice())])
        .expect("replace eth");

    store
        .replace_history("BTCUSDT", vec![(5_u64, payload(5).as_slice())])
        .expect("replace btc again");

    let btc = store.load_from("BTCUSDT", 0).expect("load btc");
    let eth = store.load_from("ETHUSDT", 0).expect("load eth");
    assert_eq!(btc.len(), 1);
    assert_eq!(btc[0].0, 5);
    assert_eq!(eth.len(), 1);
    assert_eq!(eth[0].0, 1);
}

#[test]
fn separator_delimited_series_keys_do_not_leak_to_parent_series() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-separator-isolation");
        let store = open_store_with_encoding(dir.path(), RotationPolicy::Forever, encoding);
        let child_key = child_series_key("tenant-a", "device-42", encoding);

        store
            .upsert_sample(&child_key, 1, b"child-secret", |_| Ok(()))
            .expect("child upsert");

        assert!(
            store
                .load_from("tenant-a", 0)
                .expect("load parent")
                .is_empty(),
            "parent prefix must not read child series rows for {encoding:?}"
        );
        assert_eq!(
            store.load_from(&child_key, 0).expect("load child")[0].1,
            b"child-secret"
        );
        assert_eq!(
            store.max_timestamp("tenant-a").expect("parent max_ts"),
            None
        );
        assert_eq!(
            store.max_timestamp(&child_key).expect("child max_ts"),
            Some(1)
        );
    }
}

#[test]
fn parent_series_mutations_do_not_delete_separator_child_series() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-separator-delete-isolation");
        let store = open_store_with_encoding(dir.path(), RotationPolicy::Forever, encoding);
        let child_key = child_series_key("tenant-a", "device-42", encoding);

        store
            .upsert_sample(&child_key, 1, b"child-secret", |_| Ok(()))
            .expect("child upsert");
        store
            .replace_history("tenant-a", vec![(2_u64, b"parent".as_slice())])
            .expect("replace parent");
        store
            .delete_range("tenant-a", ..)
            .expect("delete parent range");

        let child = store.load_from(&child_key, 0).expect("load child");
        assert_eq!(child.len(), 1, "child lost for {encoding:?}");
        assert_eq!(child[0].1, b"child-secret");
    }
}

#[test]
fn parent_retention_does_not_trim_separator_child_series() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-separator-retention-isolation");
        let store = open_store_with_encoding(
            dir.path(),
            RotationPolicy::Circular { max_count: 1 },
            encoding,
        );
        let child_key = child_series_key("tenant-a", "device-42", encoding);

        store
            .upsert_sample(&child_key, 1, b"child-secret", |_| Ok(()))
            .expect("child upsert");
        store
            .upsert_sample("tenant-a", 10, b"parent-old", |_| Ok(()))
            .expect("parent old upsert");
        store
            .upsert_sample("tenant-a", 11, b"parent-new", |_| Ok(()))
            .expect("parent new upsert");

        let parent = store.load_from("tenant-a", 0).expect("load parent");
        assert_eq!(parent.len(), 1, "parent count wrong for {encoding:?}");
        assert_eq!(parent[0].0, 11);

        let child = store.load_from(&child_key, 0).expect("load child");
        assert_eq!(child.len(), 1, "child trimmed for {encoding:?}");
        assert_eq!(child[0].1, b"child-secret");
    }
}

#[test]
fn key_encoding_mismatch_fails_without_corrupting_existing_rows() {
    let cases = [
        (KeyEncoding::AsciiPadded20, KeyEncoding::BinaryBe64),
        (KeyEncoding::BinaryBe64, KeyEncoding::AsciiPadded20),
    ];
    for (initial, mismatched) in cases {
        let dir = temp_dir("shared-lmdb-encoding-mismatch");
        {
            let store = open_store_with_encoding(dir.path(), RotationPolicy::Forever, initial);
            store
                .upsert_sample("BTCUSDT", 42, payload(420).as_slice(), |_| Ok(()))
                .expect("seed row");
            assert_eq!(store.key_encoding(), initial);
        }

        let err = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Forever).with_key_encoding(mismatched),
            "mismatch-check",
        )
        .expect_err("opening with mismatched encoding must fail");
        assert!(
            matches!(
                err,
                LmdbError::KeyEncodingMismatch {
                    on_disk,
                    requested,
                    ..
                } if on_disk == initial && requested == mismatched
            ),
            "unexpected error: {err}"
        );

        let reopened = open_store_with_encoding(dir.path(), RotationPolicy::Forever, initial);
        let rows = reopened
            .load_from("BTCUSDT", 0)
            .expect("reload intact rows");
        assert_eq!(rows, vec![(42, payload(420))]);
    }
}

#[test]
fn legacy_headerless_db_probes_encoding_and_backfills_meta_on_match() {
    let cases = [
        (
            b"BTCUSDT:00000000000000000042".as_slice(),
            KeyEncoding::AsciiPadded20,
            KeyEncoding::BinaryBe64,
            1_u8,
        ),
        (
            b"BTCUSDT|\0\0\0\0\0\0\0*".as_slice(),
            KeyEncoding::BinaryBe64,
            KeyEncoding::AsciiPadded20,
            2_u8,
        ),
    ];

    for (raw_key, expected_encoding, wrong_encoding, expected_tag) in cases {
        let dir = temp_dir("shared-lmdb-legacy-probe");
        {
            // SAFETY: this test owns the dedicated temporary directory and opens
            // the environment once before dropping it.
            let env = unsafe {
                let mut opts = heed::EnvOpenOptions::new();
                opts.max_dbs(8);
                opts.open(dir.path())
            }
            .expect("open raw legacy env");
            let mut wtxn = env.write_txn().expect("raw write txn");
            let db = env
                .create_database::<heed::types::Bytes, heed::types::Bytes>(&mut wtxn, Some("ts"))
                .expect("create legacy payload db");
            db.put(&mut wtxn, raw_key, payload(42).as_slice())
                .expect("write legacy row");
            wtxn.commit().expect("commit legacy row");
        }

        // Mismatched encoding must fail loudly without modifying the legacy DB.
        let err = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Forever).with_key_encoding(wrong_encoding),
            "legacy-mismatch",
        )
        .expect_err("legacy mismatch must fail");
        assert!(
            matches!(
                err,
                LmdbError::KeyEncodingMismatch {
                    on_disk,
                    requested,
                    ..
                } if on_disk == expected_encoding && requested == wrong_encoding
            ),
            "unexpected legacy mismatch error: {err}"
        );

        // Confirm metadata DB was not persisted by the rejected open.
        {
            // SAFETY: previous store open returned Err and dropped its handle.
            let env = unsafe {
                let mut opts = heed::EnvOpenOptions::new();
                opts.max_dbs(8).flags(heed::EnvFlags::READ_ONLY);
                opts.open(dir.path())
            }
            .expect("inspect legacy env");
            let rtxn = env.read_txn().expect("inspect read txn");
            assert!(
                env.open_database::<heed::types::Bytes, heed::types::Bytes>(
                    &rtxn,
                    Some(META_DB_NAME)
                )
                .expect("probe meta db")
                .is_none(),
                "rejected open must not backfill {META_DB_NAME}"
            );
        }

        // Matching encoding must succeed and read the legacy row intact.
        {
            let store =
                open_store_with_encoding(dir.path(), RotationPolicy::Forever, expected_encoding);
            let rows = store.load_from("BTCUSDT", 0).expect("load legacy row");
            assert_eq!(rows, vec![(42, payload(42))]);
        }

        // Verify `__shared_lmdb_meta` was backfilled with the detected encoding tag.
        {
            // SAFETY: store handle above has been dropped.
            let env = unsafe {
                let mut opts = heed::EnvOpenOptions::new();
                opts.max_dbs(8).flags(heed::EnvFlags::READ_ONLY);
                opts.open(dir.path())
            }
            .expect("inspect backfilled env");
            let rtxn = env.read_txn().expect("inspect backfilled read txn");
            let meta_db = env
                .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
                .expect("open backfilled meta db")
                .expect("meta db must be backfilled");
            let raw_meta = meta_db
                .get(&rtxn, b"schema_meta_v1")
                .expect("read schema meta")
                .expect("schema meta header must exist");
            assert_eq!(raw_meta.len(), 16);
            assert_eq!(&raw_meta[0..4], b"SLMD");
            assert_eq!(u16::from_le_bytes([raw_meta[4], raw_meta[5]]), 1);
            assert_eq!(raw_meta[6], expected_tag);
        }
    }
}

#[test]
fn upsert_duplicate_validates_existing() {
    let dir = temp_dir("shared-lmdb-upsert-validate");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });

    store
        .upsert_sample("BTCUSDT", 10, payload(1).as_slice(), |_| Ok(()))
        .expect("initial upsert");
    store
        .upsert_sample("BTCUSDT", 10, payload(1).as_slice(), |existing| {
            if decode_u64(existing) == 1 {
                Ok(())
            } else {
                Err(LmdbError::Validation("bad existing".to_string()))
            }
        })
        .expect("same-value upsert");

    let err = store
        .upsert_sample("BTCUSDT", 10, payload(999).as_slice(), |_| {
            Err(LmdbError::Conflict("conflict".to_string()))
        })
        .expect_err("conflicting duplicate should fail");
    assert!(err.to_string().contains("conflict"));
}

#[test]
fn circular_rotation_enforces_rolling_window() {
    let dir = temp_dir("shared-lmdb-trim");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });

    for ts in 0_u64..150 {
        store
            .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
            .expect("upsert");
    }

    let loaded = store.load_from("BTCUSDT", 0).expect("load");
    assert_eq!(loaded.len(), 100);
    assert_eq!(loaded.first().map(|v| v.0), Some(50));
    assert_eq!(loaded.last().map(|v| v.0), Some(149));
}

#[test]
fn max_age_rotation_keeps_recent_time_window() {
    let dir = temp_dir("shared-lmdb-age");
    let store = open_store(dir.path(), RotationPolicy::MaxAgeMs { max_age_ms: 20 });

    for ts in 100_u64..141 {
        store
            .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
            .expect("upsert");
    }

    let loaded = store.load_from("BTCUSDT", 0).expect("load");
    assert_eq!(loaded.first().map(|v| v.0), Some(120));
    assert_eq!(loaded.last().map(|v| v.0), Some(140));
}

#[test]
fn forever_rotation_keeps_all_samples() {
    let dir = temp_dir("shared-lmdb-forever");
    let store = open_store(dir.path(), RotationPolicy::Forever);

    for ts in 0_u64..2_000 {
        store
            .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
            .expect("upsert");
    }
    let loaded = store.load_from("BTCUSDT", 0).expect("load");
    assert_eq!(loaded.len(), 2_000);
}

#[test]
fn load_from_with_limit_paginates_handles_bounds_and_skips_child_series() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-load-limit");
        let store = open_store_with_encoding(dir.path(), RotationPolicy::Forever, encoding);

        let parent_rows = (1_u64..=5)
            .map(|ts| (ts * 10, payload(ts * 10)))
            .collect::<Vec<_>>();
        store
            .upsert_batch("tenant-a", parent_rows.as_slice(), |_, _, _| Ok(()))
            .expect("seed parent");

        let child_key = child_series_key("tenant-a", "device-42", encoding);
        let mid_child_key = child_series_key("tenant-a", "00000000000000000025", encoding);
        store
            .upsert_sample(&child_key, 20, b"child-secret", |_| Ok(()))
            .expect("seed child");
        store
            .upsert_sample(&mid_child_key, 25, b"mid-child-secret", |_| Ok(()))
            .expect("seed mid child");

        assert!(
            store
                .load_from_with_limit("tenant-a", 0, 0)
                .expect("limit 0")
                .is_empty()
        );
        assert!(
            store
                .load_from_with_limit("tenant-a", u64::MAX, 10)
                .expect("start at u64::MAX without row")
                .is_empty()
        );

        let seeked = store
            .load_from_with_limit("tenant-a", 25, 2)
            .expect("seeked page");
        assert_eq!(
            seeked.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
            vec![30, 40]
        );

        // Full cursor pagination across parent rows.
        let mut cursor = 0_u64;
        let mut collected = Vec::new();
        loop {
            let page = store
                .load_from_with_limit("tenant-a", cursor, 2)
                .expect("pagination page");
            if page.is_empty() {
                break;
            }
            let last_ts = page.last().expect("non-empty page").0;
            collected.extend(page.into_iter().map(|(ts, _)| ts));
            if last_ts == u64::MAX {
                break;
            }
            cursor = last_ts + 1;
        }
        assert_eq!(collected, vec![10, 20, 30, 40, 50]);

        store
            .upsert_sample("tenant-a", u64::MAX, payload(u64::MAX).as_slice(), |_| {
                Ok(())
            })
            .expect("insert max ts");
        let max_page = store
            .load_from_with_limit("tenant-a", u64::MAX, 10)
            .expect("start at u64::MAX with row");
        assert_eq!(max_page, vec![(u64::MAX, payload(u64::MAX))]);
    }
}

#[test]
fn walk_from_stops_early_on_break_and_propagates_errors() {
    let dir = temp_dir("shared-lmdb-walk-from");
    let store = open_store(dir.path(), RotationPolicy::Forever);
    let rows = (1_u64..=5).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();
    store
        .upsert_batch("BTCUSDT", rows.as_slice(), |_, _, _| Ok(()))
        .expect("seed");

    let mut seen = Vec::new();
    store
        .walk_from("BTCUSDT", 2, |ts, raw| {
            seen.push((ts, decode_u64(raw)));
            if ts == 3 {
                Ok(ControlFlow::Break(()))
            } else {
                Ok(ControlFlow::Continue(()))
            }
        })
        .expect("walk with early break");
    assert_eq!(seen, vec![(2, 2), (3, 3)]);

    let err = store
        .walk_from("BTCUSDT", 1, |ts, _| {
            if ts == 2 {
                Err(LmdbError::Validation("stop walk".to_string()))
            } else {
                Ok(ControlFlow::Continue(()))
            }
        })
        .expect_err("callback error must propagate");
    assert!(matches!(err, LmdbError::Validation(msg) if msg == "stop walk"));
}

#[test]
fn delete_timestamps_batch_and_max_timestamp_maintain_circular_counts() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-delete-batch-max-ts");
        let store = open_store_with_encoding(
            dir.path(),
            RotationPolicy::Circular { max_count: 5 },
            encoding,
        );

        assert_eq!(store.max_timestamp("BTCUSDT").expect("empty max_ts"), None);
        assert_eq!(
            store
                .delete_timestamps_batch("BTCUSDT", &[])
                .expect("empty delete batch"),
            0
        );

        // Insert out of order to verify max_timestamp seeks the true maximum.
        for ts in [3_u64, 1, 5, 2, 4] {
            store
                .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
                .expect("seed");
        }
        assert_eq!(
            store.max_timestamp("BTCUSDT").expect("populated max_ts"),
            Some(5)
        );

        // Empty slice leaves rows intact.
        assert_eq!(
            store
                .delete_timestamps_batch("BTCUSDT", &[])
                .expect("noop empty delete"),
            0
        );
        assert_eq!(store.load_from("BTCUSDT", 0).expect("load").len(), 5);

        // Mix of present, duplicate, and absent timestamps; deletes exactly 2 (2 and 5).
        let deleted = store
            .delete_timestamps_batch("BTCUSDT", &[2, 2, 5, 99, 5])
            .expect("mixed delete batch");
        assert_eq!(deleted, 2);
        assert_eq!(
            store
                .max_timestamp("BTCUSDT")
                .expect("max_ts after deleting max"),
            Some(4)
        );

        // Remaining count is 3 ([1, 3, 4]). Inserting 2 more must NOT trim any row.
        store
            .upsert_batch("BTCUSDT", &[(6, payload(6)), (7, payload(7))], |_, _, _| {
                Ok(())
            })
            .expect("insert 2 more");
        let after_refill = store
            .load_from("BTCUSDT", 0)
            .expect("load after refill")
            .into_iter()
            .map(|(ts, _)| ts)
            .collect::<Vec<_>>();
        assert_eq!(after_refill, vec![1, 3, 4, 6, 7]);

        // Inserting 1 more brings count to 6 -> trims only ts=1.
        store
            .upsert_sample("BTCUSDT", 8, payload(8).as_slice(), |_| Ok(()))
            .expect("insert overflow");
        let after_trim = store
            .load_from("BTCUSDT", 0)
            .expect("load after trim")
            .into_iter()
            .map(|(ts, _)| ts)
            .collect::<Vec<_>>();
        assert_eq!(after_trim, vec![3, 4, 6, 7, 8]);
        assert_eq!(
            store.max_timestamp("BTCUSDT").expect("final max_ts"),
            Some(8)
        );
    }
}

#[test]
fn rotation_policy_boundaries_and_future_skew_protection() {
    // Circular { max_count: 0 } must be rejected without creating the directory.
    let zero_parent = temp_dir("shared-lmdb-circular-zero");
    let zero_root = zero_parent.path().join("must-not-exist");
    let err = LmdbTimeseriesStore::open(
        &zero_root,
        StoreConfig::new("ts", RotationPolicy::Circular { max_count: 0 }),
        "circular-zero",
    )
    .expect_err("max_count=0 must be rejected");
    assert!(matches!(err, LmdbError::Validation(_)));
    assert!(!zero_root.exists());

    // Circular { max_count: 1 } retains only the newest row.
    let one_dir = temp_dir("shared-lmdb-circular-one");
    let one_store = open_store(one_dir.path(), RotationPolicy::Circular { max_count: 1 });
    for ts in 1_u64..=4 {
        one_store
            .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
            .expect("upsert");
    }
    assert_eq!(
        one_store.load_from("BTCUSDT", 0).expect("load one"),
        vec![(4, payload(4))]
    );

    // replace_history inserting more rows than max_count trims properly.
    let replace_rows = (10_u64..20).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();
    let replace_refs = replace_rows
        .iter()
        .map(|(ts, raw)| (*ts, raw.as_slice()))
        .collect::<Vec<_>>();
    let three_dir = temp_dir("shared-lmdb-replace-trim");
    let three_store = open_store(three_dir.path(), RotationPolicy::Circular { max_count: 3 });
    three_store
        .replace_history("BTCUSDT", replace_refs)
        .expect("replace over max_count");
    let trimmed = three_store
        .load_from("BTCUSDT", 0)
        .expect("load trimmed replace")
        .into_iter()
        .map(|(ts, _)| ts)
        .collect::<Vec<_>>();
    assert_eq!(trimmed, vec![17, 18, 19]);

    // MaxAgeMs { max_age_ms: 0 } keeps only the newest timestamp.
    let age_zero_dir = temp_dir("shared-lmdb-age-zero");
    let age_zero_store = open_store(
        age_zero_dir.path(),
        RotationPolicy::MaxAgeMs { max_age_ms: 0 },
    );
    age_zero_store
        .upsert_batch(
            "BTCUSDT",
            &[(10, payload(10)), (20, payload(20)), (30, payload(30))],
            |_, _, _| Ok(()),
        )
        .expect("seed age zero");
    assert_eq!(
        age_zero_store
            .load_from("BTCUSDT", 0)
            .expect("load age zero"),
        vec![(30, payload(30))]
    );

    // with_max_future_skew_ms rejects corrupt far-future timestamps without wiping history.
    let skew_dir = temp_dir("shared-lmdb-future-skew");
    let skew_store = LmdbTimeseriesStore::open(
        skew_dir.path(),
        StoreConfig::new("ts", RotationPolicy::MaxAgeMs { max_age_ms: 500 })
            .with_max_future_skew_ms(1_000),
        "skew-store",
    )
    .expect("open skew store");
    skew_store
        .upsert_batch(
            "BTCUSDT",
            &[
                (100, payload(100)),
                (200, payload(200)),
                (300, payload(300)),
            ],
            |_, _, _| Ok(()),
        )
        .expect("seed baseline");

    let single_err = skew_store
        .upsert_sample("BTCUSDT", 10_000, payload(10_000).as_slice(), |_| Ok(()))
        .expect_err("far-future single sample must be rejected");
    assert!(matches!(single_err, LmdbError::Validation(_)));

    let batch_err = skew_store
        .upsert_batch(
            "BTCUSDT",
            &[(350, payload(350)), (10_000, payload(10_000))],
            |_, _, _| Ok(()),
        )
        .expect_err("far-future batch sample must be rejected");
    assert!(matches!(batch_err, LmdbError::Validation(_)));

    let intact = skew_store
        .load_from("BTCUSDT", 0)
        .expect("load intact baseline")
        .into_iter()
        .map(|(ts, _)| ts)
        .collect::<Vec<_>>();
    assert_eq!(intact, vec![100, 200, 300]);

    // Timestamp right at the allowed skew boundary succeeds.
    skew_store
        .upsert_sample("BTCUSDT", 1_300, payload(1_300).as_slice(), |_| Ok(()))
        .expect("within-skew timestamp accepted");
    assert_eq!(
        skew_store.max_timestamp("BTCUSDT").expect("skew max_ts"),
        Some(1_300)
    );
}

#[test]
fn sync_durability_force_sync_and_open_validation_failures() {
    let dir = temp_dir("shared-lmdb-sync-durability");
    {
        let cfg =
            StoreConfig::new("ts", RotationPolicy::Forever).with_durability(DurabilityMode::Sync);
        let store = LmdbTimeseriesStore::open(dir.path(), cfg, "sync-store").expect("open sync");
        assert_eq!(store.durability(), DurabilityMode::Sync);
        store
            .upsert_sample("BTCUSDT", 7, payload(77).as_slice(), |_| Ok(()))
            .expect("sync write");
        store.force_sync().expect("force sync");
    }
    let reopened = open_store(dir.path(), RotationPolicy::Forever);
    assert_eq!(
        reopened.load_from("BTCUSDT", 0).expect("load reopened"),
        vec![(7, payload(77))]
    );

    let parent = temp_dir("shared-lmdb-open-validation");
    let invalid_cases = [
        ("empty-name", StoreConfig::new("", RotationPolicy::Forever)),
        (
            "nul-name",
            StoreConfig::new("bad\0name", RotationPolicy::Forever),
        ),
        (
            "reserved-name",
            StoreConfig::new("__shared_lmdb_reserved", RotationPolicy::Forever),
        ),
        ("zero-map-size", {
            let mut cfg = StoreConfig::new("ts", RotationPolicy::Forever);
            cfg.map_size_bytes = 0;
            cfg
        }),
        ("unaligned-map-size", {
            let mut cfg = StoreConfig::new("ts", RotationPolicy::Forever);
            cfg.map_size_bytes = 12_345;
            cfg
        }),
    ];
    for (case, cfg) in invalid_cases {
        let target = parent.path().join(case);
        let err = LmdbTimeseriesStore::open(&target, cfg, case)
            .expect_err("invalid config must return Err");
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "{case}: unexpected error {err}"
        );
        assert!(
            !target.exists(),
            "{case}: invalid open must not create directory"
        );
    }

    // Passing a regular file path instead of a directory must fail cleanly.
    let file_path = parent.path().join("not-a-dir");
    std::fs::write(&file_path, b"file").expect("create regular file");
    let file_err = LmdbTimeseriesStore::open(
        &file_path,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "file-target",
    )
    .expect_err("file path must fail");
    assert!(matches!(file_err, LmdbError::Io { .. }));
}

#[test]
fn concurrent_readers_and_writer_release_without_tls_slots_across_many_threads() {
    let dir = temp_dir("shared-lmdb-concurrent-rw");
    let mut cfg = StoreConfig::new("ts", RotationPolicy::Forever);
    cfg.max_readers = 4;
    let store = Arc::new(
        LmdbTimeseriesStore::open(dir.path(), cfg, "concurrent-rw")
            .expect("open constrained store"),
    );
    store
        .upsert_batch(
            "BTCUSDT",
            &[(1, payload(1)), (2, payload(2)), (3, payload(3))],
            |_, _, _| Ok(()),
        )
        .expect("seed initial rows");

    let reader_count = 16_usize;
    let keep_alive = Arc::new(Barrier::new(reader_count + 1));

    let writer_store = Arc::clone(&store);
    let writer = std::thread::spawn(move || {
        for ts in 4_u64..64 {
            writer_store
                .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
                .expect("concurrent writer upsert");
        }
    });

    // Run readers in waves of at most 4 concurrently active threads while keeping
    // all 16 threads alive until the final barrier. Under TLS reader slots,
    // threads 5..=16 would fail with MDB_READERS_FULL; WithoutTls releases slots
    // immediately when each read transaction drops.
    let mut readers = Vec::with_capacity(reader_count);
    for wave in 0..(reader_count / 4) {
        let wave_done = Arc::new(Barrier::new(5));
        for lane in 0..4 {
            let store = Arc::clone(&store);
            let wave_done = Arc::clone(&wave_done);
            let keep_alive = Arc::clone(&keep_alive);
            readers.push(std::thread::spawn(move || {
                let rows = store.load_from("BTCUSDT", 0).expect("concurrent load_from");
                assert!(rows.len() >= 3, "wave={wave} lane={lane} missing seed rows");
                assert!(rows.windows(2).all(|w| w[0].0 < w[1].0));
                let max_ts = store
                    .max_timestamp("BTCUSDT")
                    .expect("concurrent max_timestamp");
                assert!(max_ts.is_some_and(|ts| ts >= 3));
                let mut walked = 0_usize;
                store
                    .walk_from("BTCUSDT", 1, |_, _| {
                        walked += 1;
                        Ok(ControlFlow::Break(()))
                    })
                    .expect("concurrent walk_from");
                assert_eq!(walked, 1);

                wave_done.wait();
                keep_alive.wait();
            }));
        }
        wave_done.wait();
    }

    writer.join().expect("writer thread");
    assert_eq!(
        store.max_timestamp("BTCUSDT").expect("final max_ts"),
        Some(63)
    );
    keep_alive.wait();
    for reader in readers {
        reader.join().expect("reader thread");
    }
}

#[test]
fn batch_upsert_commits_all_rows() {
    let dir = temp_dir("shared-lmdb-batch");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 20_000 });

    let rows = (0_u64..10_000)
        .map(|ts| (ts, payload(ts)))
        .collect::<Vec<_>>();
    store
        .upsert_batch("BTCUSDT", rows.as_slice(), |_, _, _| Ok(()))
        .expect("batch upsert");

    let loaded = store.load_from("BTCUSDT", 0).expect("load");
    assert_eq!(loaded.len(), 10_000);
    assert_eq!(decode_u64(&loaded[9_999].1), 9_999);
}

#[test]
fn batch_upsert_refs_commits_all_rows() {
    let dir = temp_dir("shared-lmdb-batch-refs");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 20_000 });

    let owned = (0_u64..10_000)
        .map(|ts| (ts, payload(ts)))
        .collect::<Vec<_>>();
    let refs = owned
        .iter()
        .map(|(ts, raw)| (*ts, raw.as_slice()))
        .collect::<Vec<_>>();
    store
        .upsert_batch_refs("BTCUSDT", refs.as_slice(), |_, _, _| Ok(()))
        .expect("batch upsert refs");

    let loaded = store.load_from("BTCUSDT", 0).expect("load");
    assert_eq!(loaded.len(), 10_000);
    assert_eq!(decode_u64(&loaded[9_999].1), 9_999);
}

#[test]
fn batch_upsert_validates_conflicts() {
    let dir = temp_dir("shared-lmdb-batch-conflict");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });

    store
        .upsert_sample("BTCUSDT", 5, payload(5).as_slice(), |_| Ok(()))
        .expect("seed");
    let rows = vec![(5_u64, payload(999))];

    let err = store
        .upsert_batch("BTCUSDT", rows.as_slice(), |ts, existing, incoming| {
            if decode_u64(existing) != decode_u64(incoming) {
                return Err(LmdbError::Conflict(format!("conflict at {ts}")));
            }
            Ok(())
        })
        .expect_err("batch conflict expected");
    assert!(err.to_string().contains("conflict at 5"));
}

#[test]
fn delete_range_removes_only_matching_rows_for_series() {
    let dir = temp_dir("shared-lmdb-delete-range");
    let store = open_store(dir.path(), RotationPolicy::Forever);

    let btc = (0_u64..10).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();
    let eth = (0_u64..10)
        .map(|ts| (ts, payload(ts + 100)))
        .collect::<Vec<_>>();
    store
        .upsert_batch("BTCUSDT", btc.as_slice(), |_, _, _| Ok(()))
        .expect("btc batch");
    store
        .upsert_batch("ETHUSDT", eth.as_slice(), |_, _, _| Ok(()))
        .expect("eth batch");

    store
        .delete_range("BTCUSDT", 3_u64..=6)
        .expect("delete btc range");

    let btc_loaded = store.load_from("BTCUSDT", 0).expect("load btc");
    let eth_loaded = store.load_from("ETHUSDT", 0).expect("load eth");

    assert_eq!(
        btc_loaded.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
        vec![0, 1, 2, 7, 8, 9]
    );
    assert_eq!(eth_loaded.len(), 10);
}

#[test]
fn delete_range_supports_open_ended_bounds() {
    let dir = temp_dir("shared-lmdb-delete-open-ended");
    let store = open_store(dir.path(), RotationPolicy::Forever);

    let rows = (0_u64..6).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();
    store
        .upsert_batch("BTCUSDT", rows.as_slice(), |_, _, _| Ok(()))
        .expect("batch");

    store.delete_range("BTCUSDT", 4_u64..).expect("delete tail");
    store
        .delete_range("BTCUSDT", ..=1_u64)
        .expect("delete head");

    let loaded = store.load_from("BTCUSDT", 0).expect("load");
    assert_eq!(
        loaded.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
        vec![2, 3]
    );
}

#[test]
fn persistence_survives_reopen() {
    let dir = temp_dir("shared-lmdb-reopen");
    {
        let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });
        store
            .upsert_sample("BTCUSDT", 1, payload(7).as_slice(), |_| Ok(()))
            .expect("upsert");
    }

    {
        let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 100 });
        let loaded = store.load_from("BTCUSDT", 0).expect("load");
        assert_eq!(loaded.len(), 1);
        assert_eq!(decode_u64(&loaded[0].1), 7);
    }
}

#[test]
fn keyspace_isolation_under_heavy_multi_symbol_batch() {
    let dir = temp_dir("shared-lmdb-multi");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 10_000 });

    let btc = (0_u64..5_000)
        .map(|ts| (ts, payload(ts)))
        .collect::<Vec<_>>();
    let eth = (0_u64..5_000)
        .map(|ts| (ts, payload(ts + 100_000)))
        .collect::<Vec<_>>();

    store
        .upsert_batch("BTCUSDT", btc.as_slice(), |_, _, _| Ok(()))
        .expect("btc batch");
    store
        .upsert_batch("ETHUSDT", eth.as_slice(), |_, _, _| Ok(()))
        .expect("eth batch");

    let btc_loaded = store.load_from("BTCUSDT", 0).expect("load btc");
    let eth_loaded = store.load_from("ETHUSDT", 0).expect("load eth");
    assert_eq!(btc_loaded.len(), 5_000);
    assert_eq!(eth_loaded.len(), 5_000);
    assert_eq!(decode_u64(&btc_loaded[4_999].1), 4_999);
    assert_eq!(decode_u64(&eth_loaded[4_999].1), 104_999);
}

#[test]
fn perf_smoke_batch_vs_single_upsert() {
    let dir = temp_dir("shared-lmdb-perf");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 2_010 });

    let n = 2_000_u64;
    let rows = (0_u64..n).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();

    for (ts, raw) in &rows {
        store
            .upsert_sample("BTCUSDT", *ts, raw.as_slice(), |_| Ok(()))
            .expect("single upsert");
    }
    let single_rows = store.load_from("BTCUSDT", 0).expect("load single rows");
    assert_eq!(single_rows.len(), 2_000);

    store
        .replace_history("BTCUSDT", std::iter::empty::<(u64, &[u8])>())
        .expect("clear symbol");
    assert!(
        store
            .load_from("BTCUSDT", 0)
            .expect("load cleared")
            .is_empty()
    );

    store
        .upsert_batch("BTCUSDT", rows.as_slice(), |_, _, _| Ok(()))
        .expect("batch upsert");
    let batch_rows = store.load_from("BTCUSDT", 0).expect("load batch rows");

    assert_eq!(batch_rows.len(), single_rows.len());
    assert_eq!(batch_rows, single_rows);
}

#[test]
fn resolve_data_dir_uses_env_override_when_set() {
    let dir = temp_dir("shared-lmdb-env");
    let override_dir = dir.path().join("override");
    std::fs::create_dir_all(&override_dir).expect("create override");
    let key = "RUST_BOT_TEST_SHARED_LMDB_DIR";
    let _guard = EnvVarGuard::set(key, override_dir.as_os_str());
    let resolved = resolve_data_dir(dir.path(), key);
    assert_eq!(resolved, override_dir);
}

#[test]
fn resolve_data_dir_falls_back_to_default_root() {
    let dir = temp_dir("shared-lmdb-env-default");
    let key = "RUST_BOT_TEST_SHARED_LMDB_DIR_DEFAULT";
    let _guard = EnvVarGuard::remove(key);
    let resolved = resolve_data_dir(dir.path(), key);
    assert_eq!(resolved, dir.path());
}

#[test]
fn binary_keys_symbol_prefix_isolation_under_shared_env() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-prefix-isolation");
        let store = open_store_with_encoding(
            dir.path(),
            RotationPolicy::Circular { max_count: 100 },
            encoding,
        );

        let btc_rows = (0_u64..25)
            .map(|ts| (ts, payload(1_000 + ts)))
            .collect::<Vec<_>>();
        let eth_rows = (0_u64..25)
            .map(|ts| (ts, payload(2_000 + ts)))
            .collect::<Vec<_>>();

        store
            .upsert_batch("BTCUSDT", btc_rows.as_slice(), |_, _, _| Ok(()))
            .expect("btc upsert");
        store
            .upsert_batch("ETHUSDT", eth_rows.as_slice(), |_, _, _| Ok(()))
            .expect("eth upsert");

        let btc = store.load_from("BTCUSDT", 0).expect("load btc");
        let eth = store.load_from("ETHUSDT", 0).expect("load eth");
        assert_eq!(btc.len(), 25, "encoding={encoding:?}");
        assert_eq!(eth.len(), 25, "encoding={encoding:?}");
        assert_eq!(decode_u64(&btc[0].1), 1_000);
        assert_eq!(decode_u64(&eth[0].1), 2_000);
    }
}

#[test]
fn boundary_timestamps_round_trip_for_all_key_encodings() {
    for encoding in ALL_ENCODINGS {
        let dir = temp_dir("shared-lmdb-boundary-ts");
        let store = open_store_with_encoding(
            dir.path(),
            RotationPolicy::Circular { max_count: 10 },
            encoding,
        );

        let rows = vec![(0_u64, payload(7)), (u64::MAX, payload(9))];
        store
            .upsert_batch("BTCUSDT", rows.as_slice(), |_, _, _| Ok(()))
            .expect("upsert boundary rows");

        let loaded = store.load_from("BTCUSDT", 0).expect("load");
        assert_eq!(loaded.len(), 2, "encoding={encoding:?}");
        assert_eq!(loaded[0].0, 0);
        assert_eq!(loaded[1].0, u64::MAX);
        assert_eq!(decode_u64(&loaded[0].1), 7);
        assert_eq!(decode_u64(&loaded[1].1), 9);
        assert_eq!(
            store.max_timestamp("BTCUSDT").expect("max_ts at u64::MAX"),
            Some(u64::MAX)
        );
    }
}
