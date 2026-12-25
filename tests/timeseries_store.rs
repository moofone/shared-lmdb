use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::ops::{Bound, ControlFlow};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex, MutexGuard};

use proptest::prelude::*;
use shared_lmdb::{
    DurabilityMode, LmdbError, LmdbTimeseriesStore, MAX_SERIES_KEY_BYTES,
    MAX_TIMESERIES_DB_NAME_BYTES, META_DB_NAME, RotationPolicy, StoreConfig, heed,
    resolve_data_dir,
};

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

fn payload(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn decode_u64(raw: &[u8]) -> u64 {
    let mut b = [0_u8; 8];
    b.copy_from_slice(raw);
    u64::from_le_bytes(b)
}

fn make_tagged_payload(series_tag: u64, ts: u64) -> Vec<u8> {
    let mut out = [0_u8; 24];
    out[0..8].copy_from_slice(&series_tag.to_le_bytes());
    out[8..16].copy_from_slice(&ts.to_le_bytes());
    let checksum = blake3::hash(&out[0..16]);
    out[16..24].copy_from_slice(&checksum.as_bytes()[0..8]);
    out.to_vec()
}

fn verify_tagged_payload(expected_series_tag: u64, expected_ts: u64, raw: &[u8]) {
    assert_eq!(raw.len(), 24, "unexpected payload length");
    let tag = u64::from_le_bytes(raw[0..8].try_into().unwrap());
    let ts = u64::from_le_bytes(raw[8..16].try_into().unwrap());
    let checksum = blake3::hash(&raw[0..16]);
    assert_eq!(tag, expected_series_tag, "cross-series payload leak");
    assert_eq!(ts, expected_ts, "payload timestamp mismatch");
    assert_eq!(&raw[16..24], &checksum.as_bytes()[0..8], "corrupt payload");
}

fn host_page_size() -> usize {
    #[cfg(unix)]
    {
        // SAFETY: `sysconf(_SC_PAGESIZE)` has no preconditions.
        let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if raw > 0
            && let Ok(size) = usize::try_from(raw)
            && size.is_power_of_two()
        {
            return size;
        }
    }
    4096
}

fn encode_sm2_v2(db_id: u32, schema_epoch: u32, min_reader_epoch: u32) -> [u8; 20] {
    let mut raw = [0_u8; 20];
    raw[0..4].copy_from_slice(b"SLMD");
    raw[4..6].copy_from_slice(&2_u16.to_le_bytes());
    raw[6..8].copy_from_slice(&[0, 0]);
    raw[8..12].copy_from_slice(&db_id.to_le_bytes());
    raw[12..16].copy_from_slice(&schema_epoch.to_le_bytes());
    raw[16..20].copy_from_slice(&min_reader_epoch.to_le_bytes());
    raw
}

fn encode_s2i_key(db_id: u32, series_key: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + series_key.len());
    key.extend_from_slice(b"s2i:");
    key.extend_from_slice(&db_id.to_be_bytes());
    key.extend_from_slice(series_key.as_bytes());
    key
}

fn encode_ni2_key(db_id: u32) -> [u8; 8] {
    let mut key = [0_u8; 8];
    key[0..4].copy_from_slice(b"ni2:");
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key
}

fn encode_sc3_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..4].copy_from_slice(b"sc3:");
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key[8..16].copy_from_slice(&series_id.to_be_bytes());
    key
}

fn open_raw_ro(root: &Path) -> heed::Env {
    // SAFETY: callers drop any existing store handle for `root` first.
    unsafe {
        let mut opts = heed::EnvOpenOptions::new();
        opts.max_dbs(8).flags(heed::EnvFlags::READ_ONLY);
        opts.open(root)
    }
    .expect("open raw read-only env")
}

fn open_raw_rw(root: &Path) -> heed::Env {
    // SAFETY: callers own `root` and dropped any prior handle.
    unsafe {
        let mut opts = heed::EnvOpenOptions::new();
        opts.max_dbs(8);
        opts.open(root)
    }
    .expect("open raw read-write env")
}

fn count_sc3_on_disk(root: &Path) -> usize {
    let env = open_raw_ro(root);
    let rtxn = env.read_txn().expect("rtxn");
    let Some(meta_db) = env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .expect("open meta")
    else {
        return 0;
    };
    meta_db
        .iter(&rtxn)
        .expect("iter meta")
        .filter(|r| r.as_ref().unwrap().0.starts_with(b"sc3:"))
        .count()
}

fn count_sc3_in_env(env: &heed::Env<heed::WithoutTls>, db_id: u32) -> usize {
    let rtxn = env.read_txn().expect("rtxn");
    let Some(meta_db) = env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .expect("open meta")
    else {
        return 0;
    };
    let mut prefix = [0_u8; 8];
    prefix[0..4].copy_from_slice(b"sc3:");
    prefix[4..8].copy_from_slice(&db_id.to_be_bytes());
    meta_db
        .range(&rtxn, &(Bound::Included(&prefix[..]), Bound::Unbounded))
        .expect("range sc3")
        .take_while(|r| r.as_ref().unwrap().0.starts_with(&prefix))
        .count()
}

fn read_db_id(env: &heed::Env<heed::WithoutTls>, db_name: &str) -> u32 {
    let rtxn = env.read_txn().expect("rtxn");
    let meta_db = env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .expect("open meta")
        .expect("meta exists");
    let key = format!("sm2:{db_name}");
    let raw = meta_db
        .get(&rtxn, key.as_bytes())
        .expect("get sm2")
        .expect("sm2 exists");
    assert_eq!(raw.len(), 20);
    assert_eq!(&raw[0..4], b"SLMD");
    assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), 2);
    assert_eq!(&raw[6..8], &[0, 0]);
    u32::from_le_bytes(raw[8..12].try_into().unwrap())
}

fn assert_meta_dictionary_bijective(
    env: &heed::Env<heed::WithoutTls>,
    db_id: u32,
) -> (BTreeMap<String, u64>, BTreeMap<u64, String>) {
    let rtxn = env.read_txn().expect("rtxn");
    let meta_db = env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .expect("open meta")
        .expect("meta exists");

    let mut s2i_prefix = [0_u8; 8];
    s2i_prefix[0..4].copy_from_slice(b"s2i:");
    s2i_prefix[4..8].copy_from_slice(&db_id.to_be_bytes());
    let mut s2i = BTreeMap::new();
    for row in meta_db
        .range(&rtxn, &(Bound::Included(&s2i_prefix[..]), Bound::Unbounded))
        .expect("range s2i")
    {
        let (k, v) = row.expect("s2i row");
        if !k.starts_with(&s2i_prefix) {
            break;
        }
        let s = std::str::from_utf8(&k[8..]).expect("utf8 s2i key");
        assert_eq!(v.len(), 8);
        let id = u64::from_be_bytes(v.try_into().unwrap());
        assert!(id >= 1);
        assert!(s2i.insert(s.to_string(), id).is_none(), "duplicate s2i key");
    }

    let mut i2s_prefix = [0_u8; 8];
    i2s_prefix[0..4].copy_from_slice(b"i2s:");
    i2s_prefix[4..8].copy_from_slice(&db_id.to_be_bytes());
    let mut i2s = BTreeMap::new();
    for row in meta_db
        .range(&rtxn, &(Bound::Included(&i2s_prefix[..]), Bound::Unbounded))
        .expect("range i2s")
    {
        let (k, v) = row.expect("i2s row");
        if !k.starts_with(&i2s_prefix) {
            break;
        }
        assert_eq!(k.len(), 16);
        let id = u64::from_be_bytes(k[8..16].try_into().unwrap());
        assert!(id >= 1);
        let s = std::str::from_utf8(v).expect("utf8 i2s value");
        assert!(i2s.insert(id, s.to_string()).is_none(), "duplicate i2s id");
    }

    assert_eq!(s2i.len(), i2s.len(), "s2i/i2s length mismatch");
    let next_id_raw = meta_db.get(&rtxn, &encode_ni2_key(db_id)).expect("get ni2");
    let next_id = next_id_raw.map(|b| {
        assert_eq!(b.len(), 8);
        u64::from_le_bytes(b.try_into().unwrap())
    });
    for (s, &id) in &s2i {
        assert_eq!(i2s.get(&id).map(String::as_str), Some(s.as_str()));
        if let Some(n) = next_id {
            assert!(id < n, "series_id {id} >= ni2 {n}");
        }
    }
    (s2i, i2s)
}

static ENV_MUTEX: Mutex<()> = Mutex::new(());

struct EnvVarGuard {
    key: &'static str,
    previous: Option<OsString>,
    _lock: MutexGuard<'static, ()>,
}

impl EnvVarGuard {
    fn set(key: &'static str, value: &std::ffi::OsStr) -> Self {
        let lock = ENV_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os(key);
        // SAFETY: `ENV_MUTEX` serializes all env mutations in this test binary.
        unsafe { std::env::set_var(key, value) };
        Self {
            key,
            previous,
            _lock: lock,
        }
    }

    fn remove(key: &'static str) -> Self {
        let lock = ENV_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        let previous = std::env::var_os(key);
        // SAFETY: `ENV_MUTEX` serializes all env mutations in this test binary.
        unsafe { std::env::remove_var(key) };
        Self {
            key,
            previous,
            _lock: lock,
        }
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        // SAFETY: paired restoration held under `ENV_MUTEX`.
        unsafe {
            match &self.previous {
                Some(prev) => std::env::set_var(self.key, prev),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

// ============================================================================
// Core Behavior & Regression Tests
// ============================================================================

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
fn hierarchical_and_adversarial_series_keys_are_completely_isolated() {
    let dir = temp_dir("shared-lmdb-adv-series-isolation");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 2 });

    let keys = [
        "a",
        "a\x01",
        "a\x7f",
        "a:",
        "a|",
        "a/",
        "a\n",
        "a:00000000000000000000",
        "a:device-42",
        "a|device-42",
        "tenant-a:emoji-🚀:🔥",
        "tenant-a:emoji-🚀:💧",
    ];
    for (idx, k) in keys.iter().enumerate() {
        let tag = (idx + 1) as u64;
        store
            .upsert_batch(
                k,
                &[
                    (1, make_tagged_payload(tag, 1)),
                    (2, make_tagged_payload(tag, 2)),
                    (3, make_tagged_payload(tag, 3)),
                ],
                |_, _, _| Ok(()),
            )
            .expect("upsert series");
    }

    // Every series kept only ts=2,3 with zero leakage and exact payloads.
    for (idx, k) in keys.iter().enumerate() {
        let tag = (idx + 1) as u64;
        let rows = store.load_from(k, 0).expect("load series");
        assert_eq!(rows.len(), 2, "key={k:?}");
        assert_eq!(rows[0].0, 2);
        assert_eq!(rows[1].0, 3);
        verify_tagged_payload(tag, 2, &rows[0].1);
        verify_tagged_payload(tag, 3, &rows[1].1);
        assert_eq!(store.max_timestamp(k).expect("max_ts"), Some(3));
    }

    // Deleting parent "a" must not affect any child/sibling key.
    store.delete_range("a", ..).expect("delete parent");
    assert!(store.load_from("a", 0).unwrap().is_empty());
    assert_eq!(store.max_timestamp("a").unwrap(), None);
    for (idx, k) in keys.iter().enumerate().skip(1) {
        let tag = (idx + 1) as u64;
        let rows = store.load_from(k, 0).unwrap();
        assert_eq!(rows.len(), 2, "sibling {k:?} affected by deleting 'a'");
        verify_tagged_payload(tag, 2, &rows[0].1);
    }

    let db_id = read_db_id(store.env(), "ts");
    let (s2i, i2s) = assert_meta_dictionary_bijective(store.env(), db_id);
    assert_eq!(s2i.len(), keys.len());
    assert_eq!(i2s.len(), keys.len());
}

#[test]
fn non_empty_db_without_per_db_schema_meta_fails_closed() {
    let cases: [&[&[u8]]; 4] = [
        &[b"BTCUSDT:00000000000000000042"],
        &[b"BTCUSDT|\0\0\0\0\0\0\0*"],
        &[b"\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\x2a"],
        &[b"foreign_unrecognized_key"],
    ];

    for raw_keys in cases {
        let dir = temp_dir("shared-lmdb-headerless-fail-closed");
        {
            let env = open_raw_rw(dir.path());
            let mut wtxn = env.write_txn().expect("raw write txn");
            let db = env
                .create_database::<heed::types::Bytes, heed::types::Bytes>(&mut wtxn, Some("ts"))
                .expect("create payload db");
            for (i, raw_key) in raw_keys.iter().enumerate() {
                db.put(&mut wtxn, raw_key, payload(i as u64).as_slice())
                    .expect("write raw row");
            }
            wtxn.commit().expect("commit raw rows");
        }

        let err = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Forever),
            "headerless-check",
        )
        .expect_err("non-empty DB without sm2: header must fail closed");
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "expected Validation error, got {err}"
        );

        // Confirm metadata DB was not created and raw data remains intact.
        {
            let env = open_raw_ro(dir.path());
            let rtxn = env.read_txn().expect("inspect read txn");
            assert!(
                env.open_database::<heed::types::Bytes, heed::types::Bytes>(
                    &rtxn,
                    Some(META_DB_NAME)
                )
                .expect("probe meta db")
                .is_none(),
                "rejected open must not create {META_DB_NAME}"
            );
            let db = env
                .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some("ts"))
                .expect("open payload db")
                .expect("payload db must remain");
            assert_eq!(db.len(&rtxn).expect("count"), raw_keys.len() as u64);
        }
    }
}

#[test]
fn multi_db_isolation_assigns_distinct_db_ids_and_independent_dictionaries() {
    let dir = temp_dir("shared-lmdb-multi-ts-isolation");
    let specs = [
        ("db_a", RotationPolicy::Circular { max_count: 2 }, 1_u32),
        ("db_b", RotationPolicy::Circular { max_count: 3 }, 2_u32),
        ("db_c", RotationPolicy::Forever, 3_u32),
    ];

    for (db_name, policy, expected_db_id) in specs {
        let store = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new(db_name, policy),
            format!("store-{db_name}"),
        )
        .expect("open db");
        assert_eq!(read_db_id(store.env(), db_name), expected_db_id);

        for ts in 1_u64..=5 {
            store
                .upsert_sample(
                    "BTCUSDT",
                    ts,
                    make_tagged_payload(u64::from(expected_db_id), ts).as_slice(),
                    |_| Ok(()),
                )
                .expect("upsert");
        }
        let (s2i, i2s) = assert_meta_dictionary_bijective(store.env(), expected_db_id);
        // Every DB independently assigns series_id = 1 to "BTCUSDT".
        assert_eq!(s2i.get("BTCUSDT"), Some(&1));
        assert_eq!(i2s.get(&1).map(String::as_str), Some("BTCUSDT"));
    }

    // Reopen each DB and verify independent data, retention, and sc3 counters.
    {
        let a = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("db_a", RotationPolicy::Circular { max_count: 2 }),
            "reopen-a",
        )
        .unwrap();
        let rows = a.load_from("BTCUSDT", 0).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows.iter().map(|(t, _)| *t).collect::<Vec<_>>(), vec![4, 5]);
        verify_tagged_payload(1, 4, &rows[0].1);
        a.upsert_sample("BTCUSDT", 6, make_tagged_payload(1, 6).as_slice(), |_| {
            Ok(())
        })
        .unwrap();
        assert_eq!(
            a.load_from("BTCUSDT", 0)
                .unwrap()
                .iter()
                .map(|(t, _)| *t)
                .collect::<Vec<_>>(),
            vec![5, 6]
        );
    }
    {
        let b = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("db_b", RotationPolicy::Circular { max_count: 3 }),
            "reopen-b",
        )
        .unwrap();
        let rows = b.load_from("BTCUSDT", 0).unwrap();
        assert_eq!(
            rows.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
            vec![3, 4, 5]
        );
        verify_tagged_payload(2, 3, &rows[0].1);
    }
    {
        let c = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("db_c", RotationPolicy::Forever),
            "reopen-c",
        )
        .unwrap();
        let rows = c.load_from("BTCUSDT", 0).unwrap();
        assert_eq!(rows.len(), 5);
        verify_tagged_payload(3, 1, &rows[0].1);
        verify_tagged_payload(3, 5, &rows[4].1);

        // Verify next_db_id == 4 and no legacy sc1:/sc2:/schema_meta_v1 keys exist.
        let rtxn = c.env().read_txn().unwrap();
        let meta_db = c
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        let next_db_id = meta_db.get(&rtxn, b"next_db_id").unwrap().unwrap();
        assert_eq!(u32::from_le_bytes(next_db_id.try_into().unwrap()), 4);
        assert!(meta_db.get(&rtxn, b"schema_meta_v1").unwrap().is_none());
        let mut sc3_count = 0usize;
        for row in meta_db.iter(&rtxn).unwrap() {
            let (k, _) = row.unwrap();
            assert!(!k.starts_with(b"sc1:") && !k.starts_with(b"sc2:"));
            if k.starts_with(b"sc3:") {
                assert_eq!(k.len(), 16);
                sc3_count += 1;
            }
        }
        // Only db_a and db_b have sc3 counters; db_c (Forever) has none.
        assert_eq!(sc3_count, 2);
    }
}

#[test]
fn forever_skips_sc3_and_zero_count_deletes_sc3_entries() {
    let forever_dir = temp_dir("shared-lmdb-forever-no-sc3");
    {
        let store = open_store(forever_dir.path(), RotationPolicy::Forever);
        store
            .upsert_sample("S1", 1, b"a", |_| Ok(()))
            .expect("upsert");
        store
            .upsert_batch(
                "S1",
                &[(2, b"b".to_vec()), (3, b"c".to_vec())],
                |_, _, _| Ok(()),
            )
            .expect("batch");
        store.delete_range("S1", 2..=2).expect("delete range");
        assert_eq!(store.delete_timestamps_batch("S1", &[3]).unwrap(), 1);
        store
            .replace_history("S1", vec![(10_u64, b"x".as_slice())])
            .expect("replace");
    }
    assert_eq!(count_sc3_on_disk(forever_dir.path()), 0);

    let bounded_dir = temp_dir("shared-lmdb-zero-count-cleanup");
    {
        let store = open_store(
            bounded_dir.path(),
            RotationPolicy::Circular { max_count: 5 },
        );
        store.upsert_sample("S_RANGE", 1, b"a", |_| Ok(())).unwrap();
        store.upsert_sample("S_BATCH", 1, b"a", |_| Ok(())).unwrap();
        store.upsert_sample("S_REPL", 1, b"a", |_| Ok(())).unwrap();
    }
    assert_eq!(count_sc3_on_disk(bounded_dir.path()), 3);

    {
        let store = open_store(
            bounded_dir.path(),
            RotationPolicy::Circular { max_count: 5 },
        );
        store.delete_range("S_RANGE", ..).unwrap();
        assert_eq!(store.delete_timestamps_batch("S_BATCH", &[1]).unwrap(), 1);
        store
            .replace_history("S_REPL", std::iter::empty::<(u64, &[u8])>())
            .unwrap();
    }
    assert_eq!(count_sc3_on_disk(bounded_dir.path()), 0);

    // Reopening under Forever clears any stale sc3: immediately on open.
    {
        let store = open_store(
            bounded_dir.path(),
            RotationPolicy::Circular { max_count: 5 },
        );
        store.upsert_sample("S_STALE", 1, b"a", |_| Ok(())).unwrap();
    }
    assert_eq!(count_sc3_on_disk(bounded_dir.path()), 1);
    {
        let _store = open_store(bounded_dir.path(), RotationPolicy::Forever);
    }
    assert_eq!(count_sc3_on_disk(bounded_dir.path()), 0);
}

// ============================================================================
// Adversarial Suite 1: Rollback Cache-Poisoning Attacks & Zero-Alloc Reads
// ============================================================================

#[test]
fn rollback_from_conflict_never_poisons_series_cache() {
    let dir = temp_dir("shared-lmdb-rollback-conflict");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 10 });

    // Row 1 allocates series_id = 1 and inserts ts=10; Row 2 collides on ts=10
    // and triggers Conflict rollback of the entire wtxn (including ni2/s2i/i2s).
    let err = store
        .upsert_batch_refs(
            "poison_a",
            &[(10, b"first"), (10, b"conflict")],
            |ts, existing, incoming| {
                assert_eq!(ts, 10);
                assert_eq!(existing, b"first");
                assert_eq!(incoming, b"conflict");
                Err(LmdbError::Conflict("forced rollback".to_string()))
            },
        )
        .expect_err("batch must fail and roll back");
    assert!(matches!(err, LmdbError::Conflict(_)));

    // "poison_b" MUST receive recycled series_id = 1 on disk.
    store
        .upsert_sample("poison_b", 99, b"legit-b", |_| Ok(()))
        .expect("insert poison_b");

    let db_id = read_db_id(store.env(), "ts");
    let (s2i, i2s) = assert_meta_dictionary_bijective(store.env(), db_id);
    assert_eq!(s2i.len(), 1);
    assert_eq!(s2i.get("poison_b"), Some(&1));
    assert_eq!(i2s.get(&1).map(String::as_str), Some("poison_b"));
    assert!(!s2i.contains_key("poison_a"));

    // If poison_a had been poisoned into series_cache as id=1, these would return poison_b's data!
    assert_eq!(store.load_from("poison_a", 0).unwrap(), vec![]);
    assert_eq!(store.max_timestamp("poison_a").unwrap(), None);
    assert_eq!(
        store.load_from("poison_b", 0).unwrap(),
        vec![(99, b"legit-b".to_vec())]
    );
}

#[test]
fn rollback_from_map_full_never_poisons_series_cache() {
    let dir = temp_dir("shared-lmdb-rollback-map-full");
    let page_size = host_page_size();
    let mut cfg = StoreConfig::new("ts", RotationPolicy::Forever);
    cfg.map_size_bytes = page_size * 16;
    let store = LmdbTimeseriesStore::open(dir.path(), cfg, "tiny-map").expect("open tiny store");

    let huge = vec![0xab_u8; page_size * 24];
    let err = store
        .upsert_sample("map_full_a", 1, &huge, |_| Ok(()))
        .expect_err("huge write must fail with MapFull");
    assert!(err.is_map_full(), "expected MDB_MAP_FULL, got {err}");

    store
        .upsert_sample("map_full_b", 42, b"small-ok", |_| Ok(()))
        .expect("small write after MapFull rollback must succeed");

    let db_id = read_db_id(store.env(), "ts");
    let (s2i, _) = assert_meta_dictionary_bijective(store.env(), db_id);
    assert!(!s2i.contains_key("map_full_a"));
    assert_eq!(s2i.get("map_full_b"), Some(&1));

    assert!(store.load_from("map_full_a", 0).unwrap().is_empty());
    assert_eq!(store.max_timestamp("map_full_a").unwrap(), None);
    assert_eq!(
        store.load_from("map_full_b", 0).unwrap(),
        vec![(42, b"small-ok".to_vec())]
    );
}

#[test]
fn rollback_from_callback_panic_does_not_poison_rwlock_or_cache() {
    let dir = temp_dir("shared-lmdb-rollback-panic");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 10 });

    let panic_res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = store.upsert_batch_refs(
            "panic_a",
            &[(5, b"v1"), (5, b"v2")],
            |_ts, _existing, _incoming| -> Result<(), LmdbError> {
                panic!("boom inside validate_existing");
            },
        );
    }));
    assert!(panic_res.is_err(), "expected panic to unwind");

    // Store lock and cache must remain completely healthy and unpoisoned.
    store
        .upsert_sample("panic_b", 7, b"after-panic", |_| Ok(()))
        .expect("write after panic must succeed");

    assert!(store.load_from("panic_a", 0).unwrap().is_empty());
    assert_eq!(store.max_timestamp("panic_a").unwrap(), None);
    assert_eq!(
        store.load_from("panic_b", 0).unwrap(),
        vec![(7, b"after-panic".to_vec())]
    );

    let db_id = read_db_id(store.env(), "ts");
    let (s2i, _) = assert_meta_dictionary_bijective(store.env(), db_id);
    assert!(!s2i.contains_key("panic_a"));
    assert_eq!(s2i.get("panic_b"), Some(&1));
}

#[test]
fn reads_and_empty_deletes_on_nonexistent_series_allocate_zero_dictionary_entries() {
    let dir = temp_dir("shared-lmdb-zero-alloc-reads");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 10 });

    for i in 0..100 {
        let key = format!("ghost:{i}");
        assert!(store.load_from(&key, 0).unwrap().is_empty());
        assert!(store.load_from_with_limit(&key, 0, 5).unwrap().is_empty());
        assert_eq!(store.max_timestamp(&key).unwrap(), None);
        let mut walked = false;
        store
            .walk_from(&key, 0, |_, _| {
                walked = true;
                Ok(ControlFlow::Continue(()))
            })
            .unwrap();
        assert!(!walked);
        store.delete_range(&key, ..).unwrap();
        assert_eq!(store.delete_timestamps_batch(&key, &[1, 2, 3]).unwrap(), 0);
        store
            .replace_history(&key, std::iter::empty::<(u64, &[u8])>())
            .unwrap();
    }

    let db_id = read_db_id(store.env(), "ts");
    let rtxn = store.env().read_txn().unwrap();
    let meta_db = store
        .env()
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .unwrap()
        .unwrap();
    assert!(
        meta_db
            .get(&rtxn, &encode_ni2_key(db_id))
            .unwrap()
            .is_none()
    );
    for row in meta_db.iter(&rtxn).unwrap() {
        let (k, _) = row.unwrap();
        assert!(
            !k.starts_with(b"s2i:") && !k.starts_with(b"i2s:") && !k.starts_with(b"ni2:"),
            "unexpected dictionary key allocated: {k:?}"
        );
    }
}

// ============================================================================
// Adversarial Suite 2: Real Multi-Process OS Contention Test
// ============================================================================

const MP_CHILD_ENV: &str = "SHARED_LMDB_MP_CHILD";
const MP_DIR_ENV: &str = "SHARED_LMDB_MP_DIR";
const MP_ID_ENV: &str = "SHARED_LMDB_MP_ID";
const MP_SHARED_SERIES: u64 = 10;
const MP_PRIVATE_SERIES: u64 = 15;
const MP_SAMPLES_PER_SERIES: u64 = 20;

#[test]
fn multiprocess_child_worker() {
    if std::env::var(MP_CHILD_ENV).as_deref() != Ok("1") {
        return;
    }
    let root = std::env::var_os(MP_DIR_ENV).expect("MP_DIR_ENV");
    let child_id: u64 = std::env::var(MP_ID_ENV)
        .expect("MP_ID_ENV")
        .parse()
        .expect("child_id parse");
    let store = LmdbTimeseriesStore::open(
        Path::new(&root),
        StoreConfig::new("mp_ts", RotationPolicy::Forever),
        format!("mp-child-{child_id}"),
    )
    .expect("child open store");

    // Write shared series (distinct timestamp slice per child) and private series.
    for s in 0..MP_SHARED_SERIES {
        let key = format!("shared:{s}");
        let ts_base = child_id * 1_000;
        let batch: Vec<(u64, Vec<u8>)> = (0..MP_SAMPLES_PER_SERIES)
            .map(|j| {
                let ts = ts_base + j;
                (ts, make_tagged_payload(100 + s, ts))
            })
            .collect();
        store
            .upsert_batch(&key, &batch, |_, _, _| Ok(()))
            .expect("child shared upsert");
        // Interleave reads.
        let max_ts = store.max_timestamp(&key).expect("child max_ts");
        assert!(max_ts.is_some());
    }
    for s in 0..MP_PRIVATE_SERIES {
        let key = format!("child-{child_id}:{s}");
        let tag = 10_000 + child_id * 100 + s;
        for j in 0..MP_SAMPLES_PER_SERIES {
            store
                .upsert_sample(&key, j, &make_tagged_payload(tag, j), |_| Ok(()))
                .expect("child private upsert");
        }
        assert_eq!(
            store.load_from(&key, 0).expect("child load").len() as u64,
            MP_SAMPLES_PER_SERIES
        );
    }
}

#[test]
fn multiprocess_contention_preserves_bijective_dictionary_and_exact_rows() {
    let dir = temp_dir("shared-lmdb-multiprocess");
    let store = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("mp_ts", RotationPolicy::Forever),
        "mp-parent",
    )
    .expect("parent open");

    let exe = std::env::current_exe().expect("current_exe");
    let mut children = Vec::new();
    for child_id in 1_u64..=3 {
        let child = Command::new(&exe)
            .arg("--exact")
            .arg("multiprocess_child_worker")
            .arg("--nocapture")
            .env(MP_CHILD_ENV, "1")
            .env(MP_DIR_ENV, dir.path())
            .env(MP_ID_ENV, child_id.to_string())
            .spawn()
            .expect("spawn child process");
        children.push((child_id, child));
    }

    // Parent concurrently writes its own private series and reads shared series.
    for s in 0..MP_PRIVATE_SERIES {
        let key = format!("parent:{s}");
        let tag = 50_000 + s;
        let batch: Vec<(u64, Vec<u8>)> = (0..MP_SAMPLES_PER_SERIES)
            .map(|j| (j, make_tagged_payload(tag, j)))
            .collect();
        store
            .upsert_batch(&key, &batch, |_, _, _| Ok(()))
            .expect("parent private upsert");
        let _ = store.max_timestamp(&format!("shared:{}", s % MP_SHARED_SERIES));
    }
    // Parent also writes its slice (child_id = 0) of shared series.
    for s in 0..MP_SHARED_SERIES {
        let key = format!("shared:{s}");
        let batch: Vec<(u64, Vec<u8>)> = (0..MP_SAMPLES_PER_SERIES)
            .map(|j| (j, make_tagged_payload(100 + s, j)))
            .collect();
        store
            .upsert_batch(&key, &batch, |_, _, _| Ok(()))
            .expect("parent shared upsert");
    }

    for (child_id, mut child) in children {
        let status = child.wait().expect("wait child");
        assert!(status.success(), "child {child_id} failed: {status}");
    }

    // Verify 100% bijective dictionary integrity and zero duplicate IDs.
    let db_id = read_db_id(store.env(), "mp_ts");
    let (s2i, i2s) = assert_meta_dictionary_bijective(store.env(), db_id);
    let expected_series_count = (MP_SHARED_SERIES + 4 * MP_PRIVATE_SERIES) as usize;
    assert_eq!(s2i.len(), expected_series_count);
    assert_eq!(i2s.len(), expected_series_count);

    // Verify exact expected rows across every shared & private series.
    for s in 0..MP_SHARED_SERIES {
        let key = format!("shared:{s}");
        let rows = store.load_from(&key, 0).expect("verify shared");
        assert_eq!(rows.len() as u64, 4 * MP_SAMPLES_PER_SERIES);
        for (ts, raw) in rows {
            verify_tagged_payload(100 + s, ts, &raw);
        }
    }
    for s in 0..MP_PRIVATE_SERIES {
        let key = format!("parent:{s}");
        let rows = store.load_from(&key, 0).expect("verify parent");
        assert_eq!(rows.len() as u64, MP_SAMPLES_PER_SERIES);
        for (j, (ts, raw)) in rows.into_iter().enumerate() {
            assert_eq!(ts, j as u64);
            verify_tagged_payload(50_000 + s, ts, &raw);
        }
    }
    for child_id in 1_u64..=3 {
        for s in 0..MP_PRIVATE_SERIES {
            let key = format!("child-{child_id}:{s}");
            let rows = store.load_from(&key, 0).expect("verify child");
            assert_eq!(rows.len() as u64, MP_SAMPLES_PER_SERIES);
            let tag = 10_000 + child_id * 100 + s;
            for (j, (ts, raw)) in rows.into_iter().enumerate() {
                assert_eq!(ts, j as u64);
                verify_tagged_payload(tag, ts, &raw);
            }
        }
    }
}

// ============================================================================
// Adversarial Suite 3: Multi-Threaded MVCC Stress Test
// ============================================================================

#[test]
fn multithreaded_mvcc_stress_circular_and_max_age_with_concurrent_readers() {
    for policy in [
        RotationPolicy::Circular { max_count: 16 },
        RotationPolicy::MaxAgeMs { max_age_ms: 25 },
    ] {
        let dir = temp_dir("shared-lmdb-mvcc-stress");
        let store = Arc::new(open_store(dir.path(), policy));
        let stop = Arc::new(AtomicBool::new(false));
        let start = Arc::new(Barrier::new(9));

        let mut writers = Vec::new();
        for w in 0_u64..2 {
            let store = Arc::clone(&store);
            let start = Arc::clone(&start);
            writers.push(std::thread::spawn(move || {
                start.wait();
                for step in 0_u64..120 {
                    let s_idx = w * 10 + (step % 10);
                    let key = format!("mvcc:w{w}:s{s_idx}");
                    let tag = 1_000 + s_idx;
                    let ts_base = step * 3;
                    match step % 7 {
                        0 => {
                            let batch: Vec<(u64, Vec<u8>)> = (0..4)
                                .map(|k| {
                                    let ts = ts_base + k;
                                    (ts, make_tagged_payload(tag, ts))
                                })
                                .collect();
                            store.replace_history(
                                &key,
                                batch.iter().map(|(t, v)| (*t, v.as_slice())),
                            )
                        }
                        3 => store.delete_range(&key, ts_base.saturating_sub(2)..=ts_base),
                        _ => store.upsert_sample(
                            &key,
                            ts_base,
                            &make_tagged_payload(tag, ts_base),
                            |_| Ok(()),
                        ),
                    }
                    .expect("writer op");
                }
            }));
        }

        let mut readers = Vec::new();
        for r in 0_u64..6 {
            let store = Arc::clone(&store);
            let stop = Arc::clone(&stop);
            let start = Arc::clone(&start);
            readers.push(std::thread::spawn(move || {
                start.wait();
                let mut checks = 0_usize;
                while !stop.load(Ordering::Acquire) || checks < 20 {
                    let w = (r + checks as u64) % 2;
                    let s_idx = w * 10 + ((r * 3 + checks as u64) % 10);
                    let key = format!("mvcc:w{w}:s{s_idx}");
                    let tag = 1_000 + s_idx;

                    let mut prev_ts = None;
                    store
                        .walk_from(&key, 0, |ts, raw| {
                            if let Some(p) = prev_ts {
                                assert!(ts > p, "timestamps must strictly increase");
                            }
                            prev_ts = Some(ts);
                            verify_tagged_payload(tag, ts, raw);
                            Ok(ControlFlow::Continue(()))
                        })
                        .expect("reader walk_from");

                    let max_ts = store.max_timestamp(&key).expect("reader max_ts");
                    if let Some(last) = prev_ts {
                        assert!(max_ts.is_some());
                        assert!(max_ts.unwrap() >= last);
                    }
                    checks += 1;
                }
            }));
        }

        start.wait();
        for w in writers {
            w.join().expect("writer join");
        }
        stop.store(true, Ordering::Release);
        for r in readers {
            r.join().expect("reader join");
        }

        let db_id = read_db_id(store.env(), "ts");
        let (s2i, _) = assert_meta_dictionary_bijective(store.env(), db_id);
        assert_eq!(s2i.len(), 20);
    }
}

// ============================================================================
// Adversarial Suite 4: Raw On-Disk Corruption & Tamper Fail-Closed Matrix
// ============================================================================

#[test]
fn raw_sm2_and_next_db_id_corruption_matrix_fails_closed() {
    let valid_sm2 = encode_sm2_v2(1, 5, 3);
    let bad_sm2_cases: Vec<(&str, Vec<u8>)> = vec![
        ("truncated-v1-16b", valid_sm2[..16].to_vec()),
        ("empty", vec![]),
        ("overlong-21b", [valid_sm2.as_slice(), &[0]].concat()),
        ("bad-magic", {
            let mut b = valid_sm2;
            b[0] = b'X';
            b.to_vec()
        }),
        ("version-1", {
            let mut b = valid_sm2;
            b[4..6].copy_from_slice(&1_u16.to_le_bytes());
            b.to_vec()
        }),
        ("version-99", {
            let mut b = valid_sm2;
            b[4..6].copy_from_slice(&99_u16.to_le_bytes());
            b.to_vec()
        }),
        ("reserved-byte-6", {
            let mut b = valid_sm2;
            b[6] = 1;
            b.to_vec()
        }),
        ("reserved-byte-7", {
            let mut b = valid_sm2;
            b[7] = 1;
            b.to_vec()
        }),
        ("db-id-zero", {
            let mut b = valid_sm2;
            b[8..12].copy_from_slice(&0_u32.to_le_bytes());
            b.to_vec()
        }),
        ("min-reader-gt-epoch", {
            let mut b = valid_sm2;
            b[12..16].copy_from_slice(&2_u32.to_le_bytes());
            b[16..20].copy_from_slice(&3_u32.to_le_bytes());
            b.to_vec()
        }),
    ];

    for (name, raw) in bad_sm2_cases {
        let dir = temp_dir("shared-lmdb-bad-sm2");
        {
            let env = open_raw_rw(dir.path());
            let mut wtxn = env.write_txn().unwrap();
            let _ = env
                .create_database::<heed::types::Bytes, heed::types::Bytes>(&mut wtxn, Some("ts"))
                .unwrap();
            let meta_db = env
                .create_database::<heed::types::Bytes, heed::types::Bytes>(
                    &mut wtxn,
                    Some(META_DB_NAME),
                )
                .unwrap();
            meta_db.put(&mut wtxn, b"sm2:ts", &raw).unwrap();
            meta_db
                .put(&mut wtxn, b"next_db_id", &2_u32.to_le_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Forever),
            name,
        )
        .expect_err("corrupt sm2 must fail closed");
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "{name}: expected Validation, got {err}"
        );
    }

    // Corrupt next_db_id cases on existing db_id=1 and new DB creation.
    let bad_next_cases: Vec<(&str, Vec<u8>)> = vec![
        ("len-3", vec![1, 2, 3]),
        ("zero", 0_u32.to_le_bytes().to_vec()),
        ("eq-existing-db-id", 1_u32.to_le_bytes().to_vec()),
    ];
    for (name, raw) in bad_next_cases {
        let dir = temp_dir("shared-lmdb-bad-next-db-id");
        {
            let store = open_store(dir.path(), RotationPolicy::Forever);
            let env = store.env();
            let mut wtxn = env.write_txn().unwrap();
            let meta_db = env
                .create_database::<heed::types::Bytes, heed::types::Bytes>(
                    &mut wtxn,
                    Some(META_DB_NAME),
                )
                .unwrap();
            meta_db.put(&mut wtxn, b"next_db_id", &raw).unwrap();
            wtxn.commit().unwrap();
        }
        let err = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("ts", RotationPolicy::Forever),
            name,
        )
        .expect_err("corrupt next_db_id must fail closed");
        assert!(
            matches!(err, LmdbError::Validation(_)),
            "{name}: expected Validation, got {err}"
        );
    }

    // next_db_id == u32::MAX overflow on creating a brand-new DB.
    {
        let dir = temp_dir("shared-lmdb-next-db-id-max");
        {
            let store = open_store(dir.path(), RotationPolicy::Forever);
            let env = store.env();
            let mut wtxn = env.write_txn().unwrap();
            let meta_db = env
                .create_database::<heed::types::Bytes, heed::types::Bytes>(
                    &mut wtxn,
                    Some(META_DB_NAME),
                )
                .unwrap();
            meta_db
                .put(&mut wtxn, b"next_db_id", &u32::MAX.to_le_bytes())
                .unwrap();
            wtxn.commit().unwrap();
        }
        let err = LmdbTimeseriesStore::open(
            dir.path(),
            StoreConfig::new("second_db", RotationPolicy::Forever),
            "overflow-db-id",
        )
        .expect_err("u32::MAX next_db_id must fail closed");
        assert!(matches!(err, LmdbError::Validation(_)));
    }
}

#[test]
fn raw_payload_and_dictionary_tamper_matrix_fails_closed() {
    let dir = temp_dir("shared-lmdb-payload-tamper");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 10 });
    store.upsert_sample("S1", 10, b"ok", |_| Ok(())).unwrap();
    let db_id = read_db_id(store.env(), "ts");

    // Inject rogue 15-byte and 17-byte keys inside series_id=1 range.
    for rogue_key in [
        vec![0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 10], // 15 bytes
        vec![0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 10, 0xff], // 17 bytes
    ] {
        let env = store.env();
        {
            let mut wtxn = env.write_txn().unwrap();
            let payload_db = env
                .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some("ts"))
                .unwrap()
                .unwrap();
            payload_db.put(&mut wtxn, &rogue_key, b"bad").unwrap();
            wtxn.commit().unwrap();
        }
        assert!(matches!(
            store.load_from("S1", 0),
            Err(LmdbError::InvalidKey(_))
        ));
        assert!(matches!(
            store.max_timestamp("S1"),
            Err(LmdbError::InvalidKey(_))
        ));
        assert!(matches!(
            store.delete_range("S1", ..),
            Err(LmdbError::InvalidKey(_))
        ));
        // Clean up rogue key before next case.
        {
            let mut wtxn = env.write_txn().unwrap();
            let payload_db = env
                .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some("ts"))
                .unwrap()
                .unwrap();
            payload_db.delete(&mut wtxn, &rogue_key).unwrap();
            wtxn.commit().unwrap();
        }
    }

    // Inject rogue 16-byte key with series_id=0 and tamper s2i to point at 0.
    {
        let env = store.env();
        let mut wtxn = env.write_txn().unwrap();
        let payload_db = env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some("ts"))
            .unwrap()
            .unwrap();
        payload_db.put(&mut wtxn, &[0_u8; 16], b"zero").unwrap();
        let meta_db = env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        meta_db
            .put(
                &mut wtxn,
                &encode_s2i_key(db_id, "ZERO_REF"),
                &0_u64.to_be_bytes(),
            )
            .unwrap();
        wtxn.commit().unwrap();
    }
    assert!(matches!(
        store.load_from("ZERO_REF", 0),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        store.upsert_sample("ZERO_REF", 1, b"x", |_| Ok(())),
        Err(LmdbError::Validation(_))
    ));

    // Tamper s2i (truncated), ni2 (truncated / 0 / u64::MAX / collision), and sc3 (truncated).
    {
        let env = store.env();
        let mut wtxn = env.write_txn().unwrap();
        let meta_db = env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        meta_db
            .put(&mut wtxn, &encode_s2i_key(db_id, "TRUNC_S2I"), &[0; 7])
            .unwrap();
        meta_db
            .put(&mut wtxn, &encode_sc3_key(db_id, 1), &[1, 2, 3])
            .unwrap();
        wtxn.commit().unwrap();
    }
    assert!(matches!(
        store.load_from("TRUNC_S2I", 0),
        Err(LmdbError::Validation(_))
    ));
    assert!(matches!(
        store.upsert_sample("S1", 11, b"v", |_| Ok(())),
        Err(LmdbError::Validation(_))
    ));

    for bad_ni in [
        &[0_u8; 4][..],
        &0_u64.to_le_bytes()[..],
        &u64::MAX.to_le_bytes()[..],
        &1_u64.to_le_bytes()[..], // collides with existing i2s(1) for S1
    ] {
        let env = store.env();
        let mut wtxn = env.write_txn().unwrap();
        let meta_db = env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        meta_db
            .put(&mut wtxn, &encode_ni2_key(db_id), bad_ni)
            .unwrap();
        wtxn.commit().unwrap();
        assert!(matches!(
            store.upsert_sample("BRAND_NEW", 1, b"x", |_| Ok(())),
            Err(LmdbError::Validation(_))
        ));
    }
}

// ============================================================================
// Adversarial Suite 5: Boundary Keys, Extreme Timestamps & Config Guards
// ============================================================================

#[test]
fn series_key_validation_boundaries_and_empty_series_batch_skew() {
    let dir = temp_dir("shared-lmdb-series-key-bounds");
    let min_key = "x";
    let exact_max = "k".repeat(MAX_SERIES_KEY_BYTES);
    let too_long = "k".repeat(MAX_SERIES_KEY_BYTES + 1);
    assert_eq!(MAX_SERIES_KEY_BYTES, 503);

    {
        let store = open_store(dir.path(), RotationPolicy::Forever);
        store
            .upsert_sample(min_key, 0, b"min", |_| Ok(()))
            .expect("1-byte key");
        store
            .upsert_sample(&exact_max, 1, b"ok", |_| Ok(()))
            .expect("503-byte max series key");
        assert_eq!(store.max_timestamp(&exact_max).unwrap(), Some(1));
        assert_eq!(
            store.load_from(&exact_max, 0).unwrap(),
            vec![(1, b"ok".to_vec())]
        );

        // Empty, NUL-containing, and 504-byte keys rejected across every API.
        for bad in ["", "bad\0key", too_long.as_str()] {
            assert!(matches!(
                store.max_timestamp(bad),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.walk_from(bad, 0, |_, _| Ok(ControlFlow::Continue(()))),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.replace_history(bad, std::iter::empty::<(u64, &[u8])>()),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.upsert_sample(bad, 1, b"x", |_| Ok(())),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.upsert_batch_refs(bad, &[], |_, _, _| Ok(())),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.delete_range(bad, 5..5),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.load_from(bad, 0),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.load_from_with_limit(bad, 0, 0),
                Err(LmdbError::Validation(_))
            ));
            assert!(matches!(
                store.delete_timestamps_batch(bad, &[]),
                Err(LmdbError::Validation(_))
            ));
        }
    }

    // 503-byte key survives reopen cleanly.
    {
        let store = open_store(dir.path(), RotationPolicy::Forever);
        assert_eq!(
            store.load_from(min_key, 0).unwrap(),
            vec![(0, b"min".to_vec())]
        );
        assert_eq!(
            store.load_from(&exact_max, 0).unwrap(),
            vec![(1, b"ok".to_vec())]
        );
        let db_id = read_db_id(store.env(), "ts");
        assert_meta_dictionary_bijective(store.env(), db_id);
    }

    // Empty-series batch skew: poisoned jump fails without allocating a series_id.
    let skew_dir = temp_dir("shared-lmdb-empty-batch-skew");
    let store = LmdbTimeseriesStore::open(
        skew_dir.path(),
        StoreConfig::new(
            "ts",
            RotationPolicy::MaxAgeMs {
                max_age_ms: 86_400_000,
            },
        )
        .with_max_future_skew_ms(60_000),
        "empty-batch-skew",
    )
    .expect("open skew store");

    let poisoned = store.upsert_batch(
        "POISONED",
        &[(1_000, payload(1)), (u64::MAX, payload(2))],
        |_, _, _| Ok(()),
    );
    assert!(matches!(poisoned, Err(LmdbError::Validation(_))));
    assert_eq!(store.max_timestamp("POISONED").unwrap(), None);

    let db_id = read_db_id(store.env(), "ts");
    let (s2i, _) = assert_meta_dictionary_bijective(store.env(), db_id);
    assert!(!s2i.contains_key("POISONED"));

    let backfill: Vec<(u64, Vec<u8>)> = (0_u64..10).map(|i| (i * 60_000, payload(i))).collect();
    store
        .upsert_batch("BACKFILL", backfill.as_slice(), |_, _, _| Ok(()))
        .expect("contiguous backfill must succeed");
    assert_eq!(store.load_from("BACKFILL", 0).unwrap().len(), 10);
}

#[test]
fn extreme_timestamps_reverse_order_duplicates_and_excluded_bounds() {
    let dir = temp_dir("shared-lmdb-extreme-ts");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 10 });

    // Reverse order + duplicate timestamp in same batch.
    store
        .upsert_batch(
            "EXT",
            &[
                (u64::MAX, payload(4)),
                (u64::MAX - 1, payload(3)),
                (1, payload(2)),
                (0, payload(1)),
                (1, payload(22)),
            ],
            |ts, existing, incoming| {
                assert_eq!(ts, 1);
                assert_eq!(decode_u64(existing), 2);
                assert_eq!(decode_u64(incoming), 22);
                Ok(())
            },
        )
        .expect("upsert extremes");

    let loaded = store.load_from("EXT", 0).unwrap();
    assert_eq!(
        loaded
            .iter()
            .map(|(t, v)| (*t, decode_u64(v)))
            .collect::<Vec<_>>(),
        vec![(0, 1), (1, 22), (u64::MAX - 1, 3), (u64::MAX, 4)]
    );
    assert_eq!(store.max_timestamp("EXT").unwrap(), Some(u64::MAX));

    // Delete (Excluded(0), Excluded(u64::MAX)) keeps only 0 and u64::MAX.
    store
        .delete_range("EXT", (Bound::Excluded(0), Bound::Excluded(u64::MAX)))
        .expect("delete excluded extremes");
    let remaining = store.load_from("EXT", 0).unwrap();
    assert_eq!(
        remaining
            .iter()
            .map(|(t, v)| (*t, decode_u64(v)))
            .collect::<Vec<_>>(),
        vec![(0, 1), (u64::MAX, 4)]
    );

    // Circular count must remain exact (2): inserting 8 rows must NOT trim 0 or u64::MAX.
    for ts in 10_u64..18 {
        store
            .upsert_sample("EXT", ts, payload(ts).as_slice(), |_| Ok(()))
            .unwrap();
    }
    assert_eq!(store.load_from("EXT", 0).unwrap().len(), 10);
    assert_eq!(store.load_from("EXT", 0).unwrap()[0].0, 0);
}

#[test]
fn error_helpers_schema_epoch_too_new_no_meta_sync_prepare_close_and_journal_guard() {
    let map_full = LmdbError::Heed {
        context: "test".to_string(),
        source: heed::Error::Mdb(heed::MdbError::MapFull),
    };
    assert!(map_full.is_map_full());
    assert!(!map_full.is_readers_full());
    assert!(!map_full.is_dbs_full());

    let readers_full = LmdbError::Heed {
        context: "test".to_string(),
        source: heed::Error::Mdb(heed::MdbError::ReadersFull),
    };
    assert!(readers_full.is_readers_full());
    assert!(!readers_full.is_map_full());

    let dbs_full = LmdbError::Heed {
        context: "test".to_string(),
        source: heed::Error::Mdb(heed::MdbError::DbsFull),
    };
    assert!(dbs_full.is_dbs_full());
    assert!(!dbs_full.is_map_full());

    let dir = temp_dir("shared-lmdb-nometasync");
    let cfg =
        StoreConfig::new("ts", RotationPolicy::Forever).with_durability(DurabilityMode::NoMetaSync);
    let store = LmdbTimeseriesStore::open(dir.path(), cfg, "nometasync").expect("open");
    assert_eq!(store.durability(), DurabilityMode::NoMetaSync);
    store.upsert_sample("S", 1, b"v", |_| Ok(())).unwrap();
    let debug = format!("{store:?}");
    assert!(debug.contains("db_name"));
    assert!(debug.contains("db_id"));
    store.prepare_for_closing().wait();

    // SchemaEpochTooNew enforcement on v2 sm2:ts.
    {
        let env = open_raw_rw(dir.path());
        let mut wtxn = env.write_txn().unwrap();
        let meta_db = env
            .create_database::<heed::types::Bytes, heed::types::Bytes>(
                &mut wtxn,
                Some(META_DB_NAME),
            )
            .unwrap();
        let raw = encode_sm2_v2(1, 5, 4);
        meta_db.put(&mut wtxn, b"sm2:ts", &raw).unwrap();
        wtxn.commit().unwrap();
    }
    let epoch_err = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("ts", RotationPolicy::Forever).with_supported_schema_epoch(3),
        "old-reader",
    )
    .expect_err("reader epoch 3 < min_reader_epoch 4 must fail");
    assert!(matches!(
        epoch_err,
        LmdbError::SchemaEpochTooNew {
            on_disk_epoch: 5,
            min_reader_epoch: 4,
            supported_epoch: 3,
            ..
        }
    ));

    let journal_parent = temp_dir("shared-lmdb-journal-guard");
    let target = journal_parent.path().join("mydb");
    let journal = journal_parent.path().join(".mydb.migration.journal");
    std::fs::write(&journal, b"in-progress").unwrap();
    let j_err = LmdbTimeseriesStore::open(
        &target,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "journal-blocked",
    )
    .expect_err("unfinished migration journal must block open");
    assert!(matches!(j_err, LmdbError::Validation(_)));
    assert!(!target.exists());
    std::fs::remove_file(&journal).unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(journal_parent.path().join("missing-target"), &journal).unwrap();
        let sym_err = LmdbTimeseriesStore::open(
            &target,
            StoreConfig::new("ts", RotationPolicy::Forever),
            "journal-symlink-blocked",
        )
        .expect_err("dangling symlink migration journal must block open");
        assert!(matches!(sym_err, LmdbError::Validation(_)));
        assert!(!target.exists());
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
fn load_from_with_limit_paginates_and_handles_bounds() {
    let dir = temp_dir("shared-lmdb-load-limit");
    let store = open_store(dir.path(), RotationPolicy::Forever);

    let parent_rows = (1_u64..=5)
        .map(|ts| (ts * 10, payload(ts * 10)))
        .collect::<Vec<_>>();
    store
        .upsert_batch("tenant-a", parent_rows.as_slice(), |_, _, _| Ok(()))
        .expect("seed parent");

    store
        .upsert_sample("tenant-a:device-42", 20, b"child-secret", |_| Ok(()))
        .expect("seed child");
    store
        .upsert_sample(
            "tenant-a|00000000000000000025",
            25,
            b"mid-child-secret",
            |_| Ok(()),
        )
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
    let dir = temp_dir("shared-lmdb-delete-batch-max-ts");
    let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 5 });

    assert_eq!(store.max_timestamp("BTCUSDT").expect("empty max_ts"), None);
    assert_eq!(
        store
            .delete_timestamps_batch("BTCUSDT", &[])
            .expect("empty delete batch"),
        0
    );

    for ts in [3_u64, 1, 5, 2, 4] {
        store
            .upsert_sample("BTCUSDT", ts, payload(ts).as_slice(), |_| Ok(()))
            .expect("seed");
    }
    assert_eq!(
        store.max_timestamp("BTCUSDT").expect("populated max_ts"),
        Some(5)
    );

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

#[test]
fn rotation_policy_boundaries_and_future_skew_protection() {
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
fn batch_upsert_and_refs_commit_all_rows_and_validate_conflicts() {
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

    let refs = rows
        .iter()
        .map(|(ts, raw)| (*ts, raw.as_slice()))
        .collect::<Vec<_>>();
    store
        .upsert_batch_refs("ETHUSDT", refs.as_slice(), |_, _, _| Ok(()))
        .expect("batch upsert refs");
    assert_eq!(store.load_from("ETHUSDT", 0).unwrap().len(), 10_000);

    let err = store
        .upsert_batch("BTCUSDT", &[(5_u64, payload(999))], |ts, existing, inc| {
            if decode_u64(existing) != decode_u64(inc) {
                return Err(LmdbError::Conflict(format!("conflict at {ts}")));
            }
            Ok(())
        })
        .expect_err("batch conflict expected");
    assert!(err.to_string().contains("conflict at 5"));
}

#[test]
fn delete_range_supports_bounded_and_open_ended_ranges() {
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

    store.delete_range("BTCUSDT", 3_u64..=6).unwrap();
    store.delete_range("BTCUSDT", 8_u64..).unwrap();
    store.delete_range("BTCUSDT", ..=1_u64).unwrap();

    assert_eq!(
        store
            .load_from("BTCUSDT", 0)
            .unwrap()
            .into_iter()
            .map(|(ts, _)| ts)
            .collect::<Vec<_>>(),
        vec![2, 7]
    );
    assert_eq!(store.load_from("ETHUSDT", 0).unwrap().len(), 10);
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
fn resolve_data_dir_respects_env_override_and_fallback() {
    let dir = temp_dir("shared-lmdb-env");
    let override_dir = dir.path().join("override");
    std::fs::create_dir_all(&override_dir).expect("create override");
    {
        let key = "RUST_BOT_TEST_SHARED_LMDB_DIR";
        let _guard = EnvVarGuard::set(key, override_dir.as_os_str());
        assert_eq!(resolve_data_dir(dir.path(), key), override_dir);
    }
    {
        let key = "RUST_BOT_TEST_SHARED_LMDB_DIR_DEFAULT";
        let _guard = EnvVarGuard::remove(key);
        assert_eq!(resolve_data_dir(dir.path(), key), dir.path());
    }
}

// ============================================================================
// Adversarial Suite 6: Stateful Proptest Model Checker vs BTreeMap Oracle
// ============================================================================

#[derive(Debug, Clone)]
enum ModelOp {
    UpsertSample {
        series_idx: usize,
        ts: u64,
        val: u8,
    },
    UpsertBatch {
        series_idx: usize,
        items: Vec<(u64, u8)>,
    },
    ReplaceHistory {
        series_idx: usize,
        items: Vec<(u64, u8)>,
    },
    DeleteRange {
        series_idx: usize,
        start: u64,
        end: u64,
    },
    DeleteTimestampsBatch {
        series_idx: usize,
        timestamps: Vec<u64>,
    },
    LoadFrom {
        series_idx: usize,
        start: u64,
    },
    LoadFromWithLimit {
        series_idx: usize,
        start: u64,
        limit: usize,
    },
    MaxTimestamp {
        series_idx: usize,
    },
    ReopenStore {
        new_policy: RotationPolicy,
    },
}

fn oracle_apply_policy(series: &mut BTreeMap<u64, Vec<u8>>, policy: RotationPolicy) {
    match policy {
        RotationPolicy::Forever => {}
        RotationPolicy::Circular { max_count } => {
            while series.len() > max_count {
                if let Some(&oldest) = series.keys().next() {
                    series.remove(&oldest);
                }
            }
        }
        RotationPolicy::MaxAgeMs { max_age_ms } => {
            if let Some(&latest) = series.keys().next_back() {
                let cutoff = latest.saturating_sub(max_age_ms);
                series.retain(|&ts, _| ts >= cutoff);
            }
        }
    }
}

fn model_policy_strategy() -> impl Strategy<Value = RotationPolicy> {
    prop_oneof![
        Just(RotationPolicy::Forever),
        (1_usize..=4).prop_map(|max_count| RotationPolicy::Circular { max_count }),
        (0_u64..=30).prop_map(|max_age_ms| RotationPolicy::MaxAgeMs { max_age_ms }),
    ]
}

fn model_op_strategy() -> impl Strategy<Value = ModelOp> {
    prop_oneof![
        (0_usize..5, 0_u64..80, any::<u8>()).prop_map(|(series_idx, ts, val)| {
            ModelOp::UpsertSample {
                series_idx,
                ts,
                val,
            }
        }),
        (
            0_usize..5,
            proptest::collection::vec((0_u64..80, any::<u8>()), 0..=6)
        )
            .prop_map(|(series_idx, items)| ModelOp::UpsertBatch { series_idx, items }),
        (
            0_usize..5,
            proptest::collection::vec((0_u64..80, any::<u8>()), 0..=6)
        )
            .prop_map(|(series_idx, items)| ModelOp::ReplaceHistory { series_idx, items }),
        (0_usize..5, 0_u64..80, 0_u64..80).prop_map(|(series_idx, start, end)| {
            ModelOp::DeleteRange {
                series_idx,
                start,
                end,
            }
        }),
        (0_usize..5, proptest::collection::vec(0_u64..80, 0..=5)).prop_map(
            |(series_idx, timestamps)| ModelOp::DeleteTimestampsBatch {
                series_idx,
                timestamps
            }
        ),
        (0_usize..5, 0_u64..80)
            .prop_map(|(series_idx, start)| ModelOp::LoadFrom { series_idx, start }),
        (0_usize..5, 0_u64..80, 0_usize..=6).prop_map(|(series_idx, start, limit)| {
            ModelOp::LoadFromWithLimit {
                series_idx,
                start,
                limit,
            }
        }),
        (0_usize..5).prop_map(|series_idx| ModelOp::MaxTimestamp { series_idx }),
        model_policy_strategy().prop_map(|new_policy| ModelOp::ReopenStore { new_policy }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn stateful_model_matches_btreemap_oracle_across_policies_and_reopens(
        mut policy in model_policy_strategy(),
        ops in proptest::collection::vec(model_op_strategy(), 40),
    ) {
        let dir = temp_dir("shared-lmdb-proptest");
        let series_names = ["a", "a:", "a|", "s:emoji-🔥", "z"];
        let mut store = open_store(dir.path(), policy);
        let mut oracle: BTreeMap<String, BTreeMap<u64, Vec<u8>>> = BTreeMap::new();

        for op in ops {
            match op {
                ModelOp::UpsertSample { series_idx, ts, val } => {
                    let key = series_names[series_idx];
                    let v = vec![val];
                    store.upsert_sample(key, ts, &v, |_| Ok(())).unwrap();
                    let entry = oracle.entry(key.to_string()).or_default();
                    entry.insert(ts, v);
                    oracle_apply_policy(entry, policy);
                }
                ModelOp::UpsertBatch { series_idx, items } => {
                    let key = series_names[series_idx];
                    let owned: Vec<(u64, Vec<u8>)> = items.iter().map(|&(t, v)| (t, vec![v])).collect();
                    store.upsert_batch(key, &owned, |_, _, _| Ok(())).unwrap();
                    if !items.is_empty() {
                        let entry = oracle.entry(key.to_string()).or_default();
                        for (t, v) in owned {
                            entry.insert(t, v);
                        }
                        oracle_apply_policy(entry, policy);
                    }
                }
                ModelOp::ReplaceHistory { series_idx, items } => {
                    let key = series_names[series_idx];
                    let owned: Vec<(u64, Vec<u8>)> = items.iter().map(|&(t, v)| (t, vec![v])).collect();
                    store
                        .replace_history(key, owned.iter().map(|(t, v)| (*t, v.as_slice())))
                        .unwrap();
                    let entry = oracle.entry(key.to_string()).or_default();
                    entry.clear();
                    for (t, v) in owned {
                        entry.insert(t, v);
                    }
                    oracle_apply_policy(entry, policy);
                }
                ModelOp::DeleteRange { series_idx, start, end } => {
                    let key = series_names[series_idx];
                    store.delete_range(key, start..=end).unwrap();
                    if start <= end
                        && let Some(entry) = oracle.get_mut(key)
                    {
                        entry.retain(|&ts, _| !(ts >= start && ts <= end));
                    }
                }
                ModelOp::DeleteTimestampsBatch { series_idx, timestamps } => {
                    let key = series_names[series_idx];
                    let actual_deleted = store.delete_timestamps_batch(key, &timestamps).unwrap();
                    let mut expected_deleted = 0usize;
                    if let Some(entry) = oracle.get_mut(key) {
                        let unique: BTreeSet<u64> = timestamps.into_iter().collect();
                        for ts in unique {
                            if entry.remove(&ts).is_some() {
                                expected_deleted += 1;
                            }
                        }
                    }
                    prop_assert_eq!(actual_deleted, expected_deleted);
                }
                ModelOp::LoadFrom { series_idx, start } => {
                    let key = series_names[series_idx];
                    let actual = store.load_from(key, start).unwrap();
                    let expected: Vec<(u64, Vec<u8>)> = oracle
                        .get(key)
                        .map(|m| m.range(start..).map(|(&t, v)| (t, v.clone())).collect())
                        .unwrap_or_default();
                    prop_assert_eq!(actual, expected);
                }
                ModelOp::LoadFromWithLimit { series_idx, start, limit } => {
                    let key = series_names[series_idx];
                    let actual = store.load_from_with_limit(key, start, limit).unwrap();
                    let expected: Vec<(u64, Vec<u8>)> = oracle
                        .get(key)
                        .map(|m| {
                            m.range(start..)
                                .take(limit)
                                .map(|(&t, v)| (t, v.clone()))
                                .collect()
                        })
                        .unwrap_or_default();
                    prop_assert_eq!(actual, expected);
                }
                ModelOp::MaxTimestamp { series_idx } => {
                    let key = series_names[series_idx];
                    let actual = store.max_timestamp(key).unwrap();
                    let expected = oracle.get(key).and_then(|m| m.keys().next_back().copied());
                    prop_assert_eq!(actual, expected);
                }
                ModelOp::ReopenStore { new_policy } => {
                    drop(store);
                    policy = new_policy;
                    store = open_store(dir.path(), policy);
                }
            }

            // Invariant: `sc3:` exists on disk iff active policy is `Circular`.
            let db_id = read_db_id(store.env(), "ts");
            if !matches!(policy, RotationPolicy::Circular { .. }) {
                prop_assert_eq!(count_sc3_in_env(store.env(), db_id), 0);
            }

            // Assert full state equality across every series after EVERY step.
            for &key in &series_names {
                let actual = store.load_from(key, 0).unwrap();
                let expected: Vec<(u64, Vec<u8>)> = oracle
                    .get(key)
                    .map(|m| m.iter().map(|(&t, v)| (t, v.clone())).collect())
                    .unwrap_or_default();
                prop_assert_eq!(actual, expected, "mismatch for series {:?}", key);
            }
        }

        let db_id = read_db_id(store.env(), "ts");
        assert_meta_dictionary_bijective(store.env(), db_id);
    }
}

#[test]
fn rotation_policy_transitions_clear_sc3_and_self_heal_inflated_counter() {
    // 1. Circular -> Forever (deletes & inserts) -> Circular: zero sc3 under Forever,
    //    no data loss, and no write black-holing on return to Circular.
    let dir = temp_dir("shared-lmdb-policy-transitions");
    {
        let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 5 });
        let batch: Vec<(u64, Vec<u8>)> = (1..=5).map(|t| (t, payload(t))).collect();
        store.upsert_batch("S", &batch, |_, _, _| Ok(())).unwrap();
        let db_id = read_db_id(store.env(), "ts");
        assert_eq!(count_sc3_in_env(store.env(), db_id), 1);
    }
    {
        let store = open_store(dir.path(), RotationPolicy::Forever);
        let db_id = read_db_id(store.env(), "ts");
        assert_eq!(count_sc3_in_env(store.env(), db_id), 0);
        store.delete_range("S", 1..=4).unwrap();
        store
            .upsert_sample("S", 6, &payload(6), |_| Ok(()))
            .unwrap();
        assert_eq!(count_sc3_in_env(store.env(), db_id), 0);
        assert_eq!(store.load_from("S", 0).unwrap().len(), 2);
    }
    {
        let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 5 });
        // Only ts=5,6 remain; inserting ts=7,8,9 must keep ALL 5 rows (no premature trim).
        for t in 7..=9 {
            store
                .upsert_sample("S", t, &payload(t), |_| Ok(()))
                .unwrap();
        }
        let ts: Vec<u64> = store
            .load_from("S", 0)
            .unwrap()
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(ts, vec![5, 6, 7, 8, 9]);
        // One more row trims only oldest (ts=5).
        store
            .upsert_sample("S", 10, &payload(10), |_| Ok(()))
            .unwrap();
        let ts: Vec<u64> = store
            .load_from("S", 0)
            .unwrap()
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(ts, vec![6, 7, 8, 9, 10]);
    }

    // 2. Circular -> MaxAgeMs -> Circular: zero sc3 keys under MaxAgeMs, exact rebuild on return.
    {
        let store = open_store(dir.path(), RotationPolicy::MaxAgeMs { max_age_ms: 2 });
        let db_id = read_db_id(store.env(), "ts");
        assert_eq!(count_sc3_in_env(store.env(), db_id), 0);
        store
            .upsert_sample("S", 11, &payload(11), |_| Ok(()))
            .unwrap();
        assert_eq!(count_sc3_in_env(store.env(), db_id), 0);
        let ts: Vec<u64> = store
            .load_from("S", 0)
            .unwrap()
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(ts, vec![9, 10, 11]);
    }
    {
        let store = open_store(dir.path(), RotationPolicy::Circular { max_count: 4 });
        store
            .upsert_sample("S", 12, &payload(12), |_| Ok(()))
            .unwrap();
        let ts: Vec<u64> = store
            .load_from("S", 0)
            .unwrap()
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        assert_eq!(ts, vec![9, 10, 11, 12]);
    }

    // 3. Self-heal artificially inflated sc3 counter on EOF instead of persisting stale > 0.
    let heal_dir = temp_dir("shared-lmdb-sc3-self-heal");
    let store = open_store(heal_dir.path(), RotationPolicy::Circular { max_count: 5 });
    store
        .upsert_sample("H", 1, &payload(1), |_| Ok(()))
        .unwrap();
    store
        .upsert_sample("H", 2, &payload(2), |_| Ok(()))
        .unwrap();
    let db_id = read_db_id(store.env(), "ts");
    {
        let mut wtxn = store.env().write_txn().unwrap();
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        meta_db
            .put(&mut wtxn, &encode_sc3_key(db_id, 1), &100_u64.to_le_bytes())
            .unwrap();
        wtxn.commit().unwrap();
    }
    // Inserting ts=3 raises inflated count to 101 (> max_count=5), hits EOF after deleting 3 rows,
    // and must clear sc3: completely instead of writing 98 onto an empty series.
    store
        .upsert_sample("H", 3, &payload(3), |_| Ok(()))
        .unwrap();
    assert!(store.load_from("H", 0).unwrap().is_empty());
    assert_eq!(count_sc3_in_env(store.env(), db_id), 0);
    // Next write starts fresh with no black-holing.
    store
        .upsert_sample("H", 4, &payload(4), |_| Ok(()))
        .unwrap();
    assert_eq!(store.load_from("H", 0).unwrap(), vec![(4, payload(4))]);
}

#[test]
fn series_cache_capacity_eviction_and_clear_series_cache() {
    // Bounded cache capacity = 2 handles >2 series cleanly.
    let dir = temp_dir("shared-lmdb-cache-bounded");
    let store = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("ts", RotationPolicy::Forever).with_series_cache_capacity(2),
        "bounded-cache",
    )
    .expect("open bounded cache store");

    for i in 0_u64..10 {
        let key = format!("s:{i}");
        store
            .upsert_sample(&key, i, &payload(i), |_| Ok(()))
            .expect("upsert");
    }
    for i in 0_u64..10 {
        let key = format!("s:{i}");
        assert_eq!(store.load_from(&key, 0).unwrap(), vec![(i, payload(i))]);
    }

    // Zero cache capacity disables caching cleanly.
    let zero_dir = temp_dir("shared-lmdb-cache-zero");
    let zero_store = LmdbTimeseriesStore::open(
        zero_dir.path(),
        StoreConfig::new("ts", RotationPolicy::Forever).with_series_cache_capacity(0),
        "zero-cache",
    )
    .expect("open zero cache store");
    zero_store
        .upsert_sample("A", 1, &payload(1), |_| Ok(()))
        .unwrap();
    assert_eq!(zero_store.load_from("A", 0).unwrap(), vec![(1, payload(1))]);

    // Direct env() dictionary mutation becomes visible after clear_series_cache().
    let db_id = read_db_id(store.env(), "ts");
    let orig_rows = store.load_from("s:0", 0).unwrap();
    assert_eq!(orig_rows, vec![(0, payload(0))]);
    {
        let mut wtxn = store.env().write_txn().unwrap();
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        // Remap s:0 to point to s:1's series_id (2).
        meta_db
            .put(
                &mut wtxn,
                &encode_s2i_key(db_id, "s:0"),
                &2_u64.to_be_bytes(),
            )
            .unwrap();
        wtxn.commit().unwrap();
    }
    store.clear_series_cache();
    assert_eq!(store.load_from("s:0", 0).unwrap(), vec![(1, payload(1))]);
}

#[test]
fn timeseries_open_rejects_db_names_above_507_bytes() {
    assert_eq!(MAX_TIMESERIES_DB_NAME_BYTES, 507);
    let parent = temp_dir("shared-lmdb-ts-dbname-len");

    let ok_name = "d".repeat(MAX_TIMESERIES_DB_NAME_BYTES);
    let ok_dir = parent.path().join("ok");
    let store = LmdbTimeseriesStore::open(
        &ok_dir,
        StoreConfig::new(&ok_name, RotationPolicy::Forever),
        "max-ts-db-name",
    )
    .expect("507-byte timeseries db_name must succeed");
    store
        .upsert_sample("S", 1, &payload(42), |_| Ok(()))
        .expect("write max db_name");
    assert_eq!(store.load_from("S", 0).unwrap(), vec![(1, payload(42))]);

    for len in 508..=511 {
        let too_long = "d".repeat(len);
        let dir = parent.path().join(format!("too-long-{len}"));
        let err = LmdbTimeseriesStore::open(
            &dir,
            StoreConfig::new(&too_long, RotationPolicy::Forever),
            "too-long-ts-db-name",
        )
        .expect_err("timeseries db_name > 507 bytes must fail");
        assert!(matches!(err, LmdbError::Validation(_)), "len={len}: {err}");
        assert!(!dir.exists());
    }
}

#[test]
fn missing_next_db_id_with_existing_sm2_fails_closed() {
    let dir = temp_dir("shared-lmdb-missing-next-db-id");
    let store = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("ts1", RotationPolicy::Forever),
        "ts1-seed",
    )
    .expect("open ts1");
    store
        .upsert_sample("S", 1, &payload(11), |_| Ok(()))
        .expect("seed ts1");
    {
        let mut wtxn = store.env().write_txn().unwrap();
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        assert!(meta_db.delete(&mut wtxn, b"next_db_id").unwrap());
        wtxn.commit().unwrap();
    }
    store.prepare_for_closing().wait();

    let err = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("ts1", RotationPolicy::Forever),
        "ts1-reopen-missing-next",
    )
    .expect_err("existing sm2 without next_db_id must fail closed");
    assert!(matches!(err, LmdbError::Validation(_)));
}

#[test]
fn concurrent_mixed_rotation_policy_handles_preserve_sc3_and_data() {
    const STEP_ENV: &str = "SHARED_LMDB_MIXED_POLICY_STEP";
    const DIR_ENV: &str = "SHARED_LMDB_MIXED_POLICY_DIR";

    if let Ok(step) = std::env::var(STEP_ENV) {
        let root = std::env::var_os(DIR_ENV).expect("DIR_ENV");
        let forever = LmdbTimeseriesStore::open(
            Path::new(&root),
            StoreConfig::new("ts", RotationPolicy::Forever),
            "mixed-forever-child",
        )
        .expect("open forever in child process");
        let db_id = read_db_id(forever.env(), "ts");
        assert_eq!(count_sc3_in_env(forever.env(), db_id), 0);
        match step.as_str() {
            "delete_1_3" => {
                forever.delete_range("S", 1..=3).expect("forever delete");
                assert_eq!(count_sc3_in_env(forever.env(), db_id), 0);
            }
            "upsert_7" => {
                forever
                    .upsert_sample("S", 7, &payload(7), |_| Ok(()))
                    .expect("forever upsert 7");
                assert_eq!(count_sc3_in_env(forever.env(), db_id), 0);
            }
            "conc_200_220" => {
                for t in 200..220_u64 {
                    forever
                        .upsert_sample("CONC", t, &payload(t), |_| Ok(()))
                        .expect("forever child upsert");
                }
            }
            other => panic!("unknown mixed-policy child step: {other}"),
        }
        return;
    }

    let run_forever_child = |dir: &Path, step: &str| {
        let status = Command::new(std::env::current_exe().expect("current_exe"))
            .arg("--exact")
            .arg("concurrent_mixed_rotation_policy_handles_preserve_sc3_and_data")
            .arg("--nocapture")
            .env(STEP_ENV, step)
            .env(DIR_ENV, dir.as_os_str())
            .status()
            .expect("spawn mixed-policy child");
        assert!(status.success(), "child step {step} failed: {status}");
    };

    let dir = temp_dir("shared-lmdb-mixed-policy");
    let circ = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("ts", RotationPolicy::Circular { max_count: 5 }),
        "mixed-circ",
    )
    .expect("open circular");
    let initial: Vec<(u64, Vec<u8>)> = (1..=5).map(|t| (t, payload(t))).collect();
    circ.upsert_batch("S", &initial, |_, _, _| Ok(()))
        .expect("seed circular");
    let db_id = read_db_id(circ.env(), "ts");
    assert_eq!(count_sc3_in_env(circ.env(), db_id), 1);

    // Child process opens as Forever (clearing sc3 + setting rp2=[0]) and deletes 1..=3
    // while parent process still holds `circ` open in memory!
    run_forever_child(dir.path(), "delete_1_3");
    assert_eq!(count_sc3_in_env(circ.env(), db_id), 0);

    // Circular handle sees rp2=[0], recounts remaining {4, 5}, adds 6 => 3 (no premature trim).
    circ.upsert_sample("S", 6, &payload(6), |_| Ok(()))
        .expect("circ upsert 6");
    let ts: Vec<u64> = circ
        .load_from("S", 0)
        .unwrap()
        .into_iter()
        .map(|(t, _)| t)
        .collect();
    assert_eq!(ts, vec![4, 5, 6]);

    // Child Forever process opens/writes 7, clearing sc3 and setting rp2=[0].
    run_forever_child(dir.path(), "upsert_7");
    assert_eq!(count_sc3_in_env(circ.env(), db_id), 0);

    // Circular handle recounts {4, 5, 6, 7}, writes 8 => 5, then 9 => trims 4.
    circ.upsert_sample("S", 8, &payload(8), |_| Ok(()))
        .expect("circ upsert 8");
    circ.upsert_sample("S", 9, &payload(9), |_| Ok(()))
        .expect("circ upsert 9");
    let ts: Vec<u64> = circ
        .load_from("S", 0)
        .unwrap()
        .into_iter()
        .map(|(t, _)| t)
        .collect();
    assert_eq!(ts, vec![5, 6, 7, 8, 9]);

    // Concurrent multi-process writers mixing Circular (parent) and Forever (child).
    let mut child = Command::new(std::env::current_exe().expect("current_exe"))
        .arg("--exact")
        .arg("concurrent_mixed_rotation_policy_handles_preserve_sc3_and_data")
        .arg("--nocapture")
        .env(STEP_ENV, "conc_200_220")
        .env(DIR_ENV, dir.path().as_os_str())
        .spawn()
        .expect("spawn concurrent forever child");
    for t in 100..140_u64 {
        circ.upsert_sample("CONC", t, &payload(t), |_| Ok(()))
            .expect("circ parent upsert");
    }
    let status = child.wait().expect("wait concurrent child");
    assert!(status.success(), "concurrent child failed: {status}");

    // Final circular write brings CONC cleanly back to max_count=5 with exact sc3.
    circ.upsert_sample("CONC", 300, &payload(300), |_| Ok(()))
        .expect("final circular write");
    let rows = circ.load_from("CONC", 0).expect("load CONC");
    assert_eq!(rows.len(), 5);
    assert_eq!(rows.last().map(|(t, _)| *t), Some(300));
    let rtxn = circ.env().read_txn().unwrap();
    let meta_db = circ
        .env()
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
        .unwrap()
        .unwrap();
    let s2i = encode_s2i_key(db_id, "CONC");
    let series_id = u64::from_be_bytes(
        meta_db
            .get(&rtxn, &s2i)
            .unwrap()
            .unwrap()
            .try_into()
            .unwrap(),
    );
    let sc3_val = u64::from_le_bytes(
        meta_db
            .get(&rtxn, &encode_sc3_key(db_id, series_id))
            .unwrap()
            .unwrap()
            .try_into()
            .unwrap(),
    );
    assert_eq!(sc3_val, 5);
}

#[test]
fn lazy_delete_sc3_recount_and_fifo_series_cache_read_miss_populate() {
    let dir = temp_dir("shared-lmdb-lazy-sc3-and-cache");
    let store = LmdbTimeseriesStore::open(
        dir.path(),
        StoreConfig::new("ts", RotationPolicy::Circular { max_count: 10 })
            .with_series_cache_capacity(2),
        "lazy-sc3-cache",
    )
    .expect("open store");
    let batch: Vec<(u64, Vec<u8>)> = (1..=5).map(|t| (t, payload(t))).collect();
    store
        .upsert_batch("L", &batch, |_, _, _| Ok(()))
        .expect("seed L");
    let db_id = read_db_id(store.env(), "ts");
    let read_sc3 = |series: &str| -> Option<u64> {
        let rtxn = store.env().read_txn().unwrap();
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        let series_id = u64::from_be_bytes(
            meta_db
                .get(&rtxn, &encode_s2i_key(db_id, series))
                .unwrap()?
                .try_into()
                .unwrap(),
        );
        meta_db
            .get(&rtxn, &encode_sc3_key(db_id, series_id))
            .unwrap()
            .map(|raw| u64::from_le_bytes(raw.try_into().unwrap()))
    };

    // Delete sc3 manually to verify lazy recount behavior.
    {
        let mut wtxn = store.env().write_txn().unwrap();
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .unwrap()
            .unwrap();
        let series_id = u64::from_be_bytes(
            meta_db
                .get(&wtxn, &encode_s2i_key(db_id, "L"))
                .unwrap()
                .unwrap()
                .try_into()
                .unwrap(),
        );
        meta_db
            .delete(&mut wtxn, &encode_sc3_key(db_id, series_id))
            .unwrap();
        wtxn.commit().unwrap();
    }
    assert_eq!(read_sc3("L"), None);

    // No-op delete_range must NOT materialize sc3.
    store.delete_range("L", 100..=200).expect("noop delete");
    assert_eq!(read_sc3("L"), None);

    // Partial delete with >0 removed computes exact remaining count after delete.
    store.delete_range("L", 1..=2).expect("partial delete");
    assert_eq!(read_sc3("L"), Some(3));

    // Full-range delete clears sc3 completely.
    store.delete_range("L", ..).expect("full delete");
    assert_eq!(read_sc3("L"), None);

    // FIFO cache + read-miss caching: insert A, B; read A on fresh store; evict cleanly.
    store
        .upsert_sample("A", 1, &payload(1), |_| Ok(()))
        .unwrap();
    store
        .upsert_sample("B", 1, &payload(2), |_| Ok(()))
        .unwrap();
    store.clear_series_cache();
    assert_eq!(store.load_from("A", 0).unwrap(), vec![(1, payload(1))]);
    assert_eq!(store.load_from("B", 0).unwrap(), vec![(1, payload(2))]);
    // Insert C evicts oldest (A), keeping B and C.
    store
        .upsert_sample("C", 1, &payload(3), |_| Ok(()))
        .unwrap();
    assert_eq!(store.load_from("A", 0).unwrap(), vec![(1, payload(1))]);
    assert_eq!(store.load_from("B", 0).unwrap(), vec![(1, payload(2))]);
    assert_eq!(store.load_from("C", 0).unwrap(), vec![(1, payload(3))]);
}
