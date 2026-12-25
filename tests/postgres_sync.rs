#![cfg(feature = "postgres-sync")]

mod common;

use common::{I2S_PREFIX, NI2_PREFIX, S2I_PREFIX};

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

use heed::types::Bytes;
use shared_lmdb::postgres_sync::{
    DEFAULT_POSTGRES_CHUNK_SIZE, DEFAULT_POSTGRES_MAX_CHUNK_BYTES, MAX_POSTGRES_CHUNK_BYTES,
    PostgresTimeseriesConfig, ensure_timeseries_schema, restore_series_from_postgres,
    restore_series_from_postgres_streaming, sync_series_to_postgres,
};
use shared_lmdb::{
    DurabilityMode, LmdbError, LmdbTimeseriesStore, MAX_SERIES_KEY_BYTES, META_DB_NAME,
    RotationPolicy, StoreConfig,
};

static TABLE_NONCE: AtomicU64 = AtomicU64::new(1);

fn open_test_store_with_policy(
    dir: &tempfile::TempDir,
    policy: RotationPolicy,
    durability: DurabilityMode,
) -> LmdbTimeseriesStore {
    let mut cfg = StoreConfig::new("series", policy).with_durability(durability);
    cfg.map_size_bytes = 64 * 1024 * 1024;
    LmdbTimeseriesStore::open(dir.path(), cfg, "pg_sync_test").expect("open test store")
}

fn open_test_store(dir: &tempfile::TempDir, durability: DurabilityMode) -> LmdbTimeseriesStore {
    open_test_store_with_policy(dir, RotationPolicy::Forever, durability)
}

fn run_with_postgres<F, Fut>(tag: &str, f: F)
where
    F: FnOnce(tokio_postgres::Client, PostgresTimeseriesConfig) -> Fut,
    Fut: Future<Output = ()>,
{
    run_with_postgres_url(tag, |client, config, _url| f(client, config));
}

fn run_with_postgres_url<F, Fut>(tag: &str, f: F)
where
    F: FnOnce(tokio_postgres::Client, PostgresTimeseriesConfig, String) -> Fut,
    Fut: Future<Output = ()>,
{
    let require_pg = std::env::var("SHARED_LMDB_REQUIRE_POSTGRES").as_deref() == Ok("1");
    let db_url = match std::env::var("TEST_DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => {
            if require_pg {
                panic!("SHARED_LMDB_REQUIRE_POSTGRES=1 requires a non-empty TEST_DATABASE_URL");
            }
            eprintln!("skipping live postgres test '{tag}': TEST_DATABASE_URL not set or empty");
            return;
        }
    };

    let table_name = format!(
        "slmdb_t_{tag}_{}_{}",
        std::process::id(),
        TABLE_NONCE.fetch_add(1, Ordering::Relaxed)
    );
    let config = PostgresTimeseriesConfig::new(table_name.clone());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let panic_payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async {
            let (client, connection) =
                tokio_postgres::connect(db_url.as_str(), tokio_postgres::NoTls)
                    .await
                    .expect("connect to TEST_DATABASE_URL");
            let conn_task = tokio::spawn(async move {
                if let Err(err) = connection.await {
                    eprintln!("postgres connection error: {err}");
                }
            });

            ensure_timeseries_schema(&client, &config)
                .await
                .expect("ensure schema");

            f(client, config, db_url.clone()).await;

            let _ = conn_task.await;
        });
    }));

    // Reconnect solely for deterministic table cleanup because `f` owns the client
    // and may have panicked before exiting.
    rt.block_on(async {
        if let Ok((cleanup_client, cleanup_conn)) =
            tokio_postgres::connect(db_url.as_str(), tokio_postgres::NoTls).await
        {
            let cleanup_task = tokio::spawn(async move {
                let _ = cleanup_conn.await;
            });
            let drop_sql = format!("DROP TABLE IF EXISTS \"{table_name}\"");
            let _ = cleanup_client.execute(drop_sql.as_str(), &[]).await;
            drop(cleanup_client);
            let _ = cleanup_task.await;
        }
    });

    if let Err(payload) = panic_payload {
        std::panic::resume_unwind(payload);
    }
}

#[test]
fn config_defaults_and_builders_work() {
    let cfg = PostgresTimeseriesConfig::new("public.timeseries");
    assert_eq!(cfg.table_name, "public.timeseries");
    assert_eq!(cfg.chunk_size, DEFAULT_POSTGRES_CHUNK_SIZE);
    assert_eq!(cfg.max_chunk_bytes, DEFAULT_POSTGRES_MAX_CHUNK_BYTES);
    assert!(!cfg.allow_empty_overwrite);

    let updated = cfg
        .with_chunk_size(64)
        .with_max_chunk_bytes(1024 * 1024)
        .with_allow_empty_overwrite(true);
    assert_eq!(updated.chunk_size, 64);
    assert_eq!(updated.max_chunk_bytes, 1024 * 1024);
    assert!(updated.allow_empty_overwrite);
}

type DictMetaSnapshot = (
    BTreeMap<String, u64>,
    BTreeMap<u64, String>,
    Vec<(u32, u64)>,
);

fn inspect_meta_dictionary(store: &LmdbTimeseriesStore) -> DictMetaSnapshot {
    let env = store.env();
    let rtxn = env.read_txn().expect("meta read txn");
    let meta_db = env
        .open_database::<Bytes, Bytes>(&rtxn, Some(META_DB_NAME))
        .expect("open meta db")
        .expect("meta db exists");
    let mut s2i = BTreeMap::new();
    let mut i2s = BTreeMap::new();
    let mut ni2 = Vec::new();
    for entry in meta_db.iter(&rtxn).expect("iter meta db") {
        let (k, v) = entry.expect("meta entry");
        if k.starts_with(S2I_PREFIX) {
            let key = std::str::from_utf8(&k[8..]).expect("utf8 s2i key");
            let id = u64::from_be_bytes(v.try_into().expect("8-byte s2i value"));
            assert!(s2i.insert(key.to_string(), id).is_none());
        } else if k.starts_with(I2S_PREFIX) {
            let id = u64::from_be_bytes(k[8..16].try_into().expect("8-byte i2s id"));
            let key = std::str::from_utf8(v).expect("utf8 i2s value");
            assert!(i2s.insert(id, key.to_string()).is_none());
        } else if k.starts_with(NI2_PREFIX) {
            let db_id = u32::from_be_bytes(k[4..8].try_into().expect("4-byte db_id"));
            let next_id = u64::from_le_bytes(v.try_into().expect("8-byte ni2 value"));
            ni2.push((db_id, next_id));
        }
    }
    (s2i, i2s, ni2)
}

#[test]
fn boundary_series_keys_and_dict_meta_roundtrip_without_postgres() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = open_test_store(&dir, DurabilityMode::NoSync);

    assert_eq!(MAX_SERIES_KEY_BYTES, 503);
    let key_503_ascii = "s".repeat(MAX_SERIES_KEY_BYTES);
    let key_503_utf8 = format!("{}z", "é".repeat(251));
    assert_eq!(key_503_utf8.len(), MAX_SERIES_KEY_BYTES);
    let key_504 = "s".repeat(MAX_SERIES_KEY_BYTES + 1);

    let payload = vec![
        (0_u64, b"zero".to_vec()),
        (i64::MAX as u64, b"max".to_vec()),
    ];
    for key in [
        key_503_ascii.as_str(),
        key_503_utf8.as_str(),
        "  padded  ",
        "padded",
    ] {
        let refs: Vec<(u64, &[u8])> = payload.iter().map(|(t, p)| (*t, p.as_slice())).collect();
        store.replace_history(key, refs).expect("replace_history");
    }

    for bad in ["", "\0", "has\0nul", key_504.as_str()] {
        assert!(matches!(
            store.upsert_sample(bad, 1, b"nope", |_| Ok(())),
            Err(LmdbError::Validation(_))
        ));
        assert!(matches!(
            store.load_from(bad, 0),
            Err(LmdbError::Validation(_))
        ));
    }

    // Overflow timestamps are valid u64 inside LMDB and must survive round-trip.
    let ovf_rows = [
        (0_u64, b"z".as_slice()),
        (i64::MAX as u64, b"i64max".as_slice()),
        ((i64::MAX as u64) + 1, b"i64max+1".as_slice()),
        (u64::MAX, b"u64max".as_slice()),
    ];
    store
        .replace_history("extreme:ts", ovf_rows)
        .expect("insert extreme timestamps");

    store.prepare_for_closing().wait();
    let reopened = open_test_store(&dir, DurabilityMode::Sync);
    assert_eq!(
        reopened.load_from(&key_503_ascii, 0).expect("ascii"),
        payload
    );
    assert_eq!(reopened.load_from(&key_503_utf8, 0).expect("utf8"), payload);
    assert_eq!(
        reopened.load_from("  padded  ", 0).expect("padded"),
        payload
    );
    assert_eq!(reopened.load_from("padded", 0).expect("trimmed"), payload);
    assert_eq!(
        reopened.max_timestamp("extreme:ts").expect("max_ts"),
        Some(u64::MAX)
    );
    assert_eq!(
        reopened.load_from("extreme:ts", 0).expect("extreme"),
        ovf_rows
            .iter()
            .map(|(t, p)| (*t, p.to_vec()))
            .collect::<Vec<_>>()
    );

    let (s2i, i2s, ni2) = inspect_meta_dictionary(&reopened);
    assert_eq!(s2i.len(), 5);
    assert_eq!(i2s.len(), 5);
    assert_eq!(ni2.len(), 1);
    assert_eq!(ni2[0].1, 6);
    assert_ne!(s2i.get("  padded  "), s2i.get("padded"));
    for (k, &id) in &s2i {
        assert_eq!(i2s.get(&id).map(String::as_str), Some(k.as_str()));
    }
}

#[test]
fn zero_ghost_series_on_empty_reads_and_invalid_keys_without_postgres() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = open_test_store(&dir, DurabilityMode::NoSync);

    for i in 0..50 {
        let key = format!("unseen_pg_it_{i:02}");
        assert!(store.load_from(&key, 0).expect("load_from").is_empty());
        assert!(
            store
                .load_from_with_limit(&key, 0, 10)
                .expect("load_from_with_limit")
                .is_empty()
        );
        assert_eq!(store.max_timestamp(&key).expect("max_timestamp"), None);
    }

    let (s2i, i2s, ni2) = inspect_meta_dictionary(&store);
    assert!(s2i.is_empty(), "unexpected s2i: {s2i:?}");
    assert!(i2s.is_empty(), "unexpected i2s: {i2s:?}");
    assert!(ni2.is_empty(), "unexpected ni2: {ni2:?}");
}

#[test]
fn live_roundtrip_preserves_mixed_case_and_whitespace_keys() {
    run_with_postgres("rt", |mut client, base_cfg| async move {
        let src_dir = tempfile::tempdir().expect("src tempdir");
        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let stream_dir = tempfile::tempdir().expect("stream tempdir");
        let src = open_test_store(&src_dir, DurabilityMode::NoSync);
        let dst = open_test_store(&dst_dir, DurabilityMode::Sync);
        let stream_dst = open_test_store(&stream_dir, DurabilityMode::Sync);

        let mixed_key = "tenant-a:device-42:TempC";
        let padded_key = "  padded-key  ";
        let trimmed_key = "padded-key";

        let mixed_samples: Vec<(u64, &[u8])> = vec![
            (1_000, b"alpha"),
            (2_000, b"beta"),
            (3_000, b"gamma"),
            (4_000, b"delta"),
            (5_000, b"epsilon"),
        ];
        let padded_samples: Vec<(u64, &[u8])> = vec![(10, b"ws-one"), (20, b"ws-two")];
        let trimmed_samples: Vec<(u64, &[u8])> = vec![(99, b"trimmed-only")];

        src.upsert_batch_refs(mixed_key, &mixed_samples, |_, _, _| Ok(()))
            .expect("insert mixed");
        src.upsert_batch_refs(padded_key, &padded_samples, |_, _, _| Ok(()))
            .expect("insert padded");
        src.upsert_batch_refs(trimmed_key, &trimmed_samples, |_, _, _| Ok(()))
            .expect("insert trimmed");

        let cfg = base_cfg.with_chunk_size(2);

        assert_eq!(
            sync_series_to_postgres(&src, &mut client, mixed_key, &cfg)
                .await
                .expect("sync mixed"),
            mixed_samples.len()
        );
        assert_eq!(
            sync_series_to_postgres(&src, &mut client, padded_key, &cfg)
                .await
                .expect("sync padded"),
            padded_samples.len()
        );
        assert_eq!(
            sync_series_to_postgres(&src, &mut client, trimmed_key, &cfg)
                .await
                .expect("sync trimmed"),
            trimmed_samples.len()
        );

        let restored_mixed = restore_series_from_postgres(&dst, &client, mixed_key, &cfg)
            .await
            .expect("restore mixed");
        assert_eq!(restored_mixed, mixed_samples.len());
        let expected_mixed: Vec<(u64, Vec<u8>)> = mixed_samples
            .iter()
            .map(|(ts, bytes)| (*ts, bytes.to_vec()))
            .collect();
        assert_eq!(
            dst.load_from(mixed_key, 0).expect("load dst"),
            expected_mixed
        );

        let restored_padded = restore_series_from_postgres(&dst, &client, padded_key, &cfg)
            .await
            .expect("restore padded");
        assert_eq!(restored_padded, padded_samples.len());
        let expected_padded: Vec<(u64, Vec<u8>)> = padded_samples
            .iter()
            .map(|(ts, bytes)| (*ts, bytes.to_vec()))
            .collect();
        assert_eq!(
            dst.load_from(padded_key, 0).expect("load padded dst"),
            expected_padded
        );
        let expected_trimmed: Vec<(u64, Vec<u8>)> = trimmed_samples
            .iter()
            .map(|(ts, bytes)| (*ts, bytes.to_vec()))
            .collect();
        assert_eq!(
            restore_series_from_postgres(&dst, &client, trimmed_key, &cfg)
                .await
                .expect("restore trimmed"),
            trimmed_samples.len()
        );
        assert_eq!(
            dst.load_from(trimmed_key, 0).expect("load trimmed dst"),
            expected_trimmed
        );

        let streamed_mixed =
            restore_series_from_postgres_streaming(&stream_dst, &mut client, mixed_key, &cfg)
                .await
                .expect("streaming restore mixed");
        assert_eq!(streamed_mixed, mixed_samples.len());
        assert_eq!(
            stream_dst.load_from(mixed_key, 0).expect("load streamed"),
            expected_mixed
        );

        let streamed_padded =
            restore_series_from_postgres_streaming(&stream_dst, &mut client, padded_key, &cfg)
                .await
                .expect("streaming restore padded");
        assert_eq!(streamed_padded, padded_samples.len());
        assert_eq!(
            stream_dst
                .load_from(padded_key, 0)
                .expect("load streamed padded"),
            expected_padded
        );
    });
}

#[test]
fn live_max_chunk_bytes_splits_chunks_and_handles_oversized_row() {
    run_with_postgres("chunk", |mut client, base_cfg| async move {
        let src_dir = tempfile::tempdir().expect("src tempdir");
        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let src = open_test_store(&src_dir, DurabilityMode::NoSync);
        let dst = open_test_store(&dst_dir, DurabilityMode::NoSync);

        let key = "tenant-b:blobs";
        let mut expected = Vec::new();
        for idx in 0_u8..5 {
            let payload = vec![idx + 1; 1024];
            src.upsert_sample(key, u64::from(idx) * 100, payload.as_slice(), |_| Ok(()))
                .expect("insert 1 KiB sample");
            expected.push((u64::from(idx) * 100, payload));
        }
        // Single row larger than max_chunk_bytes must still sync in its own 1-row chunk.
        let oversized = vec![0xAB_u8; 3000];
        src.upsert_sample(key, 9_000, oversized.as_slice(), |_| Ok(()))
            .expect("insert oversized sample");
        expected.push((9_000, oversized));

        let cfg = base_cfg.with_chunk_size(100).with_max_chunk_bytes(2048);
        assert_eq!(
            sync_series_to_postgres(&src, &mut client, key, &cfg)
                .await
                .expect("sync byte-split chunks"),
            expected.len()
        );
        let stream_dst_dir = tempfile::tempdir().expect("stream dst tempdir");
        let stream_dst = open_test_store(&stream_dst_dir, DurabilityMode::NoSync);
        assert_eq!(
            restore_series_from_postgres(&dst, &client, key, &cfg)
                .await
                .expect("restore"),
            expected.len()
        );
        assert_eq!(dst.load_from(key, 0).expect("load dst"), expected);
        assert_eq!(
            restore_series_from_postgres_streaming(&stream_dst, &mut client, key, &cfg)
                .await
                .expect("streaming restore"),
            expected.len()
        );
        assert_eq!(
            stream_dst.load_from(key, 0).expect("load stream dst"),
            expected
        );
    });
}

#[test]
fn live_empty_local_store_overwrite_protection() {
    run_with_postgres("empty", |mut client, base_cfg| async move {
        let populated_dir = tempfile::tempdir().expect("populated tempdir");
        let empty_dir = tempfile::tempdir().expect("empty tempdir");
        let populated = open_test_store(&populated_dir, DurabilityMode::NoSync);
        let empty = open_test_store(&empty_dir, DurabilityMode::NoSync);

        let key = "guard:series";
        populated
            .upsert_batch_refs(key, &[(10, b"keep-1"), (20, b"keep-2")], |_, _, _| Ok(()))
            .expect("seed local");
        assert_eq!(
            sync_series_to_postgres(&populated, &mut client, key, &base_cfg)
                .await
                .expect("seed postgres"),
            2
        );

        let err = sync_series_to_postgres(&empty, &mut client, key, &base_cfg)
            .await
            .expect_err("must refuse empty overwrite");
        assert!(matches!(err, LmdbError::Validation(_)));

        let verify_dir = tempfile::tempdir().expect("verify tempdir");
        let verify = open_test_store(&verify_dir, DurabilityMode::NoSync);
        assert_eq!(
            restore_series_from_postgres(&verify, &client, key, &base_cfg)
                .await
                .expect("remote rows intact"),
            2
        );

        let allow_cfg = base_cfg.clone().with_allow_empty_overwrite(true);
        assert_eq!(
            sync_series_to_postgres(&empty, &mut client, key, &allow_cfg)
                .await
                .expect("allowed empty overwrite"),
            0
        );

        // Remote is now empty; syncing empty without allow_empty_overwrite succeeds with Ok(0).
        assert_eq!(
            sync_series_to_postgres(&empty, &mut client, key, &base_cfg)
                .await
                .expect("empty to empty is ok"),
            0
        );

        let expected_local = vec![(10, b"keep-1".to_vec()), (20, b"keep-2".to_vec())];

        // Restore from empty remote with allow_empty_overwrite = false refuses and preserves local rows.
        let err = restore_series_from_postgres(&populated, &client, key, &base_cfg)
            .await
            .expect_err("non-streaming restore empty must refuse without allow_empty_overwrite");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(
            populated.load_from(key, 0).expect("load intact"),
            expected_local
        );

        let err = restore_series_from_postgres_streaming(&populated, &mut client, key, &base_cfg)
            .await
            .expect_err("streaming restore empty must refuse without allow_empty_overwrite");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(
            populated.load_from(key, 0).expect("load intact"),
            expected_local
        );

        // Non-streaming restore from empty remote with allow_empty_overwrite = true clears local store.
        assert_eq!(
            restore_series_from_postgres(&populated, &client, key, &allow_cfg)
                .await
                .expect("non-streaming restore empty allowed"),
            0
        );
        assert!(
            populated
                .load_from(key, 0)
                .expect("load cleared")
                .is_empty()
        );

        // Re-seed and verify streaming restore from empty remote with allow_empty_overwrite = true clears local store.
        populated
            .upsert_batch_refs(key, &[(10, b"keep-1"), (20, b"keep-2")], |_, _, _| Ok(()))
            .expect("re-seed local");
        assert_eq!(
            restore_series_from_postgres_streaming(&populated, &mut client, key, &allow_cfg)
                .await
                .expect("streaming restore empty allowed"),
            0
        );
        assert!(
            populated
                .load_from(key, 0)
                .expect("load cleared")
                .is_empty()
        );
    });
}

#[test]
fn live_overflow_timestamp_rejected_before_delete() {
    run_with_postgres("ovf", |mut client, base_cfg| async move {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_test_store(&dir, DurabilityMode::NoSync);
        let key = "overflow:series";

        store
            .upsert_batch_refs(key, &[(10, b"safe-1"), (20, b"safe-2")], |_, _, _| Ok(()))
            .expect("seed valid rows");
        assert_eq!(
            sync_series_to_postgres(&store, &mut client, key, &base_cfg)
                .await
                .expect("initial sync"),
            2
        );

        store
            .upsert_sample(key, u64::MAX, b"boom", |_| Ok(()))
            .expect("insert u64::MAX");

        let err = sync_series_to_postgres(&store, &mut client, key, &base_cfg)
            .await
            .expect_err("must reject u64::MAX before delete");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert!(err.to_string().contains("overflow"));

        let verify_dir = tempfile::tempdir().expect("verify tempdir");
        let verify = open_test_store(&verify_dir, DurabilityMode::NoSync);
        assert_eq!(
            restore_series_from_postgres(&verify, &client, key, &base_cfg)
                .await
                .expect("restore intact rows"),
            2
        );
        assert_eq!(
            verify.load_from(key, 0).expect("load intact"),
            vec![(10, b"safe-1".to_vec()), (20, b"safe-2".to_vec())]
        );
    });
}

#[test]
fn live_validation_rejects_zero_chunk_limits_and_negative_timestamps() {
    run_with_postgres("val", |mut client, base_cfg| async move {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_test_store(&dir, DurabilityMode::NoSync);
        let key = "bad:rows";
        store
            .upsert_sample(key, 42, b"keep-local", |_| Ok(()))
            .expect("seed local");

        let zero_chunk = base_cfg.clone().with_chunk_size(0);
        assert!(matches!(
            sync_series_to_postgres(&store, &mut client, key, &zero_chunk).await,
            Err(LmdbError::Validation(_))
        ));

        let zero_bytes = base_cfg.clone().with_max_chunk_bytes(0);
        assert!(matches!(
            sync_series_to_postgres(&store, &mut client, key, &zero_bytes).await,
            Err(LmdbError::Validation(_))
        ));

        let oversized_bytes = base_cfg
            .clone()
            .with_max_chunk_bytes(MAX_POSTGRES_CHUNK_BYTES + 1);
        assert!(matches!(
            sync_series_to_postgres(&store, &mut client, key, &oversized_bytes).await,
            Err(LmdbError::Validation(_))
        ));

        let insert_sql = format!(
            "INSERT INTO \"{}\" (series_key, timestamp_ms, payload) VALUES ($1, $2, $3)",
            base_cfg.table_name
        );
        let neg_ts: i64 = -1;
        let payload: &[u8] = b"bad";
        client
            .execute(insert_sql.as_str(), &[&key, &neg_ts, &payload])
            .await
            .expect("insert negative timestamp");

        assert!(matches!(
            restore_series_from_postgres(&store, &client, key, &base_cfg).await,
            Err(LmdbError::Validation(_))
        ));
        assert!(matches!(
            restore_series_from_postgres_streaming(&store, &mut client, key, &base_cfg).await,
            Err(LmdbError::Validation(_))
        ));
        assert_eq!(
            store.load_from(key, 0).expect("local untouched"),
            vec![(42, b"keep-local".to_vec())]
        );
    });
}

#[test]
fn live_streaming_restore_rolls_back_mid_stream_batch2_failure() {
    run_with_postgres("midrb", |mut client, base_cfg| async move {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_test_store(&dir, DurabilityMode::NoSync);
        let key = "rollback:batch2";
        let expected_local = vec![(5, b"orig-1".to_vec()), (15, b"orig-2".to_vec())];
        store
            .upsert_batch_refs(key, &[(5, b"orig-1"), (15, b"orig-2")], |_, _, _| Ok(()))
            .expect("seed local");

        let alter_sql = format!(
            "ALTER TABLE \"{}\" ALTER COLUMN payload DROP NOT NULL",
            base_cfg.table_name
        );
        client
            .execute(alter_sql.as_str(), &[])
            .await
            .expect("alter");

        let insert_sql = format!(
            "INSERT INTO \"{}\" (series_key, timestamp_ms, payload) VALUES ($1, $2, $3)",
            base_cfg.table_name
        );
        // Batch 1 (chunk_size = 2) decodes cleanly and enters the uncommitted RwTxn.
        // Batch 2 fails decoding on NULL payload, so the entire RwTxn must roll back.
        let p1: Option<&[u8]> = Some(b"ok-1");
        let p2: Option<&[u8]> = Some(b"ok-2");
        let p3: Option<&[u8]> = None;
        client
            .execute(insert_sql.as_str(), &[&key, &10_i64, &p1])
            .await
            .expect("insert 10");
        client
            .execute(insert_sql.as_str(), &[&key, &20_i64, &p2])
            .await
            .expect("insert 20");
        client
            .execute(insert_sql.as_str(), &[&key, &30_i64, &p3])
            .await
            .expect("insert 30 NULL");

        let cfg = base_cfg.clone().with_chunk_size(2);
        let err = restore_series_from_postgres_streaming(&store, &mut client, key, &cfg)
            .await
            .expect_err("batch-2 decode error must fail streaming restore");
        assert!(matches!(err, LmdbError::Postgres { .. }));
        assert_eq!(
            store.load_from(key, 0).expect("local rows untouched"),
            expected_local
        );

        // Negative timestamp row also fails cleanly without touching local history.
        let neg_payload: Option<&[u8]> = Some(b"bad");
        client
            .execute(insert_sql.as_str(), &[&key, &(-1_i64), &neg_payload])
            .await
            .expect("insert -1");
        let err = restore_series_from_postgres_streaming(&store, &mut client, key, &cfg)
            .await
            .expect_err("negative timestamp must fail streaming restore");
        assert!(matches!(err, LmdbError::Validation(_)));
        assert_eq!(
            store.load_from(key, 0).expect("local rows untouched"),
            expected_local
        );
    });
}

#[test]
fn live_qualified_and_unqualified_table_roundtrip_and_advisory_lock() {
    run_with_postgres("qual", |mut client, base_cfg| async move {
        let src_dir = tempfile::tempdir().expect("src tempdir");
        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let stream_dir = tempfile::tempdir().expect("stream tempdir");
        let src = open_test_store(&src_dir, DurabilityMode::NoSync);
        let dst = open_test_store(&dst_dir, DurabilityMode::NoSync);
        let stream_dst = open_test_store(&stream_dir, DurabilityMode::NoSync);

        let key = "lock:series";
        let expected = vec![(100, b"one".to_vec()), (200, b"two".to_vec())];
        src.upsert_batch_refs(key, &[(100, b"one"), (200, b"two")], |_, _, _| Ok(()))
            .expect("seed src");

        let unqualified_quoted = format!("\"{}\"", base_cfg.table_name);
        let qualified_quoted = format!("\"public\".\"{}\"", base_cfg.table_name);
        let lock_sql =
            "SELECT hashtextextended(COALESCE(to_regclass($1)::oid::text, $1) || ':' || $2, 0)";
        let lock_unqual: i64 = client
            .query_one(lock_sql, &[&unqualified_quoted, &key])
            .await
            .expect("unqualified lock hash")
            .get(0);
        let lock_qual: i64 = client
            .query_one(lock_sql, &[&qualified_quoted, &key])
            .await
            .expect("qualified lock hash")
            .get(0);
        assert_eq!(lock_unqual, lock_qual);

        let qualified_cfg =
            PostgresTimeseriesConfig::new(format!("public.{}", base_cfg.table_name))
                .with_chunk_size(1);

        assert_eq!(
            sync_series_to_postgres(&src, &mut client, key, &base_cfg)
                .await
                .expect("sync unqualified"),
            2
        );
        assert_eq!(
            restore_series_from_postgres(&dst, &client, key, &qualified_cfg)
                .await
                .expect("restore qualified"),
            2
        );
        assert_eq!(dst.load_from(key, 0).expect("load dst"), expected);

        assert_eq!(
            sync_series_to_postgres(&src, &mut client, key, &qualified_cfg)
                .await
                .expect("sync qualified"),
            2
        );
        assert_eq!(
            restore_series_from_postgres_streaming(&stream_dst, &mut client, key, &base_cfg)
                .await
                .expect("streaming restore unqualified"),
            2
        );
        assert_eq!(
            stream_dst.load_from(key, 0).expect("load stream_dst"),
            expected
        );
    });
}

#[test]
fn live_concurrent_advisory_lock_serializes_sync() {
    run_with_postgres_url("lockser", |mut client_a, base_cfg, db_url| async move {
        let (mut client_b, conn_b) =
            tokio_postgres::connect(db_url.as_str(), tokio_postgres::NoTls)
                .await
                .expect("connect second client");
        let conn_b_task = tokio::spawn(async move {
            let _ = conn_b.await;
        });

        let dir = tempfile::tempdir().expect("tempdir");
        let store = open_test_store(&dir, DurabilityMode::NoSync);
        let key = "lock:concurrent";
        store
            .upsert_batch_refs(key, &[(1, b"a"), (2, b"b")], |_, _, _| Ok(()))
            .expect("seed local");

        let unqualified_quoted = format!("\"{}\"", base_cfg.table_name);
        let tx_a = client_a.transaction().await.expect("begin tx_a");
        tx_a.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(COALESCE(to_regclass($1)::oid::text, $1) || ':' || $2, 0))",
            &[&unqualified_quoted, &key],
        )
        .await
        .expect("acquire advisory lock on tx_a");

        let qualified_cfg =
            PostgresTimeseriesConfig::new(format!("public.{}", base_cfg.table_name));
        let mut sync_task = tokio::spawn(async move {
            let count = sync_series_to_postgres(&store, &mut client_b, key, &qualified_cfg).await;
            (count, client_b)
        });

        // While client_a holds the canonical OID lock, client_b's qualified sync must block.
        let blocked = tokio::time::timeout(std::time::Duration::from_millis(200), &mut sync_task)
            .await
            .is_err();
        assert!(
            blocked,
            "qualified sync must block behind unqualified advisory lock"
        );

        // Releasing tx_a allows client_b to finish cleanly.
        tx_a.rollback().await.expect("rollback tx_a");
        let (sync_res, client_b) = sync_task.await.expect("join sync task");
        assert_eq!(sync_res.expect("sync succeeds after unlock"), 2);

        drop(client_b);
        let _ = conn_b_task.await;
    });
}

#[test]
fn live_circular_rotation_and_mixed_case_table_roundtrip() {
    run_with_postgres("MyMixedCaseTable", |mut client, base_cfg| async move {
        let src_dir = tempfile::tempdir().expect("src tempdir");
        let dst_dir = tempfile::tempdir().expect("dst tempdir");
        let stream_dir = tempfile::tempdir().expect("stream tempdir");
        let src = open_test_store(&src_dir, DurabilityMode::NoSync);
        let policy = RotationPolicy::Circular { max_count: 3 };
        let dst = open_test_store_with_policy(&dst_dir, policy, DurabilityMode::Sync);
        let stream_dst = open_test_store_with_policy(&stream_dir, policy, DurabilityMode::Sync);

        let quoted_table = format!("\"{}\"", base_cfg.table_name);
        let lower_table = base_cfg.table_name.to_ascii_lowercase();
        let exact_exists: bool = client
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&quoted_table])
            .await
            .expect("check mixed-case table exists")
            .get(0);
        assert!(exact_exists, "quoted mixed-case table must exist");
        let lower_exists: bool = client
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&lower_table])
            .await
            .expect("check lowercased table absent")
            .get(0);
        assert!(
            !lower_exists,
            "lowercased unquoted table name must not match mixed-case table"
        );

        let key = "circular:mixed";
        let rows: Vec<(u64, &[u8])> = vec![
            (10, b"r1"),
            (20, b"r2"),
            (30, b"r3"),
            (40, b"r4"),
            (50, b"r5"),
            (60, b"r6"),
            (70, b"r7"),
        ];
        src.upsert_batch_refs(key, &rows, |_, _, _| Ok(()))
            .expect("seed src");

        let cfg = base_cfg.with_chunk_size(2);
        assert_eq!(
            sync_series_to_postgres(&src, &mut client, key, &cfg)
                .await
                .expect("sync to mixed-case table"),
            rows.len()
        );

        let expected_retained = vec![
            (50, b"r5".to_vec()),
            (60, b"r6".to_vec()),
            (70, b"r7".to_vec()),
        ];

        assert_eq!(
            restore_series_from_postgres(&dst, &client, key, &cfg)
                .await
                .expect("restore circular"),
            rows.len()
        );
        assert_eq!(dst.load_from(key, 0).expect("load dst"), expected_retained);

        assert_eq!(
            restore_series_from_postgres_streaming(&stream_dst, &mut client, key, &cfg)
                .await
                .expect("streaming restore circular"),
            rows.len()
        );
        assert_eq!(
            stream_dst.load_from(key, 0).expect("load stream_dst"),
            expected_retained
        );

        stream_dst.prepare_for_closing().wait();
        let reopened = open_test_store_with_policy(&stream_dir, policy, DurabilityMode::Sync);
        assert_eq!(
            reopened.load_from(key, 0).expect("load reopened"),
            expected_retained
        );
    });
}
