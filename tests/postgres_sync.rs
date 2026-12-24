#![cfg(feature = "postgres-sync")]

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};

use shared_lmdb::postgres_sync::{
    DEFAULT_POSTGRES_CHUNK_SIZE, DEFAULT_POSTGRES_MAX_CHUNK_BYTES, PostgresTimeseriesConfig,
    ensure_timeseries_schema, restore_series_from_postgres, restore_series_from_postgres_streaming,
    sync_series_to_postgres,
};
use shared_lmdb::{DurabilityMode, LmdbError, LmdbTimeseriesStore, RotationPolicy, StoreConfig};

static TABLE_NONCE: AtomicU64 = AtomicU64::new(1);

fn open_test_store(dir: &tempfile::TempDir, durability: DurabilityMode) -> LmdbTimeseriesStore {
    let mut cfg = StoreConfig::new("series", RotationPolicy::Forever).with_durability(durability);
    cfg.map_size_bytes = 64 * 1024 * 1024;
    LmdbTimeseriesStore::open(dir.path(), cfg, "pg_sync_test").expect("open test store")
}

fn run_with_postgres<F, Fut>(tag: &str, f: F)
where
    F: FnOnce(tokio_postgres::Client, PostgresTimeseriesConfig) -> Fut,
    Fut: Future<Output = ()>,
{
    let Ok(db_url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("skipping live postgres test '{tag}': TEST_DATABASE_URL not set");
        return;
    };
    if db_url.trim().is_empty() {
        eprintln!("skipping live postgres test '{tag}': TEST_DATABASE_URL is empty");
        return;
    }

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

    rt.block_on(async move {
        let (client, connection) = tokio_postgres::connect(db_url.as_str(), tokio_postgres::NoTls)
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

        f(client, config).await;

        // Reconnect solely for deterministic table cleanup because `f` owns the client.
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

        let _ = conn_task.await;
    });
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
        assert_eq!(
            restore_series_from_postgres(&dst, &client, key, &cfg)
                .await
                .expect("restore"),
            expected.len()
        );
        assert_eq!(dst.load_from(key, 0).expect("load dst"), expected);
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

        // Streaming restore from empty remote clears previously populated local store.
        assert_eq!(
            restore_series_from_postgres_streaming(&populated, &mut client, key, &base_cfg)
                .await
                .expect("streaming restore empty"),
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
