use std::time::Instant;

use shared_lmdb::{KeyEncoding, LmdbTimeseriesStore, RotationPolicy, StoreConfig};

fn payload(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn parse_count() -> u64 {
    std::env::args()
        .nth(1)
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(100_000)
}

fn run_benchmark(encoding: KeyEncoding, n: u64) {
    let max_count = usize::try_from(n)
        .ok()
        .and_then(|count| count.checked_add(8))
        .unwrap_or_else(|| panic!("benchmark count {n} overflows usize"));

    let dir = tempfile::Builder::new()
        .prefix("shared-lmdb-bench-")
        .tempdir()
        .expect("create temp dir");
    let cfg = StoreConfig::new("bench", RotationPolicy::Circular { max_count })
        .with_key_encoding(encoding);
    let store = LmdbTimeseriesStore::open(dir.path(), cfg, "bench-store").expect("open store");

    let rows = (0..n).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();
    let refs = rows
        .iter()
        .map(|(ts, raw)| (*ts, raw.as_slice()))
        .collect::<Vec<_>>();

    let t_batch_refs = Instant::now();
    store
        .upsert_batch_refs("BTCUSDT", refs.as_slice(), |_, _, _| Ok(()))
        .expect("batch refs");
    let d_batch_refs = t_batch_refs.elapsed();

    store
        .replace_history("BTCUSDT", std::iter::empty::<(u64, &[u8])>())
        .expect("clear");

    let t_single = Instant::now();
    for (ts, raw) in &rows {
        store
            .upsert_sample("BTCUSDT", *ts, raw.as_slice(), |_| Ok(()))
            .expect("single");
    }
    let d_single = t_single.elapsed();

    let loaded = store.load_from("BTCUSDT", 0).expect("load after single");
    let batch_refs_per_sec = if d_batch_refs.is_zero() {
        0.0
    } else {
        n as f64 / d_batch_refs.as_secs_f64()
    };
    let single_per_sec = if d_single.is_zero() {
        0.0
    } else {
        n as f64 / d_single.as_secs_f64()
    };

    println!(
        "encoding={encoding:?} n={n} batch_refs_ms={} single_ms={} batch_refs_per_sec={batch_refs_per_sec:.0} single_per_sec={single_per_sec:.0} loaded={}",
        d_batch_refs.as_millis(),
        d_single.as_millis(),
        loaded.len(),
    );
}

fn main() {
    let n = parse_count();
    for encoding in [KeyEncoding::AsciiPadded20, KeyEncoding::BinaryBe64] {
        run_benchmark(encoding, n);
    }
}
