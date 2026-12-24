use std::time::Instant;

use shared_lmdb::{LmdbTimeseriesStore, RotationPolicy, StoreConfig};

fn payload(v: u64) -> Vec<u8> {
    v.to_le_bytes().to_vec()
}

fn print_usage(program: &str) {
    println!("Usage: {program} [COUNT]");
    println!("  COUNT   Number of samples to benchmark (positive integer, default: 100000)");
    println!("  -h, --help  Show this help message and exit");
}

fn parse_count() -> u64 {
    let mut args = std::env::args();
    let program = args
        .next()
        .unwrap_or_else(|| "lmdb_batch_bench".to_string());
    let Some(arg) = args.next() else {
        return 100_000;
    };
    if arg == "-h" || arg == "--help" {
        print_usage(&program);
        std::process::exit(0);
    }
    if let Some(extra) = args.next() {
        eprintln!("error: unexpected extra argument '{extra}'");
        print_usage(&program);
        std::process::exit(1);
    }
    match arg.parse::<u64>() {
        Ok(n) if n > 0 => n,
        Ok(_) => {
            eprintln!("error: sample count must be a positive integer, got '{arg}'");
            std::process::exit(1);
        }
        Err(err) => {
            eprintln!("error: invalid sample count '{arg}': {err}");
            std::process::exit(1);
        }
    }
}

fn run_benchmark(label: &str, series_key: &str, n: u64) {
    let max_count = usize::try_from(n)
        .ok()
        .and_then(|count| count.checked_add(8))
        .unwrap_or_else(|| panic!("benchmark count {n} overflows usize"));

    let dir = tempfile::Builder::new()
        .prefix("shared-lmdb-bench-")
        .tempdir()
        .expect("create temp dir");
    let cfg = StoreConfig::new("bench", RotationPolicy::Circular { max_count });
    let durability = cfg.durability;
    let store = LmdbTimeseriesStore::open(dir.path(), cfg, "bench-store").expect("open store");

    let rows = (0..n).map(|ts| (ts, payload(ts))).collect::<Vec<_>>();
    let refs = rows
        .iter()
        .map(|(ts, raw)| (*ts, raw.as_slice()))
        .collect::<Vec<_>>();

    let t_batch_refs = Instant::now();
    store
        .upsert_batch_refs(series_key, refs.as_slice(), |_, _, _| Ok(()))
        .expect("batch refs");
    let d_batch_refs = t_batch_refs.elapsed();

    store
        .replace_history(series_key, std::iter::empty::<(u64, &[u8])>())
        .expect("clear");

    let t_single = Instant::now();
    for (ts, raw) in &rows {
        store
            .upsert_sample(series_key, *ts, raw.as_slice(), |_| Ok(()))
            .expect("single");
    }
    let d_single = t_single.elapsed();

    let loaded = store.load_from(series_key, 0).expect("load after single");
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
        "case={label} series_key_len={} durability={durability:?} n={n} batch_refs_ms={} single_ms={} batch_refs_per_sec={batch_refs_per_sec:.0} single_per_sec={single_per_sec:.0} loaded={}",
        series_key.len(),
        d_batch_refs.as_millis(),
        d_single.as_millis(),
        loaded.len(),
    );
}

fn main() {
    let n = parse_count();
    let cases = [
        ("short", "BTCUSDT"),
        (
            "long-tenant",
            "tenant-prod-01:cluster-east-4:device-9821:temperature-c",
        ),
    ];
    for (label, series_key) in cases {
        run_benchmark(label, series_key, n);
    }
}
