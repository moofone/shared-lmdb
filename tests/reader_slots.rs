use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use shared_lmdb::{
    INTERNAL_RESERVED_DBS, LmdbMultiDbStore, LmdbTimeseriesStore, MultiDbStoreConfig,
    RotationPolicy, StoreConfig,
};

const CHILD_MODE_ENV: &str = "SHARED_LMDB_READER_SLOT_CHILD_MODE";
const CHILD_KIND_ENV: &str = "SHARED_LMDB_READER_SLOT_KIND";
const ROOT_ENV: &str = "SHARED_LMDB_READER_SLOT_ROOT";
const READY_ENV: &str = "SHARED_LMDB_READER_SLOT_READY";

const KIND_MULTI_DB: &str = "multi-db";
const KIND_MULTI_DB_READ_ONLY: &str = "multi-db-read-only";
const KIND_TIMESERIES: &str = "timeseries";

fn constrained_config() -> MultiDbStoreConfig {
    let mut config = MultiDbStoreConfig::new(["current"]);
    config.max_readers = 4;
    config
}

fn constrained_timeseries_config() -> StoreConfig {
    let mut config = StoreConfig::new("ts", RotationPolicy::Forever);
    config.max_readers = 4;
    config
}

fn child_command(root: &Path, mode: &str, kind: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().expect("current test executable"));
    command
        .args(["--exact", "reader_slot_child", "--nocapture"])
        .env(CHILD_MODE_ENV, mode)
        .env(CHILD_KIND_ENV, kind)
        .env(ROOT_ENV, root)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    command
}

fn wait_until_ready(child: &mut Child, marker: &Path) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !marker.exists() {
        if let Some(status) = child.try_wait().expect("poll reader child") {
            let stderr = child
                .stderr
                .take()
                .map(|mut stderr| {
                    let mut output = String::new();
                    std::io::Read::read_to_string(&mut stderr, &mut output)
                        .expect("read reader child stderr");
                    output
                })
                .unwrap_or_default();
            panic!("reader child exited before claiming its slot: {status}: {stderr}");
        }
        assert!(
            Instant::now() < deadline,
            "reader child did not become ready"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn reader_slot_child() {
    let Ok(mode) = std::env::var(CHILD_MODE_ENV) else {
        return;
    };
    let kind = std::env::var(CHILD_KIND_ENV).unwrap_or_else(|_| KIND_MULTI_DB.to_string());
    let root = PathBuf::from(std::env::var_os(ROOT_ENV).expect("reader child root"));
    if mode == "verify-open" {
        match kind.as_str() {
            KIND_MULTI_DB => {
                let store =
                    LmdbMultiDbStore::open(&root, constrained_config(), "reader-slot-verifier")
                        .expect("open multi-db store after killed readers");
                store
                    .read("current", b"authority")
                    .expect("read after killed readers");
            }
            KIND_MULTI_DB_READ_ONLY => {
                let store = LmdbMultiDbStore::open_existing_read_only(
                    &root,
                    constrained_config().with_on_disk_map_size(),
                    "reader-slot-ro-verifier",
                )
                .expect("open read-only multi-db store after killed readers");
                assert_eq!(
                    store
                        .read("current", b"authority")
                        .expect("read-only read after killed readers"),
                    Some(b"ok".to_vec())
                );
            }
            KIND_TIMESERIES => {
                let store = LmdbTimeseriesStore::open(
                    &root,
                    constrained_timeseries_config(),
                    "reader-slot-ts-verifier",
                )
                .expect("open timeseries store after killed readers");
                let rows = store
                    .load_from("BTCUSDT", 0)
                    .expect("load timeseries after killed readers");
                assert_eq!(rows, vec![(1_u64, b"seeded".to_vec())]);
            }
            other => panic!("unexpected reader slot child kind: {other}"),
        }
        return;
    }
    assert_eq!(mode, "hold-read");

    let (map_size_bytes, max_dbs, max_readers) = match kind.as_str() {
        KIND_MULTI_DB | KIND_MULTI_DB_READ_ONLY => {
            let config = constrained_config();
            (
                config.map_size_bytes,
                config.max_dbs.saturating_add(INTERNAL_RESERVED_DBS),
                config.max_readers,
            )
        }
        KIND_TIMESERIES => {
            let config = constrained_timeseries_config();
            (
                config.map_size_bytes,
                config.max_dbs.saturating_add(INTERNAL_RESERVED_DBS),
                config.max_readers,
            )
        }
        other => panic!("unexpected reader slot child kind: {other}"),
    };

    // SAFETY: this fixture uses one dedicated temporary environment, and all
    // other handles are opened in separate processes as LMDB requires.
    let env = unsafe {
        let mut options = heed::EnvOpenOptions::new();
        options
            .map_size(map_size_bytes)
            .max_dbs(max_dbs)
            .max_readers(max_readers);
        options.flags(heed::EnvFlags::NO_SYNC);
        options.open(&root)
    }
    .expect("open raw reader environment");
    let _read_transaction = env.read_txn().expect("claim reader slot");
    let marker = PathBuf::from(std::env::var_os(READY_ENV).expect("reader child marker"));
    std::fs::write(marker, b"ready").expect("publish reader readiness");
    loop {
        std::thread::park();
    }
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn assert_reclaims_killed_readers(root: &Path, kind: &str) {
    // Hold all 4 reader slots simultaneously before killing any child so the
    // verifier proves `clear_stale_readers()` reclaims a completely full table
    // rather than reusing a single slot sequentially.
    let mut children = Vec::with_capacity(4);
    for slot in 0..4 {
        let marker = root.join(format!("reader-{kind}-{slot}.ready"));
        let mut command = child_command(root, "hold-read", kind);
        command.env(READY_ENV, &marker);
        let child = ChildGuard(command.spawn().expect("spawn reader child"));
        children.push((child, marker));
    }
    for (child, marker) in &mut children {
        wait_until_ready(&mut child.0, marker);
    }
    for (mut child, _) in children {
        child.0.kill().expect("kill reader child");
        child.0.wait().expect("reap reader child");
    }

    let verified = child_command(root, "verify-open", kind)
        .output()
        .expect("run post-kill verifier");
    assert!(
        verified.status.success(),
        "{kind} store open did not reclaim killed readers: {}",
        String::from_utf8_lossy(&verified.stderr)
    );
}

#[test]
fn store_open_reclaims_reader_slots_left_by_killed_processes() {
    let root = tempfile::tempdir().expect("reader slot tempdir");
    let _keeper = LmdbMultiDbStore::open(root.path(), constrained_config(), "reader-slot-keeper")
        .expect("open reader slot keeper");

    assert_reclaims_killed_readers(root.path(), KIND_MULTI_DB);
}

#[test]
fn read_only_store_open_reclaims_reader_slots_left_by_killed_processes() {
    let root = tempfile::tempdir().expect("ro reader slot tempdir");
    let keeper = LmdbMultiDbStore::open(root.path(), constrained_config(), "ro-reader-slot-keeper")
        .expect("open reader slot keeper");
    keeper
        .write_transaction(|tx| tx.put("current", b"authority", b"ok"))
        .expect("seed authority");

    assert_reclaims_killed_readers(root.path(), KIND_MULTI_DB_READ_ONLY);
}

#[test]
fn timeseries_store_open_reclaims_reader_slots_left_by_killed_processes() {
    let root = tempfile::tempdir().expect("timeseries reader slot tempdir");
    let keeper = LmdbTimeseriesStore::open(
        root.path(),
        constrained_timeseries_config(),
        "reader-slot-ts-keeper",
    )
    .expect("open timeseries reader slot keeper");
    keeper
        .upsert_sample("BTCUSDT", 1, b"seeded", |_| Ok(()))
        .expect("seed timeseries row");

    assert_reclaims_killed_readers(root.path(), KIND_TIMESERIES);
}
