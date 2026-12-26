#![cfg(feature = "migrations")]

mod common;

use common::{
    encode_i2s_key as i2s_meta_key, encode_ni2_key as ni2_meta_key, encode_s2i_key as s2i_meta_key,
    encode_sample_key_16 as sample_key_16, encode_sc3_key as sc3_meta_key, encode_sm2_key,
    read_db_id,
};

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use shared_lmdb::migrations::{
    AuthError, Codec, CodecAad, CodecError, CutoverRecoveryOutcome, LossyConsentVerifier,
    ManifestAuthTag, ManifestAuthenticator, Migration, MigrationError, MigrationInput,
    MigrationOutSink, MigrationOutputRecord, MigrationRegistry, MigrationReport, MigrationRunner,
    ProgressEvent, ProgressSink, RunnerPolicies, compute_lossy_consent_hash,
    compute_source_fingerprint, recover_interrupted_migration, verify_migration_artifacts,
};
use shared_lmdb::{
    LmdbMultiDbStore, LmdbTimeseriesStore, MAX_SERIES_KEY_BYTES, META_DB_NAME, MultiDbStoreConfig,
    RotationPolicy, StoreConfig,
};

#[cfg(feature = "migrations-test")]
use proptest::prelude::*;

type SeenAad = (String, u64, Option<String>, u32, &'static str);
type SeedSeries<'a> = (&'a str, Vec<(u64, &'a [u8])>);

const TEST_AUTH_KEY: [u8; 32] = [42; 32];
const TEST_ADMIN_KEY: [u8; 32] = [99; 32];
const AUDIT_DB_NAME: &str = "__shared_lmdb_migration_audit";

struct TestPaths {
    dir: tempfile::TempDir,
    live: PathBuf,
    shadow: PathBuf,
    backup: PathBuf,
}

impl TestPaths {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.preupgrade");
        Self {
            dir,
            live,
            shadow,
            backup,
        }
    }

    fn journal(&self) -> PathBuf {
        self.dir.path().join(".live.migration.journal")
    }

    fn lock(&self) -> PathBuf {
        self.dir.path().join(".live.migration.lock")
    }
}

fn write_test_journal(
    paths: &TestPaths,
    prev_dir: Option<&Path>,
    manifest_hash: &str,
    extra: &str,
) -> PathBuf {
    let journal_path = paths.journal();
    let prev = prev_dir
        .map(|p| p.display().to_string())
        .unwrap_or_default();
    std::fs::write(
        &journal_path,
        format!(
            "version=1\nsource_dir={}\nshadow_dir={}\nbackup_dir={}\nprev_dir={prev}\nmanifest_hash={manifest_hash}\n{extra}",
            paths.live.display(),
            paths.shadow.display(),
            paths.backup.display(),
        ),
    )
    .expect("write journal");
    journal_path
}

fn open_store(root: &Path) -> LmdbTimeseriesStore {
    LmdbTimeseriesStore::open(
        root,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "migration-test-store",
    )
    .expect("open store")
}

fn open_store_with_map_size(root: &Path, map_size: usize) -> LmdbTimeseriesStore {
    let mut cfg = StoreConfig::new("ts", RotationPolicy::Forever);
    cfg.map_size_bytes = map_size;
    LmdbTimeseriesStore::open(root, cfg, "migration-test-store-sized").expect("open sized store")
}

fn run_policy() -> RunnerPolicies {
    RunnerPolicies {
        batch_size: 2,
        fsync_every_batch: true,
        allow_lossy: false,
        require_admin_signature_for_lossy: true,
        validate_with_dry_run_first: false,
        lossy_consent_tag: None,
        target_map_size: None,
        close_timeout: Duration::from_secs(30),
    }
}

#[allow(clippy::too_many_arguments)]
fn make_runner<'a>(
    registry: &'a MigrationRegistry,
    store: &'a LmdbTimeseriesStore,
    paths: &'a TestPaths,
    series_keys: &'a [&'a str],
    source_epoch: u32,
    target_epoch: u32,
    codec: &'a dyn Codec,
    auth: &'a dyn ManifestAuthenticator,
    policies: RunnerPolicies,
) -> MigrationRunner<'a> {
    MigrationRunner {
        registry,
        source_env: store.env(),
        shadow_dir: &paths.shadow,
        backup_dir: &paths.backup,
        series_keys,
        source_epoch,
        target_epoch,
        codec_in: codec,
        codec_out: codec,
        manifest_auth: auth,
        lossy_consent_verifier: None,
        progress: None,
        policies,
    }
}

#[allow(clippy::too_many_arguments)]
fn run_closing(
    registry: &MigrationRegistry,
    store: LmdbTimeseriesStore,
    paths: &TestPaths,
    series_keys: &[&str],
    source_epoch: u32,
    target_epoch: u32,
    codec: &dyn Codec,
    auth: &dyn ManifestAuthenticator,
    policies: RunnerPolicies,
) -> Result<MigrationReport, MigrationError> {
    MigrationRunner::run_closing_store(
        registry,
        store,
        &paths.shadow,
        &paths.backup,
        series_keys,
        source_epoch,
        target_epoch,
        codec,
        codec,
        auth,
        None,
        None,
        policies,
    )
}

#[allow(clippy::too_many_arguments)]
fn run_resumable_closing(
    registry: &MigrationRegistry,
    store: LmdbTimeseriesStore,
    paths: &TestPaths,
    series_keys: &[&str],
    source_epoch: u32,
    target_epoch: u32,
    codec_in: &dyn Codec,
    codec_out: &dyn Codec,
    auth: &dyn ManifestAuthenticator,
    policies: RunnerPolicies,
) -> Result<MigrationReport, MigrationError> {
    MigrationRunner::run_resumable_closing_store(
        registry,
        store,
        &paths.shadow,
        &paths.backup,
        series_keys,
        source_epoch,
        target_epoch,
        codec_in,
        codec_out,
        auth,
        None,
        None,
        policies,
    )
}

fn commit_runner_for_test(
    runner: MigrationRunner<'_>,
    store: LmdbTimeseriesStore,
) -> Result<MigrationReport, MigrationError> {
    #[cfg(not(windows))]
    {
        let _ = store;
        runner.run()
    }
    #[cfg(windows)]
    {
        MigrationRunner::run_closing_store(
            runner.registry,
            store,
            runner.shadow_dir,
            runner.backup_dir,
            runner.series_keys,
            runner.source_epoch,
            runner.target_epoch,
            runner.codec_in,
            runner.codec_out,
            runner.manifest_auth,
            runner.lossy_consent_verifier,
            runner.progress,
            runner.policies,
        )
    }
}

fn commit_resumable_runner_for_test(
    runner: MigrationRunner<'_>,
    store: LmdbTimeseriesStore,
) -> Result<MigrationReport, MigrationError> {
    #[cfg(not(windows))]
    {
        let _ = store;
        runner.run_resumable()
    }
    #[cfg(windows)]
    {
        MigrationRunner::run_resumable_closing_store(
            runner.registry,
            store,
            runner.shadow_dir,
            runner.backup_dir,
            runner.series_keys,
            runner.source_epoch,
            runner.target_epoch,
            runner.codec_in,
            runner.codec_out,
            runner.manifest_auth,
            runner.lossy_consent_verifier,
            runner.progress,
            runner.policies,
        )
    }
}

fn seed_and_commit_v1_to_v2(
    rows: &[SeedSeries<'_>],
) -> (TestPaths, AadRecordingCodec, TestManifestAuth) {
    let paths = TestPaths::new();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(&paths.live, rows, 1);
    let keys = rows.iter().map(|(k, _)| *k).collect::<Vec<_>>();
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    run_closing(
        &registry,
        store,
        &paths,
        &keys,
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .expect("commit v1->v2");
    (paths, codec, auth)
}

struct IdentityStep<const FROM: u32>;

impl<const FROM: u32> Migration for IdentityStep<FROM> {
    const FROM: u32 = FROM;
    const TO: u32 = FROM + 1;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push_same_key(input, input.plain.to_vec());
        Ok(())
    }
}

fn identity_registry(target_epoch: u32) -> MigrationRegistry {
    let mut reg = MigrationRegistry::new();
    if target_epoch >= 1 {
        reg = reg.add::<IdentityStep<0>>();
    }
    if target_epoch >= 2 {
        reg = reg.add::<IdentityStep<1>>();
    }
    if target_epoch >= 3 {
        reg = reg.add::<IdentityStep<2>>();
    }
    if target_epoch >= 4 {
        reg = reg.add::<IdentityStep<3>>();
    }
    if target_epoch >= 5 {
        reg = reg.add::<IdentityStep<4>>();
    }
    reg
}

/// Opens a fresh store at epoch 0, seeds `rows`, and if `epoch > 0`, promotes it
/// cleanly to `epoch` via real migrations so `sm2:` metadata matches `epoch`.
fn seed_store_at_epoch(root: &Path, series_keys: &[SeedSeries<'_>], epoch: u32) {
    let store = open_store(root);
    let keys = series_keys
        .iter()
        .map(|(k, rows)| {
            store.replace_history(k, rows.clone()).expect("seed");
            *k
        })
        .collect::<Vec<_>>();
    if epoch == 0 {
        return;
    }
    let parent = root.parent().expect("parent");
    let stem = root.file_name().expect("file_name").to_string_lossy();
    let shadow = parent.join(format!("{stem}.seed.shadow"));
    let backup = parent.join(format!("{stem}.seed.backup"));
    let registry = identity_registry(epoch);
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    MigrationRunner::run_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &keys,
        0,
        epoch,
        &codec,
        &codec,
        &auth,
        None,
        None,
        run_policy(),
    )
    .expect("promote seed store to starting epoch");
    if backup.exists() {
        std::fs::remove_dir_all(&backup).expect("remove seed backup");
    }
}

struct TestManifestAuth {
    key: [u8; 32],
}

impl TestManifestAuth {
    fn new(key: [u8; 32]) -> Self {
        Self { key }
    }
}

impl Default for TestManifestAuth {
    fn default() -> Self {
        Self::new(TEST_AUTH_KEY)
    }
}

impl ManifestAuthenticator for TestManifestAuth {
    fn sign_manifest(&self, manifest_hash: [u8; 32]) -> Result<ManifestAuthTag, AuthError> {
        Ok(ManifestAuthTag(
            blake3::keyed_hash(&self.key, &manifest_hash)
                .as_bytes()
                .to_vec(),
        ))
    }

    fn verify_manifest(
        &self,
        manifest_hash: [u8; 32],
        tag: &ManifestAuthTag,
    ) -> Result<(), AuthError> {
        if self.sign_manifest(manifest_hash)? == *tag {
            Ok(())
        } else {
            Err(AuthError::Message("manifest auth tag mismatch".to_string()))
        }
    }
}

struct TestAdminConsent {
    key: [u8; 32],
}

impl TestAdminConsent {
    fn sign(&self, consent_hash: [u8; 32]) -> ManifestAuthTag {
        ManifestAuthTag(
            blake3::keyed_hash(&self.key, &consent_hash)
                .as_bytes()
                .to_vec(),
        )
    }
}

impl Default for TestAdminConsent {
    fn default() -> Self {
        Self {
            key: TEST_ADMIN_KEY,
        }
    }
}

impl LossyConsentVerifier for TestAdminConsent {
    fn verify_lossy_consent(
        &self,
        consent_hash: [u8; 32],
        tag: &ManifestAuthTag,
    ) -> Result<(), AuthError> {
        if self.sign(consent_hash) == *tag {
            Ok(())
        } else {
            Err(AuthError::Message(
                "admin lossy consent tag mismatch".to_string(),
            ))
        }
    }
}

struct FailSignOnceAuth {
    inner: TestManifestAuth,
    should_fail: AtomicBool,
}

impl FailSignOnceAuth {
    fn new(should_fail: bool) -> Self {
        Self {
            inner: TestManifestAuth::default(),
            should_fail: AtomicBool::new(should_fail),
        }
    }
}

impl ManifestAuthenticator for FailSignOnceAuth {
    fn sign_manifest(&self, manifest_hash: [u8; 32]) -> Result<ManifestAuthTag, AuthError> {
        if self.should_fail.swap(false, Ordering::SeqCst) {
            return Err(AuthError::Message("injected sign failure".to_string()));
        }
        self.inner.sign_manifest(manifest_hash)
    }

    fn verify_manifest(
        &self,
        manifest_hash: [u8; 32],
        tag: &ManifestAuthTag,
    ) -> Result<(), AuthError> {
        self.inner.verify_manifest(manifest_hash, tag)
    }
}

#[derive(Default)]
struct AadRecordingCodec {
    seen: Mutex<Vec<SeenAad>>,
    fail_decode_prefix: Option<Vec<u8>>,
    fingerprint: Option<[u8; 32]>,
}

impl AadRecordingCodec {
    fn with_fail_decode(prefix: &[u8]) -> Self {
        Self {
            fail_decode_prefix: Some(prefix.to_vec()),
            ..Self::default()
        }
    }

    fn with_fingerprint(fp: [u8; 32]) -> Self {
        Self {
            fingerprint: Some(fp),
            ..Self::default()
        }
    }

    fn seen(&self) -> Vec<SeenAad> {
        self.seen.lock().expect("seen lock").clone()
    }
}

impl Codec for AadRecordingCodec {
    fn decode(&self, raw: &[u8], aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        self.seen.lock().expect("seen lock").push((
            aad.series_key.to_string(),
            aad.timestamp,
            aad.sub_db_name.map(str::to_string),
            aad.schema_epoch,
            "decode",
        ));
        if self
            .fail_decode_prefix
            .as_ref()
            .is_some_and(|prefix| raw.starts_with(prefix))
        {
            return Err(CodecError::Message("decode rejected".to_string()));
        }
        Ok(raw.to_vec())
    }

    fn encode(&self, plain: &[u8], aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        self.seen.lock().expect("seen lock").push((
            aad.series_key.to_string(),
            aad.timestamp,
            aad.sub_db_name.map(str::to_string),
            aad.schema_epoch,
            "encode",
        ));
        Ok(plain.to_vec())
    }

    fn key_fingerprint(&self) -> [u8; 32] {
        self.fingerprint.unwrap_or([7; 32])
    }
}

struct CorruptingEncodeCodec;

impl Codec for CorruptingEncodeCodec {
    fn decode(&self, raw: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        if raw.starts_with(b"corrupt") {
            return Err(CodecError::Message("corrupt payload rejected".to_string()));
        }
        Ok(raw.to_vec())
    }

    fn encode(&self, _plain: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        Ok(b"corrupt".to_vec())
    }

    fn key_fingerprint(&self) -> [u8; 32] {
        [7; 32]
    }
}

struct DifferentFingerprintCodec;

impl Codec for DifferentFingerprintCodec {
    fn decode(&self, raw: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        Ok(raw.to_vec())
    }

    fn encode(&self, plain: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        Ok(plain.to_vec())
    }

    fn key_fingerprint(&self) -> [u8; 32] {
        [8; 32]
    }
}

struct V1ToV2;

impl Migration for V1ToV2 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let mut migrated = b"v2:".to_vec();
        migrated.extend_from_slice(input.plain);
        out.push_same_key(input, migrated);
        Ok(())
    }

    fn validate_batch(out: &[MigrationOutputRecord]) -> Result<(), MigrationError> {
        if out.iter().all(|row| row.plain.starts_with(b"v2:")) {
            Ok(())
        } else {
            Err(MigrationError::Validation(
                "batch contains unversioned row".to_string(),
            ))
        }
    }
}

struct V1ToV2Alt;

impl Migration for V1ToV2Alt {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let mut migrated = b"alt:".to_vec();
        migrated.extend_from_slice(input.plain);
        out.push_same_key(input, migrated);
        Ok(())
    }
}

struct V2ToV3;

impl Migration for V2ToV3 {
    const FROM: u32 = 2;
    const TO: u32 = 3;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let mut migrated = input.plain.to_vec();
        migrated.extend_from_slice(b":v3");
        out.push_same_key(input, migrated);
        Ok(())
    }
}

struct LossyDrop;

impl Migration for LossyDrop {
    const FROM: u32 = 3;
    const TO: u32 = 4;
    const LOSSY: bool = true;

    fn migrate(
        _input: MigrationInput<'_>,
        _out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        Ok(())
    }
}

struct UndeclaredDrop;

impl Migration for UndeclaredDrop {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        if input.plain == b"drop-me" {
            return Ok(());
        }
        out.push_same_key(input, input.plain.to_vec());
        Ok(())
    }
}

struct MultiOutput;

impl Migration for MultiOutput {
    const FROM: u32 = 4;
    const TO: u32 = 5;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push_same_key(input, input.plain.to_vec());
        out.push(
            input.series_key,
            input.timestamp + 1_000,
            input.plain.to_vec(),
        );
        Ok(())
    }
}

struct FanOut1To2;

impl Migration for FanOut1To2 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push(input.series_key, input.timestamp, b"keep".to_vec());
        out.push(input.series_key, input.timestamp + 100, b"drop".to_vec());
        Ok(())
    }
}

struct DropSecond2To3;

impl Migration for DropSecond2To3 {
    const FROM: u32 = 2;
    const TO: u32 = 3;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        if input.plain != b"drop" {
            out.push_same_key(input, input.plain.to_vec());
        }
        Ok(())
    }
}

struct DuplicateOutput;

impl Migration for DuplicateOutput {
    const FROM: u32 = 5;
    const TO: u32 = 6;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push_same_key(input, input.plain.to_vec());
        out.push_same_key(input, input.plain.to_vec());
        Ok(())
    }
}

struct ExpandPayload;

impl Migration for ExpandPayload {
    const FROM: u32 = 0;
    const TO: u32 = 1;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push_same_key(input, vec![b'X'; 4096]);
        Ok(())
    }
}

static STEP1_VALIDATE_COUNT: AtomicUsize = AtomicUsize::new(0);
static STEP2_VALIDATE_COUNT: AtomicUsize = AtomicUsize::new(0);

struct CountingStep1;

impl Migration for CountingStep1 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let mut buf = b"s1:".to_vec();
        buf.extend_from_slice(input.plain);
        out.push_same_key(input, buf);
        Ok(())
    }

    fn validate_batch(out: &[MigrationOutputRecord]) -> Result<(), MigrationError> {
        STEP1_VALIDATE_COUNT.fetch_add(out.len(), Ordering::SeqCst);
        if out.iter().all(|r| r.plain.starts_with(b"s1:")) {
            Ok(())
        } else {
            Err(MigrationError::Validation("step1 missing s1:".to_string()))
        }
    }
}

struct CountingStep2;

impl Migration for CountingStep2 {
    const FROM: u32 = 2;
    const TO: u32 = 3;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let body = input
            .plain
            .strip_prefix(b"s1:")
            .ok_or_else(|| MigrationError::Validation("missing s1:".to_string()))?;
        let mut buf = b"s2:".to_vec();
        buf.extend_from_slice(body);
        out.push_same_key(input, buf);
        Ok(())
    }

    fn validate_batch(out: &[MigrationOutputRecord]) -> Result<(), MigrationError> {
        STEP2_VALIDATE_COUNT.fetch_add(out.len(), Ordering::SeqCst);
        if out.iter().all(|r| r.plain.starts_with(b"s2:")) {
            Ok(())
        } else {
            Err(MigrationError::Validation("step2 missing s2:".to_string()))
        }
    }
}

#[derive(Default)]
struct RecordingProgress {
    events: Mutex<Vec<String>>,
}

impl ProgressSink for RecordingProgress {
    fn on_event(&self, event: ProgressEvent<'_>) {
        let label = match event {
            ProgressEvent::Started { .. } => "started",
            ProgressEvent::BatchCommitted { .. } => "batch",
            ProgressEvent::Finished { .. } => "finished",
        };
        self.events
            .lock()
            .expect("progress lock")
            .push(label.to_string());
    }
}

fn open_raw_shadow(shadow: &Path) -> heed::Env<heed::WithoutTls> {
    unsafe {
        heed::EnvOpenOptions::new()
            .read_txn_without_tls()
            .max_dbs(16)
            .open(shadow)
            .expect("open shadow")
    }
}

fn tamper_checkpoint(shadow: &Path, patch: impl FnOnce(&mut Vec<u8>)) {
    let shadow_env = open_raw_shadow(shadow);
    let mut wtxn = shadow_env.write_txn().expect("wtxn");
    let audit_db = shadow_env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(AUDIT_DB_NAME))
        .expect("open audit")
        .expect("audit db");
    let mut cp = audit_db
        .get(&wtxn, b"checkpoint_v2")
        .expect("get cp")
        .expect("cp present")
        .to_vec();
    patch(&mut cp);
    audit_db
        .put(&mut wtxn, b"checkpoint_v2", cp.as_slice())
        .expect("put patched cp");
    wtxn.commit().expect("commit");
    shadow_env.prepare_for_closing().wait();
}

#[test]
fn registry_rejects_gaps_duplicates_backwards_and_lossy_without_policy() {
    let gap = MigrationRegistry::new().add::<V1ToV2>();
    assert!(
        gap.validate_chain(1, 3)
            .expect_err("gap")
            .to_string()
            .contains("missing migration step from epoch 2")
    );

    let duplicate = MigrationRegistry::new().add::<V1ToV2>().add::<V1ToV2>();
    assert!(
        duplicate
            .validate_chain(1, 2)
            .expect_err("duplicate")
            .to_string()
            .contains("duplicate migration step 1->2")
    );

    assert!(
        MigrationRegistry::new()
            .validate_chain(2, 1)
            .expect_err("backward")
            .to_string()
            .contains("target epoch 1 is lower")
    );

    let lossy = MigrationRegistry::new()
        .add::<V1ToV2>()
        .add::<V2ToV3>()
        .add::<LossyDrop>();
    assert!(
        lossy
            .validate_chain(1, 4)
            .expect_err("lossy")
            .to_string()
            .contains("lossy migration step 3->4")
    );
}

#[test]
fn exact_source_epoch_is_enforced_for_fresh_epoch_zero_store() {
    let paths = TestPaths::new();
    let store = open_store(&paths.live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err("epoch 0 store must reject source_epoch=1");
    assert!(err.to_string().contains("source schema epoch mismatch"));
}

#[test]
fn lossy_migration_requires_independent_admin_consent_verifier_and_v2_digest() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new()
        .add::<V1ToV2>()
        .add::<V2ToV3>()
        .add::<LossyDrop>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let admin = TestAdminConsent::default();

    let source_fp = compute_source_fingerprint(store.env()).expect("source fingerprint");
    let consent_hash = compute_lossy_consent_hash(
        1,
        4,
        "ts",
        &["auth"],
        source_fp,
        codec.key_fingerprint(),
        codec.key_fingerprint(),
    );
    let consent_tag = admin.sign(consent_hash);
    let runner_signed_tag = auth.sign_manifest(consent_hash).expect("runner sign");

    let rejected_cases = [
        ("missing_verifier", None, consent_tag.clone()),
        (
            "runner_signed",
            Some(&admin as &dyn LossyConsentVerifier),
            runner_signed_tag,
        ),
        (
            "invalid_tag",
            Some(&admin as &dyn LossyConsentVerifier),
            ManifestAuthTag(vec![0; 32]),
        ),
    ];
    for (label, verifier, tag) in rejected_cases {
        let mut runner = make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            4,
            &codec,
            &auth,
            RunnerPolicies {
                allow_lossy: true,
                require_admin_signature_for_lossy: true,
                lossy_consent_tag: Some(tag),
                ..run_policy()
            },
        );
        runner.lossy_consent_verifier = verifier;
        let err = runner.dry_run().expect_err(&format!("{label} must fail"));
        assert!(
            matches!(err, MigrationError::Auth { .. }),
            "{label}: {err:?}"
        );
    }

    let mut runner = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        4,
        &codec,
        &auth,
        RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag),
            ..run_policy()
        },
    );
    runner.lossy_consent_verifier = Some(&admin);
    let report = runner.dry_run().expect("lossy dry run with admin consent");
    assert_eq!(report.records_in, 1);
    assert_eq!(report.records_out, 0);
    assert!(report.manifest.lossy);
}

#[test]
fn multi_output_migration_writes_explicit_destinations() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        4,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<MultiOutput>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        4,
        5,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect("multi output migration");

    assert_eq!(
        open_store(&paths.shadow)
            .load_from("auth", 0)
            .expect("shadow auth"),
        vec![(1_u64, b"alice".to_vec()), (1001_u64, b"alice".to_vec())]
    );
}

#[test]
fn duplicate_output_destinations_are_rejected_before_overwrite() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        5,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<DuplicateOutput>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let err = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        5,
        6,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err("duplicate destination rejected");
    assert!(err.to_string().contains("duplicate destination"));
}

#[cfg(feature = "migrations-test")]
#[test]
fn fixture_harness_runs_consumer_style_epoch_corpus() {
    use shared_lmdb::migrations::test_harness::{MigrationFixtureSpec, run_fixture_corpus};

    let registry = MigrationRegistry::new().add::<IdentityStep<0>>();
    let codec = AadRecordingCodec::default();
    let report = run_fixture_corpus(MigrationFixtureSpec {
        registry: &registry,
        series_key: "auth",
        source_epoch: 0,
        target_epoch: 1,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        input_rows: vec![(1_u64, b"alice".to_vec()), (2, b"bob".to_vec())],
        expected_rows: vec![(1_u64, b"alice".to_vec()), (2, b"bob".to_vec())],
        policies: run_policy(),
    })
    .expect("fixture corpus");

    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);
}

#[test]
fn dry_run_migrates_selected_series_with_codec_aad_and_keeps_live_env_unchanged() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[
            (
                "auth",
                vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
            ),
            ("other", vec![(1_u64, b"untouched".as_slice())]),
        ],
        1,
    );
    let store = open_store(&paths.live);

    let registry = MigrationRegistry::new().add::<V1ToV2>().add::<V2ToV3>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let progress = RecordingProgress::default();
    let mut runner = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        3,
        &codec,
        &auth,
        run_policy(),
    );
    runner.progress = Some(&progress);
    let report = runner.dry_run().expect("dry run");

    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);
    assert!(!paths.backup.exists());
    assert_eq!(
        store.load_from("auth", 0).expect("live auth")[0].1,
        b"alice"
    );

    let shadow_store = open_store(&paths.shadow);
    let migrated = shadow_store.load_from("auth", 0).expect("shadow auth");
    assert_eq!(migrated[0].1, b"v2:alice:v3");
    assert_eq!(migrated[1].1, b"v2:bob:v3");
    assert!(
        shadow_store
            .load_from("other", 0)
            .expect("other")
            .is_empty()
    );

    let seen = codec.seen();
    assert!(seen.contains(&("auth".to_string(), 1, Some("ts".to_string()), 1, "decode")));
    assert!(seen.contains(&("auth".to_string(), 1, Some("ts".to_string()), 3, "encode")));
    assert!(
        progress
            .events
            .lock()
            .expect("progress lock")
            .contains(&"finished".to_string())
    );
}

#[test]
fn commit_promotes_shadow_keeps_backup_and_writes_manifest() {
    let (paths, _codec, _auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);

    assert_eq!(
        open_store(&paths.live)
            .load_from("auth", 0)
            .expect("live rows")[0]
            .1,
        b"v2:alice"
    );
    assert_eq!(
        open_store(&paths.backup)
            .load_from("auth", 0)
            .expect("backup rows")[0]
            .1,
        b"alice"
    );
    let manifest =
        std::fs::read_to_string(paths.live.join(".migration.manifest")).expect("manifest");
    for needle in [
        "source_epoch=1",
        "target_epoch=2",
        "records_in=1",
        "lossy=false",
        "auth_tag=",
    ] {
        assert!(manifest.contains(needle), "missing {needle}");
    }
    assert!(paths.live.join(".migration.manifest.history").exists());
    assert!(!paths.live.join(".in_progress").exists());
    assert!(!paths.journal().exists());
}

#[test]
fn commit_rejects_partial_series_selection_without_promoting_shadow() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[
            ("tenant_a", vec![(1_u64, b"alice".as_slice())]),
            ("tenant_b", vec![(1_u64, b"bob".as_slice())]),
        ],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let err = commit_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["tenant_a"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("partial commit rejected");

    assert!(
        err.to_string()
            .contains("commit migrations must include every source record")
    );
    assert!(!paths.backup.exists());
    assert_eq!(
        store.load_from("tenant_a", 0).expect("live tenant_a")[0].1,
        b"alice"
    );
    assert_eq!(
        store.load_from("tenant_b", 0).expect("live tenant_b")[0].1,
        b"bob"
    );
}

#[test]
fn committed_env_verification_checks_manifest_audit_counts_and_codec_key() {
    let (paths, codec, auth) = seed_and_commit_v1_to_v2(&[(
        "auth",
        vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
    )]);

    let live_store = open_store(&paths.live);
    let verified =
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify committed env");
    assert_eq!(verified.records_out, 2);
    assert_eq!(verified.manifest.source_epoch, 1);
    assert_eq!(verified.manifest.target_epoch, 2);
}

#[test]
fn committed_env_verification_rejects_manifest_tampering() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);

    let manifest_path = paths.live.join(".migration.manifest");
    let manifest = std::fs::read_to_string(&manifest_path).expect("manifest");
    std::fs::write(
        &manifest_path,
        manifest.replace("target_epoch=2", "target_epoch=3"),
    )
    .expect("tamper manifest");

    let live_store = open_store(&paths.live);
    let err =
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect_err("tamper must fail");
    assert!(err.to_string().contains("manifest hash mismatch"));
}

#[test]
fn committed_env_verification_rejects_codec_key_mismatch() {
    let (paths, _codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);

    let live_store = open_store(&paths.live);
    let err = verify_migration_artifacts(live_store.env(), &DifferentFingerprintCodec, &auth)
        .expect_err("wrong codec key must fail");
    assert!(err.to_string().contains("codec fingerprint mismatch"));
}

#[test]
fn committed_env_verification_rejects_manifest_auth_key_mismatch() {
    let (paths, codec, _auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);

    let live_store = open_store(&paths.live);
    let wrong_auth = TestManifestAuth::new([99; 32]);
    let err = verify_migration_artifacts(live_store.env(), &codec, &wrong_auth)
        .expect_err("wrong manifest auth key must fail");
    assert!(err.to_string().contains("manifest authentication failed"));
}

#[test]
fn committed_env_verification_rejects_leaked_sentinel() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    std::fs::write(paths.live.join(".in_progress"), "stale").expect("write sentinel");

    let live_store = open_store(&paths.live);
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("sentinel must fail");
    assert!(err.to_string().contains("sentinel is present"));
}

#[test]
fn verify_migration_artifacts_rejects_extra_unmanifested_rows_and_wrong_meta_epoch() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let live_store = open_store(&paths.live);
    live_store
        .replace_history("rogue", vec![(1_u64, b"evil".as_slice())])
        .expect("insert rogue");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("extra unmanifested row must fail verification");
    assert!(err.to_string().contains("total records_out mismatch"));
    drop(live_store);

    let (paths2, codec2, auth2) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let live2_store = open_store(&paths2.live);
    {
        let mut wtxn = live2_store.env().write_txn().expect("wtxn");
        let meta_db = live2_store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
            .expect("open meta")
            .expect("meta db");
        let key = encode_sm2_key("ts");
        let mut raw = meta_db
            .get(&wtxn, key.as_slice())
            .expect("get")
            .expect("sm2 header")
            .to_vec();
        raw[12..16].copy_from_slice(&9_u32.to_le_bytes());
        meta_db
            .put(&mut wtxn, key.as_slice(), raw.as_slice())
            .expect("put");
        wtxn.commit().expect("commit");
    }
    let err = verify_migration_artifacts(live2_store.env(), &codec2, &auth2)
        .expect_err("wrong schema_epoch must fail verification");
    assert!(err.to_string().contains("schema metadata epoch mismatch"));

    // Residual checkpoint_v2 in audit DB must also fail verification.
    let (paths3, codec3, auth3) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let live3_store = open_store(&paths3.live);
    {
        let mut wtxn = live3_store.env().write_txn().expect("wtxn");
        let audit_db = live3_store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(AUDIT_DB_NAME))
            .expect("open audit")
            .expect("audit db");
        audit_db
            .put(&mut wtxn, b"checkpoint_v2", b"stale")
            .expect("put checkpoint");
        wtxn.commit().expect("commit");
    }
    let err = verify_migration_artifacts(live3_store.env(), &codec3, &auth3)
        .expect_err("leaked checkpoint must fail verification");
    assert!(err.to_string().contains("checkpoint is still present"));
}

#[test]
fn shadow_payload_validation_aborts_before_promotion_when_encoded_payload_is_not_decodable() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let err = commit_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &CorruptingEncodeCodec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("shadow validation failure");

    assert!(err.to_string().contains("shadow validation decode failed"));
    assert!(!paths.backup.exists());
    assert_eq!(store.load_from("auth", 0).expect("source")[0].1, b"alice");
}

#[test]
fn commit_with_default_policy_runs_and_preserves_preexisting_dry_run_dir() {
    let paths = TestPaths::new();
    let dry_shadow = paths.dir.path().join("live.shadow.dry-run");
    std::fs::create_dir_all(&dry_shadow).expect("create user dir");
    std::fs::write(dry_shadow.join("keep.txt"), "user-data").expect("write marker");

    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    {
        let store = open_store(&paths.live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
        run_closing(
            &registry,
            store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &TestManifestAuth::default(),
            RunnerPolicies::default(),
        )
        .expect("run with preflight");
    }

    assert_eq!(
        std::fs::read_to_string(dry_shadow.join("keep.txt")).expect("marker preserved"),
        "user-data"
    );
    assert_eq!(
        open_store(&paths.live)
            .load_from("auth", 0)
            .expect("live rows")[0]
            .1,
        b"v2:alice"
    );
}

#[test]
fn codec_decode_failure_aborts_before_shadow_write_and_keeps_source() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"bad-record".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::with_fail_decode(b"bad");
    let auth = TestManifestAuth::default();
    let err = commit_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("decode failure");

    assert!(err.to_string().contains("decode failed"));
    assert!(!paths.backup.exists());
    assert_eq!(
        store.load_from("auth", 0).expect("source")[0].1,
        b"bad-record"
    );
}

#[test]
fn resumable_rejects_stale_shadow_parameters_by_rebuilding_clean_shadow() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    std::fs::create_dir_all(&paths.shadow).expect("shadow dir");
    std::fs::write(
        paths.shadow.join(".in_progress"),
        "version=2\nsource_epoch=9\n",
    )
    .expect("sentinel");
    std::fs::write(paths.shadow.join("junk"), "stale").expect("junk");

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    run_resumable_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &codec,
        &TestManifestAuth::default(),
        run_policy(),
    )
    .expect("resumable");

    assert!(!paths.shadow.exists());
    assert!(!paths.backup.join("junk").exists());
    assert_eq!(
        open_store(&paths.live)
            .load_from("auth", 0)
            .expect("live rows")[0]
            .1,
        b"v2:alice"
    );
}

#[test]
fn resumable_rebuilds_when_codec_out_or_series_keys_change() {
    // Part 1: changing codec_out invalidates resumable shadow.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[(
                "auth",
                vec![
                    (1_u64, b"ok-1".as_slice()),
                    (2_u64, b"ok-2".as_slice()),
                    (3_u64, b"fail-3".as_slice()),
                ],
            )],
            1,
        );
        let store = open_store(&paths.live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let auth = TestManifestAuth::default();

        let codec_in = AadRecordingCodec::with_fail_decode(b"fail-");
        let codec_out_a = AadRecordingCodec::with_fingerprint([10; 32]);
        let mut runner = make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec_in,
            &auth,
            run_policy(),
        );
        runner.codec_out = &codec_out_a;
        assert!(
            commit_resumable_runner_for_test(runner, store.clone())
                .expect_err("first run fails at row 3")
                .to_string()
                .contains("decode failed")
        );

        let codec_ok = AadRecordingCodec::default();
        let codec_out_b = AadRecordingCodec::with_fingerprint([11; 32]);
        run_resumable_closing(
            &registry,
            store,
            &paths,
            &["auth"],
            1,
            2,
            &codec_ok,
            &codec_out_b,
            &auth,
            run_policy(),
        )
        .expect("rebuild with new codec_out succeeds");

        let encoded_ts = codec_out_b
            .seen()
            .into_iter()
            .filter(|(_, _, _, _, op)| *op == "encode")
            .map(|(_, ts, _, _, _)| ts)
            .collect::<Vec<_>>();
        assert_eq!(encoded_ts, vec![1, 2, 3]);
        verify_migration_artifacts(open_store(&paths.live).env(), &codec_out_b, &auth)
            .expect("verify");
    }

    // Part 2: changing series_keys invalidates resumable shadow.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[
                (
                    "auth",
                    vec![
                        (1_u64, b"ok-1".as_slice()),
                        (2_u64, b"ok-2".as_slice()),
                        (3_u64, b"fail-3".as_slice()),
                    ],
                ),
                ("extra", vec![(10_u64, b"ex".as_slice())]),
            ],
            1,
        );
        let store = open_store(&paths.live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let auth = TestManifestAuth::default();
        let fail_codec = AadRecordingCodec::with_fail_decode(b"fail-");

        // Partial dry/resumable with ["auth"] writes checkpoint after rows 1 & 2 (commit mode rejects partial only after check,
        // so seed only "auth" first, fail, or test using different empty series_key in selection!).
        let err = commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth", "extra", "phantom_a"],
                1,
                2,
                &fail_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err("first run fails at row 3");
        assert!(err.to_string().contains("decode failed"));

        let ok_codec = AadRecordingCodec::default();
        run_resumable_closing(
            &registry,
            store,
            &paths,
            &["auth", "extra", "phantom_b"],
            1,
            2,
            &ok_codec,
            &ok_codec,
            &auth,
            run_policy(),
        )
        .expect("rebuild with new series_keys succeeds");

        let encoded = ok_codec
            .seen()
            .into_iter()
            .filter(|(_, _, _, _, op)| *op == "encode")
            .map(|(k, ts, _, _, _)| (k, ts))
            .collect::<Vec<_>>();
        assert_eq!(
            encoded,
            vec![
                ("auth".to_string(), 1),
                ("auth".to_string(), 2),
                ("auth".to_string(), 3),
                ("extra".to_string(), 10),
            ]
        );
        verify_migration_artifacts(open_store(&paths.live).env(), &ok_codec, &auth)
            .expect("verify");
    }
}

#[test]
fn resumable_rebuilds_when_step_type_changes_in_plan_digest() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![
                (1_u64, b"ok-1".as_slice()),
                (2_u64, b"ok-2".as_slice()),
                (3_u64, b"fail-3".as_slice()),
            ],
        )],
        1,
    );
    let store = open_store(&paths.live);
    let auth = TestManifestAuth::default();
    let reg_a = MigrationRegistry::new().add::<V1ToV2>();
    let reg_b = MigrationRegistry::new().add::<V1ToV2Alt>();
    let fail_codec = AadRecordingCodec::with_fail_decode(b"fail-");

    let err = commit_resumable_runner_for_test(
        make_runner(
            &reg_a,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &fail_codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("first run with V1ToV2 fails on row 3");
    assert!(err.to_string().contains("decode failed"));

    let ok_codec = AadRecordingCodec::default();
    run_resumable_closing(
        &reg_b,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &ok_codec,
        &ok_codec,
        &auth,
        run_policy(),
    )
    .expect("resume with V1ToV2Alt must rebuild cleanly");

    assert_eq!(
        open_store(&paths.live)
            .load_from("auth", 0)
            .expect("live rows"),
        vec![
            (1_u64, b"alt:ok-1".to_vec()),
            (2_u64, b"alt:ok-2".to_vec()),
            (3_u64, b"alt:fail-3".to_vec()),
        ]
    );
}

#[test]
fn resumable_completes_idempotently_when_sentinel_remains_after_clear_checkpoint() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![(1_u64, b"a".as_slice()), (2_u64, b"b".as_slice())],
        )],
        1,
    );
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    // Build a complete, checkpoint-free shadow env via dry_run, then restore a matching sentinel
    // to simulate crashing between `clear_checkpoint` and removing `.in_progress`.
    let store = open_store(&paths.live);
    let first = run_resumable_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &codec,
        &auth,
        run_policy(),
    )
    .expect("build initial shadow");
    assert_eq!(first.records_out, 2);

    // Move promoted live back to shadow, restore backup to live, and write matching sentinel.
    std::fs::rename(&paths.live, &paths.shadow).expect("move promoted env to shadow");
    std::fs::rename(&paths.backup, &paths.live).expect("restore original live");

    let store = open_store(&paths.live);
    let fail_codec = AadRecordingCodec::with_fail_decode(b"a");
    let paths_sentinel = TestPaths::new();
    seed_store_at_epoch(
        &paths_sentinel.live,
        &[(
            "auth",
            vec![(1_u64, b"a".as_slice()), (2_u64, b"b".as_slice())],
        )],
        1,
    );
    let s2 = open_store(&paths_sentinel.live);
    let _ = commit_resumable_runner_for_test(
        make_runner(
            &registry,
            &s2,
            &paths_sentinel,
            &["auth"],
            1,
            2,
            &fail_codec,
            &auth,
            run_policy(),
        ),
        s2.clone(),
    );
    let sentinel_text =
        std::fs::read_to_string(paths_sentinel.shadow.join(".in_progress")).expect("sentinel");
    drop(s2);
    std::fs::write(paths.shadow.join(".in_progress"), sentinel_text).expect("plant sentinel");

    // Resume must detect verified complete shadow (no checkpoint), remove sentinel, and promote
    // without re-encoding a single row or hitting duplicate keys.
    let resume_codec = AadRecordingCodec::default();
    let report = run_resumable_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &resume_codec,
        &resume_codec,
        &auth,
        RunnerPolicies {
            validate_with_dry_run_first: true,
            ..run_policy()
        },
    )
    .expect("idempotent completion must succeed");
    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);
    assert!(
        resume_codec
            .seen()
            .iter()
            .all(|(_, _, _, _, op)| *op != "encode"),
        "idempotent completion must not re-encode rows"
    );
    assert!(!paths.shadow.exists());
    let live_store = open_store(&paths.live);
    assert!(!paths.live.join(".in_progress").exists());
    verify_migration_artifacts(live_store.env(), &resume_codec, &auth).expect("verify");
}

#[test]
fn pb03_resumable_retry_after_sign_manifest_failure_skips_row_replay() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![
                (1_u64, b"a".as_slice()),
                (2_u64, b"b".as_slice()),
                (3_u64, b"c".as_slice()),
            ],
        )],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let fail_auth = FailSignOnceAuth::new(true);
    let codec1 = AadRecordingCodec::default();

    let err = commit_resumable_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec1,
            &fail_auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("injected sign_manifest failure");
    assert!(err.to_string().contains("injected sign failure"));
    assert!(paths.shadow.join(".in_progress").exists());

    let codec2 = AadRecordingCodec::default();
    let report = run_resumable_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &codec2,
        &codec2,
        &fail_auth,
        RunnerPolicies {
            validate_with_dry_run_first: true,
            ..run_policy()
        },
    )
    .expect("resume after sign_manifest failure must succeed");
    assert_eq!(report.records_in, 3);
    assert_eq!(report.records_out, 3);
    assert_eq!(
        codec2
            .seen()
            .into_iter()
            .filter(|(_, _, _, _, op)| *op == "encode")
            .count(),
        0,
        "RowsComplete retry must not re-encode rows"
    );

    let live_store = open_store(&paths.live);
    assert_eq!(
        live_store.load_from("auth", 0).expect("live rows"),
        vec![
            (1_u64, b"v2:a".to_vec()),
            (2_u64, b"v2:b".to_vec()),
            (3_u64, b"v2:c".to_vec()),
        ]
    );
    verify_migration_artifacts(live_store.env(), &codec2, &fail_auth).expect("verify artifacts");
}

#[test]
fn pb04_cutover_journal_blocks_empty_open_and_recovers_forward_and_back() {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<V1ToV2>();

    // No journal case.
    {
        let paths = TestPaths::new();
        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("no journal"),
            CutoverRecoveryOutcome::NoJournal
        );
    }

    // Roll-forward case: journal exists, live is missing, backup + complete shadow exist.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let report = {
            let store = open_store(&paths.live);
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &codec,
                &auth,
                run_policy(),
            )
            .dry_run()
            .expect("build shadow")
        };

        std::fs::rename(&paths.live, &paths.backup).expect("simulate live -> backup rename");
        let journal_path =
            write_test_journal(&paths, None, &report.manifest.manifest_hash_hex(), "");

        let open_err = LmdbTimeseriesStore::open(
            &paths.live,
            StoreConfig::new("ts", RotationPolicy::Forever),
            "should-fail",
        )
        .expect_err("journal must block open");
        assert!(open_err.to_string().contains("migration cutover journal"));
        assert!(!paths.live.exists());

        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("recover roll forward"),
            CutoverRecoveryOutcome::RolledForward
        );
        assert!(!journal_path.exists());
        let live_store = open_store(&paths.live);
        assert_eq!(
            live_store.load_from("auth", 0).expect("live rows"),
            vec![(1_u64, b"v2:alice".to_vec())]
        );
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify rolled forward");
    }

    // Roll-back case: journal exists, live is missing, backup + prev exist, shadow is incomplete.
    {
        let paths = TestPaths::new();
        let prev = paths.dir.path().join(".live.preupgrade.prev.1.1");
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"orig".as_slice())])],
            1,
        );
        std::fs::create_dir_all(&prev).expect("create prev dir");
        std::fs::write(prev.join("marker"), "old-backup").expect("prev marker");
        std::fs::create_dir_all(&paths.shadow).expect("create incomplete shadow");
        std::fs::write(paths.shadow.join(".in_progress"), "incomplete").expect("sentinel");
        std::fs::rename(&paths.live, &paths.backup).expect("simulate live -> backup");

        let journal_path = write_test_journal(&paths, Some(&prev), &"00".repeat(32), "");

        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("recover rollback"),
            CutoverRecoveryOutcome::RolledBack
        );
        assert!(!journal_path.exists());
        assert_eq!(
            std::fs::read_to_string(paths.backup.join("marker")).expect("restored prev backup"),
            "old-backup"
        );
        assert_eq!(
            open_store(&paths.live)
                .load_from("auth", 0)
                .expect("restored"),
            vec![(1_u64, b"orig".to_vec())]
        );
    }

    // Extra crash states: source intact + backup exists + prev absent; source intact + prev=None + shadow gone;
    // source already matches journal manifest_hash; unknown journal field rejected.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"orig".as_slice())])],
            1,
        );
        std::fs::create_dir_all(&paths.backup).expect("create old backup");
        let missing_prev = paths.dir.path().join(".live.preupgrade.prev.9.9");
        let journal_path = write_test_journal(&paths, Some(&missing_prev), &"00".repeat(32), "");

        // Without shadow_dir, source+backup with prev=Some(missing) is indistinguishable from
        // post-promotion post-prev-cleanup with a deleted manifest -> must fail closed.
        let err =
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("absent shadow must fail closed");
        assert!(err.to_string().contains("cannot safely recover"));
        assert!(journal_path.exists());

        // With shadow_dir still present, this is a pre-cutover crash before backup->prev rename -> RolledBack.
        std::fs::create_dir_all(&paths.shadow).expect("create pre-cutover shadow");
        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect(
                    "intact source + existing backup + absent prev + present shadow rolls back"
                ),
            CutoverRecoveryOutcome::RolledBack
        );
        assert!(!journal_path.exists());

        // source intact + prev=None + shadow deleted (no backup).
        std::fs::remove_dir_all(&paths.backup).expect("remove backup");
        write_test_journal(&paths, None, &"00".repeat(32), "");
        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("intact source + prev=None + shadow gone rolls back"),
            CutoverRecoveryOutcome::RolledBack
        );
        assert!(!journal_path.exists());

        // Unknown field rejected.
        write_test_journal(&paths, None, &"00".repeat(32), "extra_field=boom\n");
        let err =
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("unknown field must fail");
        assert!(err.to_string().contains("unknown cutover journal field"));
        std::fs::remove_file(&journal_path).expect("cleanup");
    }

    // source_dir already matches journal manifest_hash -> RolledForward.
    {
        let (paths, codec, auth) =
            seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let verified = verify_migration_artifacts(open_store(&paths.live).env(), &codec, &auth)
            .expect("verified");
        let journal_path =
            write_test_journal(&paths, None, &verified.manifest.manifest_hash_hex(), "");
        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("already promoted source rolls forward"),
            CutoverRecoveryOutcome::RolledForward
        );
        assert!(!journal_path.exists());
    }
}

#[test]
fn pb05_concurrent_source_write_aborts_promotion_and_close_timeout_prevents_hang() {
    struct ConcurrentWriterProgress {
        store: LmdbTimeseriesStore,
        fired: AtomicBool,
    }

    impl ProgressSink for ConcurrentWriterProgress {
        fn on_event(&self, event: ProgressEvent<'_>) {
            if matches!(event, ProgressEvent::Started { .. })
                && !self.fired.swap(true, Ordering::SeqCst)
            {
                self.store
                    .replace_history(
                        "auth",
                        vec![
                            (1_u64, b"alice".as_slice()),
                            (2_u64, b"concurrent-write".as_slice()),
                        ],
                    )
                    .expect("concurrent write");
            }
        }
    }

    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let store = open_store(&paths.live);
    let progress = ConcurrentWriterProgress {
        store: store.clone(),
        fired: AtomicBool::new(false),
    };
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let mut runner = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    );
    runner.progress = Some(&progress);
    let err = commit_runner_for_test(runner, store.clone())
        .expect_err("concurrent write must abort promotion");
    assert!(err.to_string().contains("concurrent writes detected"));
    assert!(!paths.backup.exists());
    assert_eq!(
        store.load_from("auth", 0).expect("live preserved"),
        vec![
            (1_u64, b"alice".to_vec()),
            (2_u64, b"concurrent-write".to_vec()),
        ]
    );

    let leaked_clone = store.clone();
    let err = run_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        RunnerPolicies {
            close_timeout: Duration::from_millis(50),
            ..run_policy()
        },
    )
    .expect_err("leaked clone must hit close_timeout");
    assert!(err.to_string().contains("timed out"));
    assert!(!paths.backup.exists());
    assert_eq!(
        leaked_clone.load_from("auth", 0).expect("still intact"),
        vec![
            (1_u64, b"alice".to_vec()),
            (2_u64, b"concurrent-write".to_vec()),
        ]
    );
}

#[test]
fn run_closing_store_catches_concurrent_write_during_close_wait() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    let writer_clone = store.clone();
    let shadow_sentinel = paths.shadow.join(".in_progress");

    let ready = Arc::new(AtomicBool::new(false));
    let ready_bg = Arc::clone(&ready);
    let writer_thread = std::thread::spawn(move || {
        while !ready_bg.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(1));
        }
        while shadow_sentinel.exists() {
            std::thread::sleep(Duration::from_millis(1));
        }
        std::thread::sleep(Duration::from_millis(25));
        writer_clone
            .replace_history(
                "auth",
                vec![
                    (1_u64, b"alice".as_slice()),
                    (2_u64, b"landed-during-close".as_slice()),
                ],
            )
            .expect("concurrent write during close");
        drop(writer_clone);
    });

    struct SignalAuth {
        inner: TestManifestAuth,
        ready: Arc<AtomicBool>,
    }
    impl ManifestAuthenticator for SignalAuth {
        fn sign_manifest(&self, h: [u8; 32]) -> Result<ManifestAuthTag, AuthError> {
            self.ready.store(true, Ordering::SeqCst);
            self.inner.sign_manifest(h)
        }
        fn verify_manifest(&self, h: [u8; 32], t: &ManifestAuthTag) -> Result<(), AuthError> {
            self.inner.verify_manifest(h, t)
        }
    }

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = SignalAuth {
        inner: TestManifestAuth::default(),
        ready,
    };
    let err = run_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        RunnerPolicies {
            close_timeout: Duration::from_secs(5),
            ..run_policy()
        },
    )
    .expect_err("write committed during close window must abort promotion");
    writer_thread.join().expect("writer thread");

    assert!(err.to_string().contains("concurrent writes detected"));
    assert!(!paths.backup.exists());
    assert_eq!(
        open_store(&paths.live)
            .load_from("auth", 0)
            .expect("live intact"),
        vec![
            (1_u64, b"alice".to_vec()),
            (2_u64, b"landed-during-close".to_vec()),
        ]
    );
}

#[test]
fn pb06_malformed_manifest_hex_and_key_list_counts_never_panic() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let live_store = open_store(&paths.live);
    let manifest_path = paths.live.join(".migration.manifest");
    let valid = std::fs::read_to_string(&manifest_path).expect("read manifest");

    let replace_line = |key: &str, new_val: &str| {
        valid
            .lines()
            .map(|line| {
                if line.starts_with(&format!("{key}=")) {
                    format!("{key}={new_val}")
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    };

    let multibyte_64 = format!("aé{}", "0".repeat(61));
    assert_eq!(multibyte_64.len(), 64);
    let plus_hex = format!("+a{}", "0".repeat(62));
    let missing_field = |drop_key: &str| {
        valid
            .lines()
            .filter(|line| !line.starts_with(&format!("{drop_key}=")))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n"
    };

    let cases = [
        (
            "multibyte_hex",
            replace_line("source_fingerprint", &multibyte_64),
            "",
        ),
        ("plus_hex", replace_line("manifest_hash", &plus_hex), ""),
        (
            "huge_count",
            replace_line("series_keys", "18446744073709551615=a"),
            "",
        ),
        (
            "uncounted",
            replace_line("series_keys", "auth"),
            "missing required <count>= prefix",
        ),
        (
            "missing_out",
            missing_field("output_series_keys"),
            "output_series_keys",
        ),
        ("missing_lossy", missing_field("lossy"), "lossy"),
    ];
    for (label, content, needle) in cases {
        std::fs::write(&manifest_path, content).expect("write tampered manifest");
        let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
            .expect_err(&format!("{label} must fail cleanly"));
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "{label}: {err:?}"
        );
        if !needle.is_empty() {
            assert!(err.to_string().contains(needle), "{label}: {err}");
        }
    }

    // Oversized manifest file (>16 MiB) rejected before unbounded read.
    let sparse = std::fs::File::create(&manifest_path).expect("create sparse manifest");
    sparse.set_len(16 * 1024 * 1024 + 1).expect("set_len");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("oversized manifest must fail");
    assert!(err.to_string().contains("exceeds maximum size"));
}

#[test]
fn unsupported_internal_databases_fail_closed() {
    for internal_db in ["__shared_lmdb_repl_meta", "__shared_lmdb_repl_log"] {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            store
                .env()
                .create_database::<heed::types::Bytes, heed::types::Bytes>(
                    &mut wtxn,
                    Some(internal_db),
                )
                .expect("create internal db");
            wtxn.commit().expect("commit");
        }
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
        let auth = TestManifestAuth::default();
        let err = make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .dry_run()
        .expect_err(&format!("{internal_db} must fail closed"));
        assert!(matches!(err, MigrationError::Validation(_)));
        assert!(err.to_string().contains(internal_db), "err={err}");
    }
}

#[test]
fn multi_step_fan_out_followed_by_drop_is_rejected_without_allow_lossy() {
    let paths = TestPaths::new();
    seed_store_at_epoch(&paths.live, &[("auth", vec![(1_u64, b"x".as_slice())])], 1);
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new()
        .add::<FanOut1To2>()
        .add::<DropSecond2To3>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let err = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        3,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err("fan-out followed by drop must be caught as lossy");
    assert!(err.to_string().contains("allow_lossy"));
}

#[cfg(unix)]
#[test]
fn symlinked_source_dir_shares_canonical_lock_and_journal() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let link_dir = paths.dir.path().join("live_symlink");
    std::os::unix::fs::symlink(&paths.live, &link_dir).expect("create symlink");

    // Hold canonical lock -> running recovery through symlink must hit Locked.
    let lock_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(paths.lock())
        .expect("open canonical lock");
    lock_file.try_lock().expect("lock canonical");

    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let err = recover_interrupted_migration(&link_dir, &paths.shadow, &paths.backup, &codec, &auth)
        .expect_err("symlink recovery must contend on canonical lock");
    assert!(matches!(err, MigrationError::Locked(_)));
    drop(lock_file);

    // Journal placed at canonical sibling path must be discovered and resolved via symlink.
    write_test_journal(&paths, None, &"00".repeat(32), "");
    assert_eq!(
        recover_interrupted_migration(&link_dir, &paths.shadow, &paths.backup, &codec, &auth)
            .expect("recover through symlink"),
        CutoverRecoveryOutcome::RolledBack
    );
    assert!(!paths.journal().exists());
}

#[test]
fn target_map_size_allows_expanding_migration_and_rejects_unaligned_size() {
    let paths = TestPaths::new();
    let store = open_store_with_map_size(&paths.live, 256 * 1024);
    let rows = (0..80_u64)
        .map(|ts| (ts, b"tiny".as_slice()))
        .collect::<Vec<_>>();
    store.replace_history("auth", rows).expect("seed");

    let registry = MigrationRegistry::new().add::<ExpandPayload>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        0,
        1,
        &codec,
        &auth,
        RunnerPolicies {
            target_map_size: Some(12345),
            ..run_policy()
        },
    )
    .dry_run()
    .expect_err("unaligned map size rejected");
    assert!(err.to_string().contains("aligned to host page size"));

    run_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        0,
        1,
        &codec,
        &auth,
        RunnerPolicies {
            target_map_size: Some(4 * 1024 * 1024),
            ..run_policy()
        },
    )
    .expect("expanding migration succeeds with larger target_map_size");

    assert_eq!(
        open_store_with_map_size(&paths.live, 4 * 1024 * 1024)
            .load_from("auth", 0)
            .expect("expanded rows")
            .len(),
        80
    );
}

#[test]
fn undeclared_drop_resume_enforces_lossy_consent_even_when_step_declares_non_lossy() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![
                (1_u64, b"drop-me".as_slice()),
                (2_u64, b"ok-2".as_slice()),
                (3_u64, b"fail-3".as_slice()),
            ],
        )],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<UndeclaredDrop>();
    let auth = TestManifestAuth::default();
    let admin = TestAdminConsent::default();
    let fail_codec = AadRecordingCodec::with_fail_decode(b"fail-");

    let source_fp = compute_source_fingerprint(store.env()).expect("fp");
    let consent_hash = compute_lossy_consent_hash(
        1,
        2,
        "ts",
        &["auth"],
        source_fp,
        fail_codec.key_fingerprint(),
        fail_codec.key_fingerprint(),
    );
    let consent_tag = admin.sign(consent_hash);

    let mut runner = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &fail_codec,
        &auth,
        RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag.clone()),
            ..run_policy()
        },
    );
    runner.lossy_consent_verifier = Some(&admin);
    assert!(
        commit_resumable_runner_for_test(runner, store.clone())
            .expect_err("fails at row 3 after dropping row 1")
            .to_string()
            .contains("decode failed")
    );

    let ok_codec = AadRecordingCodec::default();
    let err = commit_resumable_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &ok_codec,
            &auth,
            RunnerPolicies {
                allow_lossy: true,
                require_admin_signature_for_lossy: true,
                lossy_consent_tag: None,
                ..run_policy()
            },
        ),
        store.clone(),
    )
    .expect_err("resume without admin consent must fail");
    assert!(matches!(err, MigrationError::Auth { .. }));

    let report = MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &paths.shadow,
        &paths.backup,
        &["auth"],
        1,
        2,
        &ok_codec,
        &ok_codec,
        &auth,
        Some(&admin),
        None,
        RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag),
            ..run_policy()
        },
    )
    .expect("resume with admin consent succeeds");
    assert!(report.manifest.lossy);
    assert_eq!(report.records_in, 3);
    assert_eq!(report.records_out, 2);
}

#[cfg(feature = "migrations-test")]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn prop_dry_run_is_deterministic_for_random_auth_batches(rows in proptest::collection::btree_map(0_u16..200_u16, proptest::collection::vec(any::<u8>(), 0..64), 0..80)) {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow_a = dir.path().join("live.shadow.a");
        let shadow_b = dir.path().join("live.shadow.b");
        let backup = dir.path().join("live.preupgrade");
        let samples = rows.iter().map(|(ts, raw)| (u64::from(*ts), raw.as_slice())).collect::<Vec<_>>();
        seed_store_at_epoch(&live, &[("auth", samples)], 1);
        let store = open_store(&live);

        let registry = MigrationRegistry::new().add::<V1ToV2>().add::<V2ToV3>();
        let codec = AadRecordingCodec::default();
        let auth = TestManifestAuth::default();
        for shadow in [&shadow_a, &shadow_b] {
            MigrationRunner {
                registry: &registry,
                source_env: store.env(),
                shadow_dir: shadow,
                backup_dir: &backup,
                series_keys: &["auth"],
                source_epoch: 1,
                target_epoch: 3,
                codec_in: &codec,
                codec_out: &codec,
                manifest_auth: &auth,
                lossy_consent_verifier: None,
                progress: None,
                policies: RunnerPolicies {
                    batch_size: 128,
                    fsync_every_batch: false,
                    ..run_policy()
                },
            }
            .dry_run()
            .expect("dry run");
        }

        let loaded_a = open_store(&shadow_a).load_from("auth", 0).expect("load a");
        let loaded_b = open_store(&shadow_b).load_from("auth", 0).expect("load b");
        prop_assert_eq!(&loaded_a, &loaded_b);
        for (ts, raw) in loaded_a {
            let original = rows.get(&(ts as u16)).expect("original row");
            let mut expected = b"v2:".to_vec();
            expected.extend_from_slice(original);
            expected.extend_from_slice(b":v3");
            prop_assert_eq!(raw, expected);
        }
    }
}

struct V2ToV3RewritePrefix;

impl Migration for V2ToV3RewritePrefix {
    const FROM: u32 = 2;
    const TO: u32 = 3;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let body = input
            .plain
            .strip_prefix(b"v2:")
            .ok_or_else(|| MigrationError::Validation("missing v2 prefix".to_string()))?;
        let mut rewritten = b"v3:".to_vec();
        rewritten.extend_from_slice(body);
        out.push_same_key(input, rewritten);
        Ok(())
    }

    fn validate_batch(out: &[MigrationOutputRecord]) -> Result<(), MigrationError> {
        if out.iter().all(|row| row.plain.starts_with(b"v3:")) {
            Ok(())
        } else {
            Err(MigrationError::Validation(
                "batch missing v3 prefix".to_string(),
            ))
        }
    }
}

struct RenameLegacyAuth;

impl Migration for RenameLegacyAuth {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let next_key = if input.series_key == "legacy_auth" {
            "v2_auth"
        } else {
            input.series_key
        };
        out.push(next_key, input.timestamp, input.plain.to_vec());
        Ok(())
    }
}

#[test]
fn hierarchical_series_keys_do_not_double_count_in_dry_run_commit_and_verify() {
    let paths = TestPaths::new();
    let codec = AadRecordingCodec::default();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let keys = ["tenant-a", "tenant-a:device-42"];

    seed_store_at_epoch(
        &paths.live,
        &[
            ("tenant-a", vec![(1_u64, b"parent".as_slice())]),
            (
                "tenant-a:device-42",
                vec![
                    (1_u64, b"child-1".as_slice()),
                    (2_u64, b"child-2".as_slice()),
                ],
            ),
        ],
        1,
    );

    {
        let store = open_store(&paths.live);
        let dry = make_runner(
            &registry,
            &store,
            &paths,
            &keys,
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .dry_run()
        .expect("hierarchical dry run");
        assert_eq!((dry.records_in, dry.records_out), (3, 3));

        let committed = run_closing(
            &registry,
            store,
            &paths,
            &keys,
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .expect("hierarchical commit");
        assert_eq!((committed.records_in, committed.records_out), (3, 3));
    }

    let live_store = open_store(&paths.live);
    assert_eq!(
        verify_migration_artifacts(live_store.env(), &codec, &auth)
            .expect("verify hierarchical migration")
            .records_out,
        3
    );
    assert_eq!(
        live_store.load_from("tenant-a", 0).expect("parent"),
        vec![(1_u64, b"v2:parent".to_vec())]
    );
    assert_eq!(
        live_store
            .load_from("tenant-a:device-42", 0)
            .expect("child"),
        vec![
            (1_u64, b"v2:child-1".to_vec()),
            (2_u64, b"v2:child-2".to_vec()),
        ]
    );
}

#[test]
fn multi_step_chain_validates_every_step_batch_output() {
    STEP1_VALIDATE_COUNT.store(0, Ordering::SeqCst);
    STEP2_VALIDATE_COUNT.store(0, Ordering::SeqCst);

    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new()
        .add::<CountingStep1>()
        .add::<CountingStep2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let report = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        3,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect("multi-step validate chain");
    assert_eq!((report.records_in, report.records_out), (2, 2));
    assert_eq!(STEP1_VALIDATE_COUNT.load(Ordering::SeqCst), 2);
    assert_eq!(STEP2_VALIDATE_COUNT.load(Ordering::SeqCst), 2);
    assert_eq!(
        open_store(&paths.shadow)
            .load_from("auth", 0)
            .expect("shadow rows"),
        vec![(1_u64, b"s2:alice".to_vec()), (2_u64, b"s2:bob".to_vec())]
    );
}

#[test]
fn multi_step_chain_validates_intermediate_and_final_outputs_only() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new()
        .add::<V1ToV2>()
        .add::<V2ToV3RewritePrefix>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let report = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        3,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect("multi-step rewrite chain");
    assert_eq!((report.records_in, report.records_out), (2, 2));
    assert_eq!(
        open_store(&paths.shadow)
            .load_from("auth", 0)
            .expect("shadow rows"),
        vec![(1_u64, b"v3:alice".to_vec()), (2_u64, b"v3:bob".to_vec())]
    );
}

#[test]
fn key_renaming_migration_passes_commit_and_artifact_verification() {
    let paths = TestPaths::new();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<RenameLegacyAuth>();

    seed_store_at_epoch(
        &paths.live,
        &[(
            "legacy_auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    {
        let store = open_store(&paths.live);
        let report = run_closing(
            &registry,
            store,
            &paths,
            &["legacy_auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .expect("rename commit");
        assert_eq!(report.manifest.series_keys, vec!["legacy_auth"]);
        assert_eq!(report.manifest.output_series_keys, vec!["v2_auth"]);
    }

    let live_store = open_store(&paths.live);
    let verified = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect("verify renamed migration");
    assert_eq!(verified.records_out, 2);
    assert_eq!(verified.manifest.output_series_keys, vec!["v2_auth"]);
    assert!(
        live_store
            .load_from("legacy_auth", 0)
            .expect("old key")
            .is_empty()
    );
    assert_eq!(
        live_store.load_from("v2_auth", 0).expect("new key"),
        vec![(1_u64, b"alice".to_vec()), (2_u64, b"bob".to_vec())]
    );
}

#[test]
fn manifest_escaping_roundtrips_special_chars_and_preserves_history_across_migrations() {
    let paths = TestPaths::new();
    let special_key = "tenant,a=1 with spaces";
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    seed_store_at_epoch(
        &paths.live,
        &[(special_key, vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    {
        let store = open_store(&paths.live);
        run_closing(
            &MigrationRegistry::new().add::<V1ToV2>(),
            store,
            &paths,
            &[special_key],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .expect("migration 1->2");
    }
    {
        let store = open_store(&paths.live);
        let verified_12 = verify_migration_artifacts(store.env(), &codec, &auth)
            .expect("verify 1->2 manifest escaping");
        assert_eq!(verified_12.manifest.series_keys, vec![special_key]);
        assert_eq!(verified_12.manifest.output_series_keys, vec![special_key]);

        run_closing(
            &MigrationRegistry::new().add::<V2ToV3>(),
            store,
            &paths,
            &[special_key],
            2,
            3,
            &codec,
            &auth,
            run_policy(),
        )
        .expect("migration 2->3");
    }

    let history = std::fs::read_to_string(paths.live.join(".migration.manifest.history"))
        .expect("read manifest history");
    for needle in [
        "source_epoch=1",
        "target_epoch=2",
        "source_epoch=2",
        "target_epoch=3",
    ] {
        assert!(history.contains(needle), "missing {needle}");
    }

    let live_store = open_store(&paths.live);
    let verified_23 = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect("verify 2->3 manifest escaping");
    assert_eq!(
        (
            verified_23.manifest.source_epoch,
            verified_23.manifest.target_epoch
        ),
        (2, 3)
    );
    assert_eq!(verified_23.manifest.series_keys, vec![special_key]);
    assert_eq!(
        live_store.load_from(special_key, 0).expect("final row"),
        vec![(1_u64, b"v2:alice:v3".to_vec())]
    );
}

#[test]
fn overlapping_paths_and_concurrent_lock_contention_are_rejected() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let mut bad_backup = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    );
    bad_backup.backup_dir = &paths.live;
    assert!(
        bad_backup
            .dry_run()
            .expect_err("backup_dir == source_dir must fail")
            .to_string()
            .contains("non-overlapping")
    );

    let mut bad_shadow = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    );
    bad_shadow.shadow_dir = &paths.live;
    assert!(
        bad_shadow
            .dry_run()
            .expect_err("shadow_dir == source_dir must fail")
            .to_string()
            .contains("non-overlapping")
    );

    let lock_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(paths.lock())
        .expect("open lock file");
    lock_file.try_lock().expect("acquire exclusive lock");

    let err_locked = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err("contended lock must return Locked");
    assert!(matches!(err_locked, MigrationError::Locked(_)));
}

#[test]
fn run_resumable_resumes_from_committed_checkpoint_without_reprocessing_batch() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[(
            "auth",
            vec![
                (1_u64, b"ok-1".as_slice()),
                (2_u64, b"ok-2".as_slice()),
                (3_u64, b"fail-3".as_slice()),
                (4_u64, b"ok-4".as_slice()),
            ],
        )],
        1,
    );
    let store = open_store(&paths.live);

    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    let err = commit_resumable_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &failing_codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("first resumable run fails on row 3 after committing batch 0");
    assert!(err.to_string().contains("decode failed"));
    assert!(paths.shadow.join(".in_progress").exists());

    let resuming_codec = AadRecordingCodec::default();
    let report = run_resumable_closing(
        &registry,
        store,
        &paths,
        &["auth"],
        1,
        2,
        &resuming_codec,
        &resuming_codec,
        &auth,
        run_policy(),
    )
    .expect("resume succeeds from batch 0 checkpoint");
    assert_eq!((report.records_in, report.records_out), (4, 4));

    let seen = resuming_codec.seen();
    let decoded_ts = seen
        .iter()
        .filter(|(_, _, _, epoch, op)| *epoch == 1 && *op == "decode")
        .map(|(_, ts, _, _, _)| *ts)
        .collect::<Vec<_>>();
    assert_eq!(decoded_ts, vec![3, 4]);
    let encoded_ts = seen
        .iter()
        .filter(|(_, _, _, _, op)| *op == "encode")
        .map(|(_, ts, _, _, _)| *ts)
        .collect::<Vec<_>>();
    assert_eq!(encoded_ts, vec![3, 4]);

    let live_store = open_store(&paths.live);
    assert_eq!(
        live_store.load_from("auth", 0).expect("live rows"),
        vec![
            (1_u64, b"v2:ok-1".to_vec()),
            (2_u64, b"v2:ok-2".to_vec()),
            (3_u64, b"v2:fail-3".to_vec()),
            (4_u64, b"v2:ok-4".to_vec()),
        ]
    );
    verify_migration_artifacts(live_store.env(), &resuming_codec, &auth)
        .expect("verify resumed artifacts");
}

#[test]
fn run_closing_store_closes_live_handle_before_promoting_shadow() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let live_store = open_store(&paths.live);
    assert_eq!(
        live_store.load_from("auth", 0).expect("live rows"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
    verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify artifacts");
}

// ============================================================================
// Adversarial & Non-Happy-Path Tests for 16-Byte Dictionary-Interned Engine
// ============================================================================

fn assert_all_entrypoints_fail_validation(
    store: &LmdbTimeseriesStore,
    paths: &TestPaths,
    series_keys: &[&str],
    registry: &MigrationRegistry,
    label: &str,
) {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let fp_err = compute_source_fingerprint(store.env())
        .expect_err(&format!("{label}: compute_source_fingerprint must fail"));
    assert!(
        matches!(fp_err, MigrationError::Validation(_)),
        "{label}: {fp_err:?}"
    );

    let dry_err = make_runner(
        registry,
        store,
        paths,
        series_keys,
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err(&format!("{label}: dry_run must fail"));
    assert!(
        matches!(dry_err, MigrationError::Validation(_)),
        "{label}: {dry_err:?}"
    );

    let run_err = commit_runner_for_test(
        make_runner(
            registry,
            store,
            paths,
            series_keys,
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err(&format!("{label}: run must fail"));
    assert!(
        matches!(run_err, MigrationError::Validation(_)),
        "{label}: {run_err:?}"
    );

    let verify_err = verify_migration_artifacts(store.env(), &codec, &auth)
        .expect_err(&format!("{label}: verify_migration_artifacts must fail"));
    assert!(
        matches!(verify_err, MigrationError::Validation(_)),
        "{label}: {verify_err:?}"
    );
}

#[test]
fn orphan_and_malformed_payload_keys_fail_closed_everywhere() {
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let cases = [
        ("orphan_series_id_999", sample_key_16(999, 100).to_vec()),
        ("zero_series_id", sample_key_16(0, 100).to_vec()),
        ("short_15_byte_key", vec![1_u8; 15]),
        ("long_17_byte_key", vec![1_u8; 17]),
    ];

    for (label, bad_key) in cases {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            let db = store
                .env()
                .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some("ts"))
                .expect("open ts")
                .expect("ts db");
            db.put(&mut wtxn, bad_key.as_slice(), b"corrupt")
                .expect("inject bad key");
            wtxn.commit().expect("commit");
        }
        assert_all_entrypoints_fail_validation(&store, &paths, &["auth"], &registry, label);
    }
}

#[test]
fn corrupt_dictionary_bijection_fails_closed_in_source_and_migrated_envs() {
    type CorruptFn =
        fn(&heed::Database<heed::types::Bytes, heed::types::Bytes>, &mut heed::RwTxn<'_>, u32);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let cases: [(&str, CorruptFn); 4] = [
        ("s2i_without_i2s", |meta, wtxn, db_id| {
            meta.put(
                wtxn,
                s2i_meta_key(db_id, "dangling_s2i").as_slice(),
                &77_u64.to_be_bytes(),
            )
            .expect("put dangling s2i");
        }),
        ("i2s_without_s2i", |meta, wtxn, db_id| {
            meta.put(wtxn, i2s_meta_key(db_id, 88).as_slice(), b"dangling_i2s")
                .expect("put dangling i2s");
        }),
        ("s2i_i2s_disagreement", |meta, wtxn, db_id| {
            let id = u64::from_be_bytes(
                meta.get(wtxn, s2i_meta_key(db_id, "auth").as_slice())
                    .expect("get s2i")
                    .expect("auth id")
                    .try_into()
                    .unwrap(),
            );
            meta.put(wtxn, i2s_meta_key(db_id, id).as_slice(), b"tampered_name")
                .expect("tamper i2s");
        }),
        ("ni2_rewound", |meta, wtxn, db_id| {
            meta.put(wtxn, ni2_meta_key(db_id).as_slice(), &1_u64.to_le_bytes())
                .expect("rewind ni2");
        }),
    ];

    for (label, corrupt) in cases {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        let db_id = read_db_id(store.env(), "ts");
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            let meta_db = store
                .env()
                .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(META_DB_NAME))
                .expect("open meta")
                .expect("meta db");
            corrupt(&meta_db, &mut wtxn, db_id);
            wtxn.commit().expect("commit");
        }
        assert_all_entrypoints_fail_validation(&store, &paths, &["auth"], &registry, label);
    }
}

#[test]
fn canonical_source_fingerprint_is_independent_of_series_id_assignment_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store_a = open_store(&dir.path().join("live_a"));
    store_a
        .replace_history("zeta", vec![(10_u64, b"z1".as_slice()), (20, b"z2")])
        .expect("a zeta");
    store_a
        .replace_history("alpha", vec![(1_u64, b"a1".as_slice()), (2, b"a2")])
        .expect("a alpha");

    let store_b = open_store(&dir.path().join("live_b"));
    store_b
        .replace_history("alpha", vec![(1_u64, b"a1".as_slice()), (2, b"a2")])
        .expect("b alpha");
    store_b
        .replace_history("zeta", vec![(10_u64, b"z1".as_slice()), (20, b"z2")])
        .expect("b zeta");

    let read_id = |store: &LmdbTimeseriesStore, series: &str| -> u64 {
        let db_id = read_db_id(store.env(), "ts");
        let rtxn = store.env().read_txn().expect("rtxn");
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
            .expect("open meta")
            .expect("meta db");
        u64::from_be_bytes(
            meta_db
                .get(&rtxn, s2i_meta_key(db_id, series).as_slice())
                .expect("get")
                .expect("id")
                .try_into()
                .unwrap(),
        )
    };
    assert_ne!(read_id(&store_a, "alpha"), read_id(&store_b, "alpha"));
    assert_eq!(
        compute_source_fingerprint(store_a.env()).expect("fp_a"),
        compute_source_fingerprint(store_b.env()).expect("fp_b")
    );
}

struct RenameAndSplit0To1;

impl Migration for RenameAndSplit0To1 {
    const FROM: u32 = 0;
    const TO: u32 = 1;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        match input.series_key {
            "legacy_metric" => {
                let mut val = b"renamed:".to_vec();
                val.extend_from_slice(input.plain);
                out.push("v2::metric", input.timestamp, val);
            }
            "raw_split" => {
                for suffix in ["a", "b", "c"] {
                    let mut val = format!("split-{suffix}:").into_bytes();
                    val.extend_from_slice(input.plain);
                    out.push(format!("split::{suffix}"), input.timestamp, val);
                }
            }
            _ => out.push_same_key(input, input.plain.to_vec()),
        }
        Ok(())
    }
}

struct Merge1To2;

impl Migration for Merge1To2 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        match input.series_key {
            "merge_src_1" | "merge_src_2" => {
                let mut val = format!("{}:", input.series_key).into_bytes();
                val.extend_from_slice(input.plain);
                out.push("merged_metric", input.timestamp, val);
            }
            other => out.push(other, input.timestamp, input.plain.to_vec()),
        }
        Ok(())
    }
}

#[test]
fn multi_step_rename_split_merge_and_post_migration_circular_writes() {
    let paths = TestPaths::new();
    let store = open_store(&paths.live);
    store
        .replace_history("legacy_metric", vec![(10_u64, b"m10".as_slice())])
        .expect("seed legacy");
    store
        .replace_history("raw_split", vec![(20_u64, b"s20".as_slice())])
        .expect("seed split");
    store
        .replace_history(
            "merge_src_1",
            vec![(1_u64, b"a1".as_slice()), (3_u64, b"a3".as_slice())],
        )
        .expect("seed merge 1");
    store
        .replace_history("merge_src_2", vec![(2_u64, b"b2".as_slice())])
        .expect("seed merge 2");

    let registry = MigrationRegistry::new()
        .add::<RenameAndSplit0To1>()
        .add::<Merge1To2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let report = run_closing(
        &registry,
        store,
        &paths,
        &["legacy_metric", "raw_split", "merge_src_1", "merge_src_2"],
        0,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .expect("multi-step rename/split/merge migration");
    assert_eq!((report.records_in, report.records_out), (5, 7));

    let circular_store = LmdbTimeseriesStore::open(
        &paths.live,
        StoreConfig::new("ts", RotationPolicy::Circular { max_count: 3 }),
        "post-migration-circular",
    )
    .expect("reopen circular");
    verify_migration_artifacts(circular_store.env(), &codec, &auth).expect("verify artifacts");

    {
        let db_id = read_db_id(circular_store.env(), "ts");
        let rtxn = circular_store.env().read_txn().expect("rtxn");
        let meta_db = circular_store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some(META_DB_NAME))
            .expect("open meta")
            .expect("meta db");
        let read_count = |series: &str| -> u64 {
            let id = u64::from_be_bytes(
                meta_db
                    .get(&rtxn, s2i_meta_key(db_id, series).as_slice())
                    .expect("get s2i")
                    .expect("id")
                    .try_into()
                    .unwrap(),
            );
            u64::from_le_bytes(
                meta_db
                    .get(&rtxn, sc3_meta_key(db_id, id).as_slice())
                    .expect("get sc3")
                    .expect("sc3 present")
                    .try_into()
                    .unwrap(),
            )
        };
        assert_eq!(read_count("v2::metric"), 1);
        assert_eq!(read_count("split::a"), 1);
        assert_eq!(read_count("split::b"), 1);
        assert_eq!(read_count("split::c"), 1);
        assert_eq!(read_count("merged_metric"), 3);
    }

    assert_eq!(
        circular_store.load_from("v2::metric", 0).expect("renamed"),
        vec![(10_u64, b"renamed:m10".to_vec())]
    );
    assert_eq!(
        circular_store.load_from("split::a", 0).expect("split a"),
        vec![(20_u64, b"split-a:s20".to_vec())]
    );
    assert_eq!(
        circular_store.load_from("split::b", 0).expect("split b"),
        vec![(20_u64, b"split-b:s20".to_vec())]
    );
    assert_eq!(
        circular_store.load_from("split::c", 0).expect("split c"),
        vec![(20_u64, b"split-c:s20".to_vec())]
    );
    assert_eq!(
        circular_store
            .load_from("merged_metric", 0)
            .expect("merged"),
        vec![
            (1_u64, b"merge_src_1:a1".to_vec()),
            (2_u64, b"merge_src_2:b2".to_vec()),
            (3_u64, b"merge_src_1:a3".to_vec()),
        ]
    );

    circular_store
        .upsert_sample("merged_metric", 4_u64, b"new4", |_| Ok(()))
        .expect("append merged");
    assert_eq!(
        circular_store
            .load_from("merged_metric", 0)
            .expect("merged after circular eviction"),
        vec![
            (2_u64, b"merge_src_2:b2".to_vec()),
            (3_u64, b"merge_src_1:a3".to_vec()),
            (4_u64, b"new4".to_vec()),
        ]
    );

    circular_store
        .upsert_sample("brand_new_series", 100_u64, b"hello", |_| Ok(()))
        .expect("insert brand new series");
    assert_eq!(
        circular_store
            .load_from("brand_new_series", 0)
            .expect("brand new"),
        vec![(100_u64, b"hello".to_vec())]
    );
    assert_eq!(
        circular_store
            .load_from("v2::metric", 0)
            .expect("still intact"),
        vec![(10_u64, b"renamed:m10".to_vec())]
    );
}

#[test]
fn merge_collision_fails_closed_leaving_live_untouched() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[
            ("merge_src_1", vec![(42_u64, b"one".as_slice())]),
            ("merge_src_2", vec![(42_u64, b"two".as_slice())]),
        ],
        1,
    );
    let store = open_store(&paths.live);
    let registry = MigrationRegistry::new().add::<Merge1To2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let err = commit_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &["merge_src_1", "merge_src_2"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("colliding merge must fail");
    assert!(err.to_string().contains("duplicate destination"), "{err}");
    assert_eq!(
        store.load_from("merge_src_1", 0).expect("live intact 1"),
        vec![(42_u64, b"one".to_vec())]
    );
    assert_eq!(
        store.load_from("merge_src_2", 0).expect("live intact 2"),
        vec![(42_u64, b"two".to_vec())]
    );
}

#[test]
fn resumable_checkpoint_at_u64_max_boundary_advances_cleanly_to_next_series() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[
            (
                "alpha",
                vec![(0_u64, b"a-min".as_slice()), (u64::MAX, b"a-max")],
            ),
            (
                "beta",
                vec![
                    (0_u64, b"fail-b-min".as_slice()),
                    (1_u64, b"b-mid"),
                    (u64::MAX, b"b-max"),
                ],
            ),
        ],
        1,
    );
    let store = open_store(&paths.live);

    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    assert!(
        commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["alpha", "beta"],
                1,
                2,
                &failing_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err("fails on beta ts=0 after alpha ts=u64::MAX checkpoint")
        .to_string()
        .contains("decode failed")
    );

    let resuming_codec = AadRecordingCodec::default();
    let report = run_resumable_closing(
        &registry,
        store,
        &paths,
        &["alpha", "beta"],
        1,
        2,
        &resuming_codec,
        &resuming_codec,
        &auth,
        run_policy(),
    )
    .expect("resume past u64::MAX checkpoint must succeed cleanly");
    assert_eq!((report.records_in, report.records_out), (5, 5));

    let decoded_on_resume = resuming_codec
        .seen()
        .into_iter()
        .filter(|(_, _, _, epoch, op)| *epoch == 1 && *op == "decode")
        .map(|(series, ts, _, _, _)| (series, ts))
        .collect::<Vec<_>>();
    assert_eq!(
        decoded_on_resume,
        vec![
            ("beta".to_string(), 0),
            ("beta".to_string(), 1),
            ("beta".to_string(), u64::MAX),
        ]
    );

    let live_store = open_store(&paths.live);
    verify_migration_artifacts(live_store.env(), &resuming_codec, &auth).expect("verify");
    assert_eq!(
        live_store.load_from("alpha", 0).expect("alpha"),
        vec![
            (0_u64, b"v2:a-min".to_vec()),
            (u64::MAX, b"v2:a-max".to_vec()),
        ]
    );
    assert_eq!(
        live_store.load_from("beta", 0).expect("beta"),
        vec![
            (0_u64, b"v2:fail-b-min".to_vec()),
            (1_u64, b"v2:b-mid".to_vec()),
            (u64::MAX, b"v2:b-max".to_vec()),
        ]
    );
}

#[test]
fn resumable_rejects_corrupt_checkpoint_last_key() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[
            (
                "alpha",
                vec![
                    (1_u64, b"ok-1".as_slice()),
                    (2_u64, b"ok-2"),
                    (3_u64, b"fail-3"),
                ],
            ),
            ("beta", vec![(1_u64, b"b1".as_slice())]),
        ],
        1,
    );
    let store = open_store(&paths.live);
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    assert!(
        commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["alpha", "beta"],
                1,
                2,
                &failing_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err("initial failure")
        .to_string()
        .contains("decode failed")
    );

    let ok_codec = AadRecordingCodec::default();
    for (new_key, needle) in [
        (vec![1_u8; 15], "last_key length 15"),
        (sample_key_16(999, 1).to_vec(), "outside series bounds"),
    ] {
        tamper_checkpoint(&paths.shadow, |orig| {
            let orig_key_len = u32::from_le_bytes(orig[36..40].try_into().unwrap()) as usize;
            let tail = orig[40 + orig_key_len..].to_vec();
            orig.truncate(28);
            orig.extend_from_slice(&0_u64.to_le_bytes());
            orig.extend_from_slice(&(new_key.len() as u32).to_le_bytes());
            orig.extend_from_slice(&new_key);
            orig.extend_from_slice(&tail);
        });
        let err = commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["alpha", "beta"],
                1,
                2,
                &ok_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err("corrupt last_key must fail");
        assert!(err.to_string().contains(needle), "unexpected error: {err}");
    }
}

#[test]
fn resumable_rejects_checkpoint_pointing_to_unmapped_series() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let series_keys = ["alpha", "beta", "empty_unmapped"];
    seed_store_at_epoch(
        &paths.live,
        &[
            (
                "alpha",
                vec![
                    (1_u64, b"ok-1".as_slice()),
                    (2_u64, b"ok-2"),
                    (3_u64, b"fail-3"),
                ],
            ),
            ("beta", vec![(1_u64, b"b1".as_slice())]),
        ],
        1,
    );
    let store = open_store(&paths.live);
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    assert!(
        commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &series_keys,
                1,
                2,
                &failing_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err("initial failure")
        .to_string()
        .contains("decode failed")
    );

    tamper_checkpoint(&paths.shadow, |cp| {
        cp[28..36].copy_from_slice(&2_u64.to_le_bytes());
    });

    let ok_codec = AadRecordingCodec::default();
    let err = commit_resumable_runner_for_test(
        make_runner(
            &registry,
            &store,
            &paths,
            &series_keys,
            1,
            2,
            &ok_codec,
            &auth,
            run_policy(),
        ),
        store.clone(),
    )
    .expect_err("checkpoint pointing to unmapped series must fail");
    assert!(
        err.to_string().contains("unmapped series empty_unmapped"),
        "unexpected error: {err}"
    );
}

struct EmitKey<const KIND: u8>;

impl<const KIND: u8> Migration for EmitKey<KIND> {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        let key = match KIND {
            0 => "k".repeat(MAX_SERIES_KEY_BYTES),
            1 => "k".repeat(MAX_SERIES_KEY_BYTES + 1),
            2 => String::new(),
            _ => "bad\0key".to_string(),
        };
        out.push(key, input.timestamp, input.plain.to_vec());
        Ok(())
    }
}

#[test]
fn boundary_series_key_lengths_in_migration_output() {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    // Exact MAX_SERIES_KEY_BYTES (503) succeeds and verifies.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("src", vec![(7_u64, b"payload".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        let report = run_closing(
            &MigrationRegistry::new().add::<EmitKey<0>>(),
            store,
            &paths,
            &["src"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .expect("503-byte output key must succeed");
        assert_eq!(report.records_out, 1);
        let live_store = open_store(&paths.live);
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify 503-byte key");
        assert_eq!(
            live_store
                .load_from(&"k".repeat(MAX_SERIES_KEY_BYTES), 0)
                .expect("load 503"),
            vec![(7_u64, b"payload".to_vec())]
        );
    }

    for (label, registry) in [
        ("504_bytes", MigrationRegistry::new().add::<EmitKey<1>>()),
        ("empty_key", MigrationRegistry::new().add::<EmitKey<2>>()),
        ("nul_key", MigrationRegistry::new().add::<EmitKey<3>>()),
    ] {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("src", vec![(7_u64, b"intact".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        let err = commit_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["src"],
                1,
                2,
                &codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err(&format!("{label} must fail closed"));
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "{label}: {err:?}"
        );
        assert_eq!(
            store.load_from("src", 0).expect("live intact"),
            vec![(7_u64, b"intact".to_vec())]
        );
    }
}

#[cfg(feature = "migrations-test")]
struct FailAtDecodeIndexCodec {
    seen_source_decodes: AtomicUsize,
    fail_at: usize,
    failed_once: AtomicBool,
}

#[cfg(feature = "migrations-test")]
impl FailAtDecodeIndexCodec {
    fn new(fail_at: usize) -> Self {
        Self {
            seen_source_decodes: AtomicUsize::new(0),
            fail_at,
            failed_once: AtomicBool::new(false),
        }
    }
}

#[cfg(feature = "migrations-test")]
impl Codec for FailAtDecodeIndexCodec {
    fn decode(&self, raw: &[u8], aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        if aad.schema_epoch == 1 {
            let idx = self.seen_source_decodes.fetch_add(1, Ordering::SeqCst);
            if idx == self.fail_at && !self.failed_once.swap(true, Ordering::SeqCst) {
                return Err(CodecError::Message(format!("injected fail at {idx}")));
            }
        }
        Ok(raw.to_vec())
    }

    fn encode(&self, plain: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        Ok(plain.to_vec())
    }

    fn key_fingerprint(&self) -> [u8; 32] {
        [7; 32]
    }
}

#[cfg(feature = "migrations-test")]
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn prop_resumable_multi_series_matches_reference_after_mid_run_failure(
        batch_size in 1_usize..=7_usize,
        series_count in 1_usize..=5_usize,
        rows_per_series in proptest::collection::vec(
            proptest::collection::btree_map(
                prop_oneof![Just(0_u64), Just(u64::MAX), 1_u64..500_u64],
                proptest::collection::vec(any::<u8>(), 0..32),
                0..10,
            ),
            5,
        ),
        fail_seed in any::<usize>(),
    ) {
        let paths = TestPaths::new();
        let candidate_names = ["s0", "s0:child", "s1", "s2::nested", "s3"];
        let selected_names = &candidate_names[..series_count];

        let mut total_rows = 0_usize;
        let mut seed_data: Vec<SeedSeries<'_>> = Vec::with_capacity(series_count);
        let mut expected: std::collections::BTreeMap<String, Vec<(u64, Vec<u8>)>> =
            std::collections::BTreeMap::new();

        for (idx, &name) in selected_names.iter().enumerate() {
            let rows = rows_per_series[idx]
                .iter()
                .map(|(&ts, v)| (ts, v.as_slice()))
                .collect::<Vec<_>>();
            total_rows += rows.len();
            if !rows.is_empty() {
                expected.insert(
                    name.to_string(),
                    rows.iter()
                        .map(|&(ts, v)| {
                            let mut out = b"v2:".to_vec();
                            out.extend_from_slice(v);
                            out.extend_from_slice(b":v3");
                            (ts, out)
                        })
                        .collect(),
                );
            }
            seed_data.push((name, rows));
        }

        seed_store_at_epoch(&paths.live, &seed_data, 1);
        let store = open_store(&paths.live);
        let registry = MigrationRegistry::new().add::<V1ToV2>().add::<V2ToV3>();
        let auth = TestManifestAuth::default();
        let policy = RunnerPolicies {
            batch_size,
            fsync_every_batch: false,
            ..run_policy()
        };

        if total_rows > 0 {
            let fail_codec = FailAtDecodeIndexCodec::new(fail_seed % total_rows);
            let err = commit_resumable_runner_for_test(
                make_runner(
                    &registry,
                    &store,
                    &paths,
                    selected_names,
                    1,
                    3,
                    &fail_codec,
                    &auth,
                    policy.clone(),
                ),
                store.clone(),
            )
            .expect_err("injected mid-run failure must abort first run");
            prop_assert!(err.to_string().contains("decode failed"));
        }

        let ok_codec = AadRecordingCodec::default();
        let report = run_resumable_closing(
            &registry,
            store,
            &paths,
            selected_names,
            1,
            3,
            &ok_codec,
            &ok_codec,
            &auth,
            policy,
        )
        .expect("resumable completion must succeed");
        prop_assert_eq!(report.records_in, total_rows as u64);
        prop_assert_eq!(report.records_out, total_rows as u64);

        let live_store = open_store(&paths.live);
        let verified = verify_migration_artifacts(live_store.env(), &ok_codec, &auth)
            .expect("verify artifacts");
        prop_assert_eq!(verified.records_out, total_rows as u64);

        for &name in selected_names {
            let actual = live_store.load_from(name, 0).expect("load series");
            let want = expected.get(name).cloned().unwrap_or_default();
            prop_assert_eq!(actual, want, "mismatch for series {}", name);
        }
    }
}

struct AltKeyCodec(u8);

impl Codec for AltKeyCodec {
    fn decode(&self, raw: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        Ok(raw.to_vec())
    }

    fn encode(&self, plain: &[u8], _aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError> {
        Ok(plain.to_vec())
    }

    fn key_fingerprint(&self) -> [u8; 32] {
        [self.0; 32]
    }
}

#[test]
fn p0_3_recover_promoted_source_fails_closed_on_wrong_codec_or_auth_and_preserves_journal() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    assert!(paths.backup.exists());
    assert!(!paths.shadow.exists());
    let verified =
        verify_migration_artifacts(open_store(&paths.live).env(), &codec, &auth).expect("verified");
    let journal_path = write_test_journal(&paths, None, &verified.manifest.manifest_hash_hex(), "");

    // Wrong codec_out must fail closed and leave the journal intact.
    let wrong_codec = AltKeyCodec(0xFE);
    let err = recover_interrupted_migration(
        &paths.live,
        &paths.shadow,
        &paths.backup,
        &wrong_codec,
        &auth,
    )
    .expect_err("wrong codec must not roll back promoted source");
    assert!(
        err.to_string().contains("codec fingerprint mismatch"),
        "unexpected error: {err}"
    );
    assert!(journal_path.exists(), "journal must remain intact");

    // Wrong manifest_auth must fail closed and leave the journal intact.
    let wrong_auth = TestManifestAuth::new([0x77; 32]);
    let err = recover_interrupted_migration(
        &paths.live,
        &paths.shadow,
        &paths.backup,
        &codec,
        &wrong_auth,
    )
    .expect_err("wrong auth must not roll back promoted source");
    assert!(matches!(err, MigrationError::Auth { .. }), "{err:?}");
    assert!(journal_path.exists(), "journal must remain intact");

    // Retrying with the right keys rolls forward cleanly.
    assert_eq!(
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect("retry with right keys must roll forward"),
        CutoverRecoveryOutcome::RolledForward
    );
    assert!(!journal_path.exists());
    assert_eq!(
        open_store(&paths.live)
            .load_from("auth", 0)
            .expect("load promoted"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
}

#[test]
fn p0_3_migration_2_pre_cutover_crash_with_rotated_codec_rolls_back_cleanly() {
    let (paths, old_codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let new_codec = AltKeyCodec(0x55);
    let registry = MigrationRegistry::new().add::<V2ToV3>();
    let store = open_store(&paths.live);
    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &paths.shadow,
        backup_dir: &paths.backup,
        series_keys: &["auth"],
        source_epoch: 2,
        target_epoch: 3,
        codec_in: &old_codec,
        codec_out: &new_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect("build rotated-key shadow for migration #2");
    drop(store);

    // Simulate crash right after journal write, before rename(backup_dir, prev_dir).
    let missing_prev = paths.dir.path().join(".live.preupgrade.prev.42.1");
    let journal_path = write_test_journal(
        &paths,
        Some(&missing_prev),
        &report.manifest.manifest_hash_hex(),
        "",
    );
    assert_eq!(
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &old_codec, &auth)
            .expect("pre-cutover migration #2 crash must roll back even with old codec"),
        CutoverRecoveryOutcome::RolledBack
    );
    assert!(!journal_path.exists());
    verify_migration_artifacts(open_store(&paths.live).env(), &old_codec, &auth)
        .expect("migration #1 live store intact");
}

#[test]
fn p2_8_9_run_rejects_journal_manifest_rejects_unknown_field_and_creates_nested_shadow_parent() {
    // 1. Pre-existing cutover journal blocks MigrationRunner::run on raw &Env.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        let journal_path = write_test_journal(&paths, None, &"00".repeat(32), "");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
        let auth = TestManifestAuth::default();
        let err = commit_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err("commit run must reject pre-existing cutover journal");
        assert!(err.to_string().contains("cutover journal"), "{err}");
        assert!(journal_path.exists());
    }

    // 2. verify_migration_artifacts rejects unknown extra fields in .migration.manifest.
    {
        let (paths, codec, auth) =
            seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let manifest_path = paths.live.join(".migration.manifest");
        let mut contents = std::fs::read_to_string(&manifest_path).expect("read manifest");
        contents.push_str("unexpected_field=boom\n");
        std::fs::write(&manifest_path, contents).expect("tamper manifest");
        let err = verify_migration_artifacts(open_store(&paths.live).env(), &codec, &auth)
            .expect_err("unknown manifest field must fail");
        assert!(
            err.to_string().contains("unknown migration manifest field"),
            "{err}"
        );
    }

    // 3. run() with default validate_with_dry_run_first=true creates missing nested shadow parent.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let nested_shadow = paths.dir.path().join("nested/sub/live.shadow");
        let store = open_store(&paths.live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
        let auth = TestManifestAuth::default();
        let policies = RunnerPolicies {
            validate_with_dry_run_first: true,
            ..run_policy()
        };
        let report = MigrationRunner::run_closing_store(
            &registry,
            store,
            &nested_shadow,
            &paths.backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            policies,
        )
        .expect("run with nested missing shadow parent must succeed");
        assert_eq!(report.records_out, 1);
    }
}

#[test]
fn recover_promoted_source_with_missing_or_mismatched_manifest_fails_closed_via_audit_db() {
    let (paths, codec, auth) =
        seed_and_commit_v1_to_v2(&[("auth", vec![(1_u64, b"alice".as_slice())])]);
    let verified = {
        let store = open_store(&paths.live);
        let v = verify_migration_artifacts(store.env(), &codec, &auth).expect("verify promoted");
        store.prepare_for_closing().wait();
        v
    };

    // Simulate post-promotion crash on a subsequent migration (`prev_dir = Some(missing)`)
    // where `shadow_dir` was recreated and `.migration.manifest` in `source_dir` was deleted.
    std::fs::create_dir_all(&paths.shadow).expect("recreate shadow");
    let missing_prev = paths.dir.path().join(".live.preupgrade.prev.99.1");
    let journal_path = write_test_journal(
        &paths,
        Some(&missing_prev),
        &verified.manifest.manifest_hash_hex(),
        "",
    );
    let manifest_path = paths.live.join(".migration.manifest");
    let saved_manifest = std::fs::read(&manifest_path).expect("read manifest");
    std::fs::remove_file(&manifest_path).expect("delete manifest");

    let err = recover_interrupted_migration(
        &paths.live,
        &paths.shadow,
        &paths.backup,
        &codec,
        &auth,
    )
    .expect_err(
        "missing manifest on promoted source with matching LMDB audit hash must fail closed",
    );
    assert!(
        err.to_string()
            .contains("LMDB audit record matches journal manifest hash"),
        "unexpected error: {err}"
    );
    assert!(journal_path.exists(), "journal must remain intact");

    // Also test bitrotted manifest_hash= line inside `.migration.manifest` (valid hex, wrong hash).
    let saved_str = String::from_utf8(saved_manifest.clone()).expect("utf8 manifest");
    let real_hex = verified.manifest.manifest_hash_hex();
    let alt_hex = if let Some(rest) = real_hex.strip_prefix('0') {
        format!("f{rest}")
    } else {
        format!("0{}", &real_hex[1..])
    };
    let bitrotted = saved_str.replace(
        &format!("manifest_hash={real_hex}"),
        &format!("manifest_hash={alt_hex}"),
    );
    std::fs::write(&manifest_path, bitrotted).expect("write bitrotted manifest");
    let err2 =
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect_err("bitrotted manifest_hash on promoted source must fail closed");
    assert!(
        err2.to_string()
            .contains("LMDB audit record matches journal manifest hash"),
        "unexpected error: {err2}"
    );
    assert!(journal_path.exists(), "journal must remain intact");

    // Restoring intact manifest allows clean roll-forward cleanup.
    std::fs::write(&manifest_path, saved_manifest).expect("restore manifest");
    assert_eq!(
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect("roll forward once manifest restored"),
        CutoverRecoveryOutcome::RolledForward
    );
    assert!(!journal_path.exists());
}

#[test]
fn dry_run_refuses_overlapping_shadow_or_backup_when_cutover_journal_exists() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let store = open_store(&paths.live);
    let report = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect("initial dry_run builds shadow");
    let marker = paths.shadow.join("keep.marker");
    std::fs::write(&marker, b"unrecovered-shadow").expect("write marker");

    let _journal = write_test_journal(&paths, None, &report.manifest.manifest_hash_hex(), "");

    // dry_run targeting journal.shadow_dir must fail closed BEFORE wiping shadow_dir!
    let err = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err("dry_run must refuse overwriting journal.shadow_dir");
    assert!(err.to_string().contains("overlaps"), "got {err}");
    assert!(marker.exists(), "journal shadow_dir must not be deleted");

    // dry_run targeting an isolated scratch shadow_dir is permitted.
    let scratch_shadow = paths.dir.path().join("isolated.dry.shadow");
    MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &scratch_shadow,
        backup_dir: &paths.backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect("isolated scratch shadow dry_run succeeds");
}

#[cfg(unix)]
#[test]
fn prepare_and_build_and_recover_reject_in_process_open_shadow_and_backup() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let live_store = open_store(&paths.live);

    // 1. Open store on shadow_dir blocks dry_run and run without unlinking shadow_dir.
    let open_shadow = open_store(&paths.shadow);
    let err_dry = make_runner(
        &registry,
        &live_store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .dry_run()
    .expect_err("in-process open shadow must be rejected");
    assert!(
        err_dry
            .to_string()
            .contains("overlaps live in-process LMDB environment"),
        "got {err_dry}"
    );
    assert!(paths.shadow.join("data.mdb").exists());
    open_shadow.prepare_for_closing().wait();

    // 2. Open store on backup_dir blocks commit run and recover_interrupted_migration.
    let open_backup = open_store(&paths.backup);
    let err_run = make_runner(
        &registry,
        &live_store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .run()
    .expect_err("in-process open backup must be rejected");
    assert!(
        err_run
            .to_string()
            .contains("overlaps live in-process LMDB environment"),
        "got {err_run}"
    );

    live_store.prepare_for_closing().wait();
    let _journal = write_test_journal(&paths, None, &"11".repeat(32), "");
    let err_rec =
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect_err("recover must reject in-process open backup");
    assert!(
        err_rec
            .to_string()
            .contains("overlaps live in-process LMDB environment"),
        "got {err_rec}"
    );
    open_backup.prepare_for_closing().wait();
}

#[test]
fn journal_gates_propagate_non_not_found_io_errors_and_validate_prev_dir() {
    let paths = TestPaths::new();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    // 1. Place a regular file at `not_a_dir` so `<not_a_dir>/live` yields sibling journal
    // `<not_a_dir>/.live.migration.journal`, triggering `ENOTDIR` (not `NotFound`) on stat.
    #[cfg(unix)]
    {
        let blocker_file = paths.dir.path().join("file_not_dir");
        std::fs::write(&blocker_file, b"regular-file").expect("write file");
        let impossible_source = blocker_file.join("live");
        let open_err = LmdbTimeseriesStore::open(
            &impossible_source,
            StoreConfig::new("ts", RotationPolicy::Forever),
            "enotdir-open",
        )
        .expect_err("ENOTDIR on journal check must fail open");
        assert!(
            matches!(open_err, shared_lmdb::LmdbError::Io { .. }),
            "{open_err:?}"
        );

        let rec_err = recover_interrupted_migration(
            &impossible_source,
            &paths.shadow,
            &paths.backup,
            &codec,
            &auth,
        )
        .expect_err("ENOTDIR on journal check must propagate MigrationError::Io");
        assert!(matches!(rec_err, MigrationError::Io { .. }), "{rec_err:?}");
    }

    #[cfg(windows)]
    {
        let blocker_file = paths.dir.path().join("file_not_dir");
        std::fs::write(&blocker_file, b"regular-file").expect("write file");
        let impossible_source = blocker_file.join("live");
        let rec_err = recover_interrupted_migration(
            &impossible_source,
            &paths.shadow,
            &paths.backup,
            &codec,
            &auth,
        )
        .expect_err("non-directory parent on journal check must fail closed on Windows");
        assert!(
            matches!(rec_err, MigrationError::Validation(_)),
            "{rec_err:?}"
        );
    }

    // 2. Cutover journal with `prev_dir` outside `backup_dir`'s parent must fail closed.
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let outside_sub = paths.dir.path().join("outside_parent");
    std::fs::create_dir_all(&outside_sub).expect("create outside");
    let rogue_prev = outside_sub.join("rogue_prev");
    std::fs::create_dir_all(&rogue_prev).expect("create rogue prev");
    std::fs::write(rogue_prev.join("precious"), b"do-not-delete").expect("write marker");
    let journal_path = write_test_journal(&paths, Some(&rogue_prev), &"22".repeat(32), "");

    let err =
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect_err("rogue prev_dir outside backup parent must be rejected");
    assert!(
        err.to_string()
            .contains("must reside in backup parent directory"),
        "got {err}"
    );
    assert!(rogue_prev.join("precious").exists());
    assert!(journal_path.exists());
}

#[cfg(unix)]
#[test]
fn recover_interrupted_migration_rejects_symlink_shadow_and_backup() {
    let paths = TestPaths::new();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let real_shadow = paths.dir.path().join("real_shadow");
    let real_backup = paths.dir.path().join("real_backup");
    std::fs::create_dir_all(&real_shadow).expect("create real_shadow");
    std::fs::create_dir_all(&real_backup).expect("create real_backup");
    std::os::unix::fs::symlink(&real_shadow, &paths.shadow).expect("symlink shadow");
    std::os::unix::fs::symlink(&real_backup, &paths.backup).expect("symlink backup");

    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let err =
        recover_interrupted_migration(&paths.live, &paths.shadow, &real_backup, &codec, &auth)
            .expect_err("symlink shadow_dir must be rejected by recovery");
    assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");

    let err =
        recover_interrupted_migration(&paths.live, &real_shadow, &paths.backup, &codec, &auth)
            .expect_err("symlink backup_dir must be rejected by recovery");
    assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
}

#[cfg(unix)]
#[test]
fn recover_interrupted_migration_handles_dangling_source_symlink_roll_forward_and_back() {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<V1ToV2>();

    // Roll-forward case: source_dir is a symlink whose target was renamed to backup before crash.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let link_dir = paths.dir.path().join("live_symlink");
        std::os::unix::fs::symlink(&paths.live, &link_dir).expect("create symlink");

        let report = {
            let store = open_store(&paths.live);
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &codec,
                &auth,
                run_policy(),
            )
            .dry_run()
            .expect("build shadow")
        };

        std::fs::rename(&paths.live, &paths.backup).expect("simulate live -> backup rename");
        assert!(
            std::fs::symlink_metadata(&link_dir)
                .expect("lstat link")
                .file_type()
                .is_symlink()
        );
        assert!(
            !link_dir.exists(),
            "link_dir should be dangling mid-cutover"
        );
        let journal_path =
            write_test_journal(&paths, None, &report.manifest.manifest_hash_hex(), "");

        assert_eq!(
            recover_interrupted_migration(&link_dir, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("recover roll-forward through dangling symlink"),
            CutoverRecoveryOutcome::RolledForward
        );
        assert!(!journal_path.exists());
        assert!(
            std::fs::symlink_metadata(&link_dir)
                .expect("lstat link after recovery")
                .file_type()
                .is_symlink()
        );
        let live_store = open_store(&link_dir);
        assert_eq!(
            live_store.load_from("auth", 0).expect("live rows"),
            vec![(1_u64, b"v2:alice".to_vec())]
        );
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify rolled forward");
    }

    // Roll-back case: source_dir is a dangling symlink and shadow is incomplete.
    {
        let paths = TestPaths::new();
        let prev = paths.dir.path().join(".live.preupgrade.prev.1.1");
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"orig".as_slice())])],
            1,
        );
        let link_dir = paths.dir.path().join("live_symlink");
        std::os::unix::fs::symlink(&paths.live, &link_dir).expect("create symlink");

        std::fs::create_dir_all(&prev).expect("create prev dir");
        std::fs::write(prev.join("marker"), "old-backup").expect("prev marker");
        std::fs::create_dir_all(&paths.shadow).expect("create incomplete shadow");
        std::fs::write(paths.shadow.join(".in_progress"), "incomplete").expect("sentinel");
        std::fs::rename(&paths.live, &paths.backup).expect("simulate live -> backup");
        assert!(
            !link_dir.exists(),
            "link_dir should be dangling mid-cutover"
        );

        let journal_path = write_test_journal(&paths, Some(&prev), &"00".repeat(32), "");

        assert_eq!(
            recover_interrupted_migration(&link_dir, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("recover rollback through dangling symlink"),
            CutoverRecoveryOutcome::RolledBack
        );
        assert!(!journal_path.exists());
        assert_eq!(
            std::fs::read_to_string(paths.backup.join("marker")).expect("restored prev backup"),
            "old-backup"
        );
        assert_eq!(
            open_store(&link_dir)
                .load_from("auth", 0)
                .expect("restored via symlink"),
            vec![(1_u64, b"orig".to_vec())]
        );
    }

    // Symlink cycle must be rejected with Validation.
    {
        let paths = TestPaths::new();
        let cyc_a = paths.dir.path().join("cyc_a");
        let cyc_b = paths.dir.path().join("cyc_b");
        std::os::unix::fs::symlink(&cyc_b, &cyc_a).expect("symlink a->b");
        std::os::unix::fs::symlink(&cyc_a, &cyc_b).expect("symlink b->a");

        let err =
            recover_interrupted_migration(&cyc_a, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("symlink cycle must be rejected");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for symlink cycle, got {err:?}"
        );
    }
}

#[cfg(unix)]
#[test]
fn migration_lockfile_rejects_fifo_and_symlinks_and_enforces_0600_mode() {
    use std::os::unix::fs::PermissionsExt;

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    // Newly created `.migration.lock` on Unix must have mode 0o600.
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let _ = std::fs::remove_file(paths.lock());
        let store = open_store(&paths.live);
        make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .dry_run()
        .expect("dry_run creates lockfile");
        let mode = std::fs::symlink_metadata(paths.lock())
            .expect("stat lockfile")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "lockfile mode must be 0o600, got {mode:04o}");
    }

    // FIFO, live symlink, and dangling symlink at `.live.migration.lock` must fail closed
    // immediately without hanging in MigrationRunner and recover_interrupted_migration.
    for kind in ["fifo", "live_symlink", "dangling_symlink"] {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let store = open_store(&paths.live);
        let lock_path = paths.lock();
        let _ = std::fs::remove_file(&lock_path);
        let dangling_target = paths.dir.path().join("must_never_exist");
        match kind {
            "fifo" => {
                let c_path =
                    std::ffi::CString::new(lock_path.as_os_str().as_encoded_bytes()).expect("cstr");
                let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
                assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
            }
            "live_symlink" => {
                let target = paths.dir.path().join("real_lock_target");
                std::fs::write(&target, b"").expect("write target");
                std::os::unix::fs::symlink(&target, &lock_path).expect("symlink live");
            }
            "dangling_symlink" => {
                std::os::unix::fs::symlink(&dangling_target, &lock_path).expect("symlink dangling");
            }
            _ => unreachable!(),
        }

        let dry_err = make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .dry_run()
        .expect_err("non-regular lockfile must fail dry_run");
        assert!(
            matches!(dry_err, MigrationError::Validation(_)),
            "kind={kind}: expected Validation on dry_run, got {dry_err:?}"
        );

        let rec_err =
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("non-regular lockfile must fail recovery");
        assert!(
            matches!(rec_err, MigrationError::Validation(_)),
            "kind={kind}: expected Validation on recovery, got {rec_err:?}"
        );

        let commit_err = run_closing(
            &registry,
            store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .expect_err("non-regular lockfile must fail commit");
        assert!(
            matches!(commit_err, MigrationError::Validation(_)),
            "kind={kind}: expected Validation on commit, got {commit_err:?}"
        );

        if kind == "dangling_symlink" {
            assert!(
                !dangling_target.exists(),
                "dangling symlink target must not be created"
            );
        }
    }
}

#[test]
fn dry_run_acquires_shared_lock_allowing_concurrent_store_opens_while_blocking_commit() {
    struct SharedLockProbeSink {
        lock_path: PathBuf,
        live_dir: PathBuf,
        backup_dir: PathBuf,
        probed: AtomicBool,
    }

    impl ProgressSink for SharedLockProbeSink {
        fn on_event(&self, event: ProgressEvent<'_>) {
            if matches!(event, ProgressEvent::Started { .. }) {
                let lock_file = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&self.lock_path)
                    .expect("open lock during dry_run");
                // Exclusive lock must fail with WouldBlock while dry_run holds shared lock.
                assert!(
                    matches!(lock_file.try_lock(), Err(std::fs::TryLockError::WouldBlock)),
                    "dry_run must block exclusive lock acquisition"
                );
                // Shared lock must succeed concurrently while dry_run holds shared lock.
                lock_file
                    .try_lock_shared()
                    .expect("shared lock must succeed alongside active dry_run");
                drop(lock_file);

                // Recovery requires an exclusive lock and must see Locked during dry_run
                // (use a distinct shadow path so the open-shadow-env guard does not preempt the lock).
                let codec = AadRecordingCodec::default();
                let auth = TestManifestAuth::default();
                let other_shadow = self.live_dir.with_file_name("other.shadow");
                let rec_err = recover_interrupted_migration(
                    &self.live_dir,
                    &other_shadow,
                    &self.backup_dir,
                    &codec,
                    &auth,
                )
                .expect_err("recovery must be blocked while dry_run holds shared lock");
                assert!(matches!(rec_err, MigrationError::Locked(_)), "{rec_err:?}");

                self.probed.store(true, Ordering::Release);
            }
        }
    }

    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let store = open_store(&paths.live);
    let sink = SharedLockProbeSink {
        lock_path: paths.lock(),
        live_dir: paths.live.clone(),
        backup_dir: paths.backup.clone(),
        probed: AtomicBool::new(false),
    };
    let mut runner = make_runner(
        &registry,
        &store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    );
    runner.progress = Some(&sink);
    runner.dry_run().expect("dry_run succeeds");
    assert!(
        sink.probed.load(Ordering::Acquire),
        "SharedLockProbeSink must have observed ProgressEvent::Started"
    );
    store.prepare_for_closing().wait();

    // Hold a shared lock on `.live.migration.lock` (matching dry_run) and verify live
    // store opens (LmdbTimeseriesStore::open, LmdbMultiDbStore::open, open_existing_read_only)
    // all succeed concurrently while an exclusive Commit migration still returns Locked.
    let shared_lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(paths.lock())
        .expect("open lock");
    shared_lock.try_lock_shared().expect("acquire shared lock");

    let ts_store = open_store(&paths.live);
    assert_eq!(
        ts_store
            .load_from("auth", 0)
            .expect("load under shared lock"),
        vec![(1_u64, b"alice".to_vec())]
    );
    let commit_err = run_closing(
        &registry,
        ts_store,
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .expect_err("commit migration must fail with Locked while shared dry_run lock is held");
    assert!(
        matches!(commit_err, MigrationError::Locked(_)),
        "expected Locked on commit, got {commit_err:?}"
    );

    let multi_rw = LmdbMultiDbStore::open(
        &paths.live,
        MultiDbStoreConfig::new(["ts"]),
        "shared-lock-multi-rw",
    )
    .expect("LmdbMultiDbStore::open must succeed under shared dry_run lock");
    multi_rw.prepare_for_closing().wait();

    let multi_ro = LmdbMultiDbStore::open_existing_read_only(
        &paths.live,
        MultiDbStoreConfig::new(["ts"]).with_on_disk_map_size(),
        "shared-lock-multi-ro",
    )
    .expect("LmdbMultiDbStore::open_existing_read_only must succeed under shared dry_run lock");
    multi_ro.prepare_for_closing().wait();
}

static COUNTING_TRANSFORM_CALLS: AtomicUsize = AtomicUsize::new(0);

struct CountingV1ToV2;

impl Migration for CountingV1ToV2 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        COUNTING_TRANSFORM_CALLS.fetch_add(1, Ordering::Relaxed);
        let mut next = b"v2:".to_vec();
        next.extend_from_slice(input.plain);
        out.push_same_key(input, next);
        Ok(())
    }
}

#[test]
fn commit_with_incomplete_series_keys_fails_before_dry_run_preflight_and_transform() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<CountingV1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[
            ("auth", vec![(1_u64, b"alice".as_slice())]),
            ("billing", vec![(2_u64, b"bob".as_slice())]),
        ],
        1,
    );
    let store = open_store(&paths.live);

    let before_calls = COUNTING_TRANSFORM_CALLS.load(Ordering::Relaxed);
    let mut policy = run_policy();
    policy.validate_with_dry_run_first = true;

    let err = run_closing(
        &registry,
        store,
        &paths,
        &["auth"], // omits "billing"
        1,
        2,
        &codec,
        &auth,
        policy,
    )
    .expect_err("incomplete series_keys on commit must fail immediately");
    assert!(
        matches!(err, MigrationError::Validation(ref msg) if msg.contains("commit migrations must include every source record")),
        "unexpected error: {err:?}"
    );
    assert_eq!(
        COUNTING_TRANSFORM_CALLS.load(Ordering::Relaxed),
        before_calls,
        "incomplete commit must fail before invoking dry-run preflight or migration transform"
    );
    assert!(
        codec.seen().is_empty(),
        "incomplete commit must fail before decoding any source rows"
    );
}

static FANOUT_TRANSFORM_CALLS: AtomicUsize = AtomicUsize::new(0);

struct FanoutHugeManifestKeys;

impl Migration for FanoutHugeManifestKeys {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        FANOUT_TRANSFORM_CALLS.fetch_add(1, Ordering::Relaxed);
        let pad = "k".repeat(480);
        for idx in 0..1_000_u64 {
            let dest_key = format!("s{:04}_{:04}_{pad}", input.timestamp, idx);
            out.push(dest_key, input.timestamp, input.plain);
        }
        Ok(())
    }
}

#[test]
fn incremental_manifest_budget_fails_fast_during_build_before_shadow_validation() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<FanoutHugeManifestKeys>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let rows: Vec<(u64, &[u8])> = (0_u64..40).map(|ts| (ts, b"x".as_slice())).collect();
    seed_store_at_epoch(&paths.live, &[("fanout", rows)], 1);
    let store = open_store(&paths.live);

    let before_calls = FANOUT_TRANSFORM_CALLS.load(Ordering::Relaxed);
    let mut policy = run_policy();
    policy.validate_with_dry_run_first = false;
    policy.batch_size = 5;
    policy.target_map_size = Some(64 * 1024 * 1024);

    let err = make_runner(
        &registry,
        &store,
        &paths,
        &["fanout"],
        1,
        2,
        &codec,
        &auth,
        policy,
    )
    .dry_run()
    .expect_err("oversized distinct output_series_keys must fail fast during build");
    assert!(
        matches!(err, MigrationError::Validation(ref msg) if msg.contains("exceeds maximum control file size")),
        "unexpected error: {err:?}"
    );
    let calls = FANOUT_TRANSFORM_CALLS.load(Ordering::Relaxed) - before_calls;
    assert!(
        calls < 40,
        "expected fast-fail before scanning all 40 source rows, saw {calls} transform calls"
    );
    let target_decodes = codec
        .seen()
        .into_iter()
        .filter(|(_, _, _, epoch, op)| *epoch == 2 && *op == "decode")
        .count();
    assert_eq!(
        target_decodes, 0,
        "manifest budget failure must abort before validate_shadow_payloads runs"
    );
}

#[cfg(unix)]
#[test]
fn recover_rejects_symlink_prev_dir_without_touching_victim() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let report = run_closing(
        &registry,
        open_store(&paths.live),
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .expect("promote live");

    let victim_dir = paths.dir.path().join("victim_dir");
    std::fs::create_dir_all(&victim_dir).expect("create victim dir");
    let precious = victim_dir.join("precious.txt");
    std::fs::write(&precious, b"do-not-delete").expect("write precious file");

    let prev_link = paths.dir.path().join(".live.preupgrade.prev.1.1");
    std::os::unix::fs::symlink(&victim_dir, &prev_link).expect("symlink prev_link -> victim_dir");
    write_test_journal(
        &paths,
        Some(&prev_link),
        &report.manifest.manifest_hash_hex(),
        "",
    );

    let err =
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect_err("symlink prev_dir must be rejected");
    assert!(
        matches!(err, MigrationError::Validation(_)),
        "expected Validation, got {err:?}"
    );
    assert!(
        precious.exists(),
        "victim_dir/precious.txt must not be deleted"
    );
    assert_eq!(
        std::fs::read(&precious).expect("read precious"),
        b"do-not-delete"
    );
}

#[test]
fn recover_rolls_back_same_epoch_resize_pre_cutover_crashes() {
    let registry = MigrationRegistry::new();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    // Case 1: crash after backup -> prev, before live -> backup (H2 == H1).
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let mut policy_4m = run_policy();
        policy_4m.target_map_size = Some(4 * 1024 * 1024);
        let report1 = run_closing(
            &registry,
            open_store(&paths.live),
            &paths,
            &["auth"],
            1,
            1,
            &codec,
            &auth,
            policy_4m,
        )
        .expect("first identity resize 4 MiB");
        let marker = paths.backup.join("backup-marker.txt");
        std::fs::write(&marker, b"keep-backup").expect("write backup marker");

        let mut policy_8m = run_policy();
        policy_8m.target_map_size = Some(8 * 1024 * 1024);
        let report2 = {
            let store = open_store(&paths.live);
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                1,
                &codec,
                &auth,
                policy_8m,
            )
            .dry_run()
            .expect("second identity resize dry_run 8 MiB")
        };
        assert_eq!(
            report1.manifest.manifest_hash, report2.manifest.manifest_hash,
            "same-epoch identity resize produces identical manifest hash H2 == H1"
        );

        let prev = paths.dir.path().join(".live.preupgrade.prev.1.1");
        std::fs::rename(&paths.backup, &prev).expect("simulate backup -> prev");
        let journal = write_test_journal(
            &paths,
            Some(&prev),
            &report2.manifest.manifest_hash_hex(),
            "",
        );

        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("recover pre-cutover post-backup->prev"),
            CutoverRecoveryOutcome::RolledBack
        );
        assert!(marker.exists(), "backup marker must be restored");
        assert!(!prev.exists(), "prev dir must be restored to backup");
        assert!(!journal.exists(), "journal must be removed");
    }

    // Case 2: crash right after journal write, before backup -> prev (H2 == H1).
    {
        let paths = TestPaths::new();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        let mut policy_4m = run_policy();
        policy_4m.target_map_size = Some(4 * 1024 * 1024);
        let report1 = run_closing(
            &registry,
            open_store(&paths.live),
            &paths,
            &["auth"],
            1,
            1,
            &codec,
            &auth,
            policy_4m,
        )
        .expect("first identity resize 4 MiB");
        let marker = paths.backup.join("backup-marker.txt");
        std::fs::write(&marker, b"keep-backup").expect("write backup marker");

        let mut policy_8m = run_policy();
        policy_8m.target_map_size = Some(8 * 1024 * 1024);
        let report2 = {
            let store = open_store(&paths.live);
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                1,
                &codec,
                &auth,
                policy_8m,
            )
            .dry_run()
            .expect("second identity resize dry_run 8 MiB")
        };
        assert_eq!(
            report1.manifest.manifest_hash,
            report2.manifest.manifest_hash
        );

        let prev = paths.dir.path().join(".live.preupgrade.prev.1.2");
        let journal = write_test_journal(
            &paths,
            Some(&prev),
            &report2.manifest.manifest_hash_hex(),
            "",
        );

        assert_eq!(
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect("recover pre-cutover pre-backup->prev"),
            CutoverRecoveryOutcome::RolledBack
        );
        assert!(marker.exists(), "backup marker must be preserved");
        assert!(!prev.exists());
        assert!(!journal.exists(), "journal must be removed");
    }
}

#[test]
fn dry_run_registers_shadow_env_blocking_nested_dry_run_and_snapshot() {
    struct NestedDryRunSink<'a> {
        registry: &'a MigrationRegistry,
        store: &'a LmdbTimeseriesStore,
        shadow_dir: &'a Path,
        backup_dir: &'a Path,
        snapshot_dir: &'a Path,
        codec: &'a AadRecordingCodec,
        auth: &'a TestManifestAuth,
        nested_err: Mutex<Option<String>>,
        snapshot_err: Mutex<Option<String>>,
    }

    impl ProgressSink for NestedDryRunSink<'_> {
        fn on_event(&self, event: ProgressEvent<'_>) {
            if matches!(event, ProgressEvent::Started { .. }) {
                let err = MigrationRunner {
                    registry: self.registry,
                    source_env: self.store.env(),
                    shadow_dir: self.shadow_dir,
                    backup_dir: self.backup_dir,
                    series_keys: &["auth"],
                    source_epoch: 1,
                    target_epoch: 2,
                    codec_in: self.codec,
                    codec_out: self.codec,
                    manifest_auth: self.auth,
                    lossy_consent_verifier: None,
                    progress: None,
                    policies: run_policy(),
                }
                .dry_run()
                .expect_err("nested dry_run targeting open shadow_dir must fail");
                *self.nested_err.lock().expect("nested_err") = Some(format!("{err:?}"));

                let snap_store = LmdbMultiDbStore::open(
                    self.snapshot_dir,
                    MultiDbStoreConfig::new(["db1"]),
                    "snap-src",
                )
                .expect("open snap src");
                let snap_err = snap_store
                    .copy_env_image_fast(&self.shadow_dir.join("data.mdb"))
                    .expect_err("snapshot targeting open shadow_dir/data.mdb must fail");
                *self.snapshot_err.lock().expect("snapshot_err") = Some(format!("{snap_err:?}"));
            }
        }
    }

    let paths = TestPaths::new();
    let snap_dir = paths.dir.path().join("snap_src");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let store = open_store(&paths.live);
    let sink = NestedDryRunSink {
        registry: &registry,
        store: &store,
        shadow_dir: &paths.shadow,
        backup_dir: &paths.backup,
        snapshot_dir: &snap_dir,
        codec: &codec,
        auth: &auth,
        nested_err: Mutex::new(None),
        snapshot_err: Mutex::new(None),
    };

    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &paths.shadow,
        backup_dir: &paths.backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: Some(&sink),
        policies: run_policy(),
    }
    .dry_run()
    .expect("outer dry_run must still succeed");
    assert_eq!(report.records_out, 1);

    let nested_err = sink
        .nested_err
        .lock()
        .expect("lock")
        .clone()
        .expect("nested callback ran");
    assert!(
        nested_err.contains("Validation"),
        "expected nested dry_run Validation error, got {nested_err}"
    );
    let snapshot_err = sink
        .snapshot_err
        .lock()
        .expect("lock")
        .clone()
        .expect("snapshot callback ran");
    assert!(
        snapshot_err.contains("Validation"),
        "expected snapshot Validation error, got {snapshot_err}"
    );
}

fn encode_raw_checkpoint(
    phase: u8,
    records_in: u64,
    records_out: u64,
    batch_index: u64,
    series_idx: u64,
    last_key: &[u8],
) -> Vec<u8> {
    let mut out = vec![
        2, // CHECKPOINT_FORMAT_VERSION
        phase, 0, // lossy_consent_verified
        0, // dropped_any
    ];
    out.extend_from_slice(&records_in.to_le_bytes());
    out.extend_from_slice(&records_out.to_le_bytes());
    out.extend_from_slice(&batch_index.to_le_bytes());
    out.extend_from_slice(&series_idx.to_le_bytes());
    out.extend_from_slice(&(last_key.len() as u32).to_le_bytes());
    out.extend_from_slice(last_key);
    out.extend_from_slice(&0_u32.to_le_bytes()); // output_series_keys count
    out
}

#[test]
fn resumable_rejects_corrupt_checkpoint_bypassing_lossy_check() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    let ok_codec = AadRecordingCodec::default();
    let rows = vec![
        (1_u64, b"ok-1".as_slice()),
        (2_u64, b"ok-2".as_slice()),
        (3_u64, b"ok-3".as_slice()),
        (4_u64, b"ok-4".as_slice()),
        (5_u64, b"fail-5".as_slice()),
    ];
    seed_store_at_epoch(&paths.live, &[("auth", rows)], 1);
    let store = open_store(&paths.live);

    // Create a resumable shadow directory with `.in_progress` and `audit_db`.
    assert!(
        commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &failing_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .is_err()
    );

    // Tamper with checkpoint: empty `ts` DB and claim 5 records_in, 0 records_out, dropped_any=false.
    for (phase, series_idx, label) in [
        (2_u8, 0_u64, "RowsComplete with zero output"),
        (1_u8, 99_u64, "Streaming with out-of-bounds series_idx"),
    ] {
        let cp = encode_raw_checkpoint(phase, 5, 0, 1, series_idx, &[]);
        let shadow_env = open_raw_shadow(&paths.shadow);
        let mut wtxn = shadow_env.write_txn().expect("wtxn");
        let ts_db = shadow_env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some("ts"))
            .expect("open ts")
            .expect("ts db");
        ts_db.clear(&mut wtxn).expect("clear ts");
        let audit_db = shadow_env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(AUDIT_DB_NAME))
            .expect("open audit")
            .expect("audit db");
        audit_db
            .put(&mut wtxn, b"checkpoint_v2", cp.as_slice())
            .expect("write tampered cp");
        wtxn.commit().expect("commit tampered cp");
        shadow_env.prepare_for_closing().wait();

        let err = commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &ok_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err(label);
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "{label}: expected Validation, got {err:?}"
        );
    }

    // Live data must remain completely intact.
    assert_eq!(store.load_from("auth", 0).expect("load live").len(), 5);
}

#[test]
fn resumable_rejects_corrupt_fanout_checkpoint_and_invariants() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<FanOut1To2>();
    let auth = TestManifestAuth::default();
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    let ok_codec = AadRecordingCodec::default();
    let rows = vec![
        (1_u64, b"ok-1".as_slice()),
        (2_u64, b"ok-2".as_slice()),
        (3_u64, b"ok-3".as_slice()),
        (4_u64, b"fail-4".as_slice()),
    ];
    seed_store_at_epoch(&paths.live, &[("auth", rows)], 1);
    let store = open_store(&paths.live);

    // Interrupt on row 4 so a resumable shadow env exists.
    assert!(
        commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &failing_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .is_err()
    );

    let last_key_row2 = sample_key_16(1, 2);
    let cases = [
        (
            "fanout Streaming records_in=2 records_out=0 dropped_any=false",
            encode_raw_checkpoint(1, 2, 0, 1, 0, &last_key_row2),
        ),
        (
            "RowsComplete with non-empty last_key",
            encode_raw_checkpoint(2, 4, 8, 1, 1, &last_key_row2),
        ),
        (
            "RowsComplete with wrong series_idx",
            encode_raw_checkpoint(2, 4, 8, 1, 0, &[]),
        ),
        (
            "Streaming with records_in=0",
            encode_raw_checkpoint(1, 0, 0, 1, 0, &last_key_row2),
        ),
        (
            "Streaming with batch_index=0",
            encode_raw_checkpoint(1, 2, 4, 0, 0, &last_key_row2),
        ),
        (
            "Streaming with records_out != shadow entries",
            encode_raw_checkpoint(1, 2, 4, 1, 0, &last_key_row2),
        ),
    ];

    for (label, cp) in cases {
        let shadow_env = open_raw_shadow(&paths.shadow);
        let mut wtxn = shadow_env.write_txn().expect("wtxn");
        let ts_db = shadow_env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some("ts"))
            .expect("open ts")
            .expect("ts db");
        ts_db.clear(&mut wtxn).expect("clear ts");
        let audit_db = shadow_env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(&wtxn, Some(AUDIT_DB_NAME))
            .expect("open audit")
            .expect("audit db");
        audit_db
            .put(&mut wtxn, b"checkpoint_v2", cp.as_slice())
            .expect("write tampered cp");
        wtxn.commit().expect("commit tampered cp");
        shadow_env.prepare_for_closing().wait();

        let err = commit_resumable_runner_for_test(
            make_runner(
                &registry,
                &store,
                &paths,
                &["auth"],
                1,
                2,
                &ok_codec,
                &auth,
                run_policy(),
            ),
            store.clone(),
        )
        .expect_err(label);
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "{label}: expected Validation, got {err:?}"
        );
    }

    // Live data must remain completely intact.
    assert_eq!(store.load_from("auth", 0).expect("load live").len(), 4);
}

#[cfg(feature = "migrations-test")]
#[test]
fn fixture_harness_sets_nonzero_source_epoch_metadata() {
    use shared_lmdb::migrations::test_harness::{MigrationFixtureSpec, run_fixture_corpus};

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let report = run_fixture_corpus(MigrationFixtureSpec {
        registry: &registry,
        series_key: "auth",
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        input_rows: vec![(1_u64, b"alice".to_vec()), (2, b"bob".to_vec())],
        expected_rows: vec![(1_u64, b"v2:alice".to_vec()), (2, b"v2:bob".to_vec())],
        policies: run_policy(),
    })
    .expect("fixture corpus with nonzero source_epoch");

    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);
}

#[test]
fn non_directory_backup_and_shadow_are_rejected_upfront() {
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();

    // 1. Regular file at backup_dir must fail run_closing_store with Validation
    //    before touching live or leaving a cutover journal behind.
    {
        let paths = TestPaths::new();
        let codec = AadRecordingCodec::default();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        std::fs::write(&paths.backup, b"not-a-directory").expect("write backup regular file");

        let store = open_store(&paths.live);
        let err = run_closing(
            &registry,
            store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .expect_err("regular file backup_dir must be rejected upfront");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for regular file backup_dir, got {err:?}"
        );
        assert!(
            codec.seen().is_empty(),
            "regular file backup_dir must fail before decoding source rows"
        );
        assert!(
            !paths.journal().exists(),
            "cutover journal must not be created when backup_dir is not a directory"
        );
        assert_eq!(
            std::fs::read(&paths.backup).expect("backup file intact"),
            b"not-a-directory"
        );
        let reopened = open_store(&paths.live);
        assert_eq!(
            reopened.load_from("auth", 0).expect("reopen live"),
            vec![(1_u64, b"alice".to_vec())]
        );
        reopened.prepare_for_closing().wait();

        let rec_err =
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("recovery must reject regular file backup_dir");
        assert!(
            matches!(rec_err, MigrationError::Validation(_)),
            "expected Validation from recovery for regular file backup_dir, got {rec_err:?}"
        );
    }

    // 2. Regular file at shadow_dir must fail dry_run with Validation
    //    before running any transform/decode pass.
    {
        let paths = TestPaths::new();
        let codec = AadRecordingCodec::default();
        seed_store_at_epoch(
            &paths.live,
            &[("auth", vec![(1_u64, b"alice".as_slice())])],
            1,
        );
        std::fs::write(&paths.shadow, b"not-a-directory").expect("write shadow regular file");

        let store = open_store(&paths.live);
        let err = make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .dry_run()
        .expect_err("regular file shadow_dir must be rejected upfront");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for regular file shadow_dir, got {err:?}"
        );
        assert!(
            codec.seen().is_empty(),
            "regular file shadow_dir must fail before decoding source rows"
        );
        assert!(!paths.journal().exists());
        assert_eq!(
            std::fs::read(&paths.shadow).expect("shadow file intact"),
            b"not-a-directory"
        );

        let rec_err =
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("recovery must reject regular file shadow_dir");
        assert!(
            matches!(rec_err, MigrationError::Validation(_)),
            "expected Validation from recovery for regular file shadow_dir, got {rec_err:?}"
        );
        store.prepare_for_closing().wait();
    }
}

#[test]
fn recover_interrupted_migration_cleans_up_regular_file_prev_dir() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    let report = run_closing(
        &registry,
        open_store(&paths.live),
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .expect("promote live");

    let prev_file = paths.dir.path().join(".live.preupgrade.prev.1.1");
    std::fs::write(&prev_file, b"stale-prev-file").expect("write regular file prev_dir");
    let journal_path = write_test_journal(
        &paths,
        Some(&prev_file),
        &report.manifest.manifest_hash_hex(),
        "",
    );

    let outcome =
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect("recovery must clean up regular file prev_dir");
    assert_eq!(outcome, CutoverRecoveryOutcome::RolledForward);
    assert!(
        !prev_file.exists(),
        "regular file prev_dir must be removed on roll-forward recovery"
    );
    assert!(
        !journal_path.exists(),
        "cutover journal must be removed after cleanup"
    );

    let reopened = open_store(&paths.live);
    assert_eq!(
        reopened.load_from("auth", 0).expect("load reopened live"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
    reopened.prepare_for_closing().wait();
}

#[test]
fn non_existent_dotdot_and_non_dir_parent_backup_paths_rejected_upfront() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let important_file = paths.dir.path().join("important.txt");
    std::fs::write(&important_file, b"keep-me").expect("write important file");

    for bad_backup in [
        paths
            .dir
            .path()
            .join("ghost")
            .join("..")
            .join("important.txt"),
        important_file.join("backup"),
    ] {
        let store = open_store(&paths.live);
        let err = MigrationRunner::run_closing_store(
            &registry,
            store,
            &paths.shadow,
            &bad_backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect_err("traversal or non-dir parent backup_dir must be rejected upfront");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for backup_dir={}, got {err:?}",
            bad_backup.display()
        );
        assert!(
            codec.seen().is_empty(),
            "bad backup_dir {} must fail before decoding source rows",
            bad_backup.display()
        );
        assert_eq!(
            std::fs::read(&important_file).expect("important file intact"),
            b"keep-me"
        );
        assert!(!paths.journal().exists());
    }

    let live = open_store(&paths.live);
    assert_eq!(
        live.load_from("auth", 0).expect("load intact live"),
        vec![(1_u64, b"alice".to_vec())]
    );
    live.prepare_for_closing().wait();
}

#[cfg(unix)]
#[test]
fn ghost_dotdot_symlink_backup_and_prev_dir_rejected_without_touching_victim() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let victim_dir = paths.dir.path().join("victim_dir");
    std::fs::create_dir_all(&victim_dir).expect("create victim_dir");
    std::fs::write(victim_dir.join("secret.txt"), b"victim-secret").expect("write secret");
    let backup_link = paths.dir.path().join("backup_link");
    std::os::unix::fs::symlink(&victim_dir, &backup_link).expect("symlink backup_link");

    for bad_backup in [
        paths
            .dir
            .path()
            .join("ghost")
            .join("..")
            .join("backup_link"),
        backup_link.join("ghost").join(".."),
    ] {
        let store = open_store(&paths.live);
        let err = MigrationRunner::run_closing_store(
            &registry,
            store,
            &paths.shadow,
            &bad_backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect_err("ghost/.. symlink backup_dir must be rejected upfront");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for backup_dir={}, got {err:?}",
            bad_backup.display()
        );
        assert!(
            codec.seen().is_empty(),
            "bad backup_dir {} must fail before decoding source rows",
            bad_backup.display()
        );
        assert_eq!(
            std::fs::read(victim_dir.join("secret.txt")).expect("victim secret intact"),
            b"victim-secret"
        );
        assert!(!paths.journal().exists());
    }

    // Also verify recovery rejects `ghost/../prev_link` in journal.prev_dir.
    let report = run_closing(
        &registry,
        open_store(&paths.live),
        &paths,
        &["auth"],
        1,
        2,
        &codec,
        &auth,
        run_policy(),
    )
    .expect("promote live");
    let sibling_dir = paths.dir.path().join("sibling_dir");
    std::fs::create_dir_all(&sibling_dir).expect("create sibling_dir");
    std::fs::write(sibling_dir.join("keep.txt"), b"sibling-keep").expect("write keep");
    let prev_link = paths.dir.path().join("prev_link");
    std::os::unix::fs::symlink(&sibling_dir, &prev_link).expect("symlink prev_link");
    let bad_prev = paths.dir.path().join("ghost").join("..").join("prev_link");
    let journal_path = write_test_journal(
        &paths,
        Some(&bad_prev),
        &report.manifest.manifest_hash_hex(),
        "",
    );

    let err =
        recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
            .expect_err("recovery must reject ghost/../prev_link");
    assert!(
        matches!(err, MigrationError::Validation(_)),
        "expected Validation for ghost/../prev_link, got {err:?}"
    );
    assert!(
        journal_path.exists(),
        "journal must remain intact on rejection"
    );
    assert_eq!(
        std::fs::read(sibling_dir.join("keep.txt")).expect("sibling keep intact"),
        b"sibling-keep"
    );
}

#[test]
fn recover_interrupted_migration_rejects_non_directory_source_dir() {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let hash_hex = "ab".repeat(32);

    // Regular file at source_dir.
    {
        let paths = TestPaths::new();
        std::fs::write(&paths.live, b"not-a-dir").expect("write regular file at live");
        let journal_path = write_test_journal(&paths, None, &hash_hex, "");

        let err =
            recover_interrupted_migration(&paths.live, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("recovery must reject regular file source_dir");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for regular file source_dir, got {err:?}"
        );
        assert!(journal_path.exists(), "journal must remain intact");
        assert_eq!(
            std::fs::read(&paths.live).expect("source file intact"),
            b"not-a-dir"
        );
    }

    // Symlink pointing to a regular file at source_dir.
    #[cfg(unix)]
    {
        let paths = TestPaths::new();
        let regular_target = paths.dir.path().join("target_file");
        std::fs::write(&regular_target, b"target-bytes").expect("write target file");
        let live_link = paths.dir.path().join("live_link");
        std::os::unix::fs::symlink(&regular_target, &live_link).expect("symlink live_link");
        let journal_path = paths.dir.path().join(".target_file.migration.journal");
        std::fs::write(
            &journal_path,
            format!(
                "version=1\nsource_dir={}\nshadow_dir={}\nbackup_dir={}\nprev_dir=\nmanifest_hash={hash_hex}\n",
                live_link.display(),
                paths.shadow.display(),
                paths.backup.display(),
            ),
        )
        .expect("write journal");

        let err =
            recover_interrupted_migration(&live_link, &paths.shadow, &paths.backup, &codec, &auth)
                .expect_err("recovery must reject symlink-to-file source_dir");
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "expected Validation for symlink-to-file source_dir, got {err:?}"
        );
        assert!(journal_path.exists(), "journal must remain intact");
        assert_eq!(
            std::fs::read(&regular_target).expect("target file intact"),
            b"target-bytes"
        );
    }
}

#[test]
fn dotdot_terminated_shadow_dir_succeeds_for_dry_run_and_commit_with_preflight() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let shadow_sub = paths.shadow.join("sub");
    std::fs::create_dir_all(&shadow_sub).expect("create shadow/sub");
    std::fs::write(paths.shadow.join("stale.txt"), b"stale").expect("write stale.txt");
    let dotdot_shadow = shadow_sub.join("..");

    {
        let store = open_store(&paths.live);
        let runner = MigrationRunner {
            registry: &registry,
            source_env: store.env(),
            shadow_dir: &dotdot_shadow,
            backup_dir: &paths.backup,
            series_keys: &["auth"],
            source_epoch: 1,
            target_epoch: 2,
            codec_in: &codec,
            codec_out: &codec,
            manifest_auth: &auth,
            lossy_consent_verifier: None,
            progress: None,
            policies: run_policy(),
        };
        let dry_report = runner
            .dry_run()
            .expect("dry_run with ..-terminated shadow_dir must succeed");
        assert_eq!(dry_report.records_out, 1);
        store.prepare_for_closing().wait();
    }

    // Re-create sub and stale.txt before commit with validate_with_dry_run_first = true.
    std::fs::create_dir_all(&shadow_sub).expect("recreate shadow/sub");
    std::fs::write(paths.shadow.join("stale.txt"), b"stale").expect("rewrite stale.txt");
    let mut policy = run_policy();
    policy.validate_with_dry_run_first = true;
    let commit_report = MigrationRunner::run_closing_store(
        &registry,
        open_store(&paths.live),
        &dotdot_shadow,
        &paths.backup,
        &["auth"],
        1,
        2,
        &codec,
        &codec,
        &auth,
        None,
        None,
        policy,
    )
    .expect("commit with preflight and ..-terminated shadow_dir must succeed");
    assert_eq!(commit_report.records_out, 1);

    let reopened = open_store(&paths.live);
    assert_eq!(
        reopened.load_from("auth", 0).expect("load migrated live"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
    reopened.prepare_for_closing().wait();
}

#[test]
fn run_closing_store_succeeds_when_backup_dir_traverses_deleted_shadow_subdir() {
    let paths = TestPaths::new();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let shadow_old_sub = paths.shadow.join("old_sub");
    std::fs::create_dir_all(&shadow_old_sub).expect("create shadow/old_sub");
    let backup_via_shadow = shadow_old_sub.join("..").join("..").join("backup");
    let expected_backup = paths.dir.path().join("backup");

    let report = MigrationRunner::run_closing_store(
        &registry,
        open_store(&paths.live),
        &paths.shadow,
        &backup_via_shadow,
        &["auth"],
        1,
        2,
        &codec,
        &codec,
        &auth,
        None,
        None,
        run_policy(),
    )
    .expect("run_closing_store must succeed when backup_dir traverses deleted shadow subdir");
    assert_eq!(report.records_out, 1);
    assert!(
        expected_backup.is_dir(),
        "promoted backup must exist at {}",
        expected_backup.display()
    );

    let reopened = open_store(&paths.live);
    assert_eq!(
        reopened.load_from("auth", 0).expect("load migrated live"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
    reopened.prepare_for_closing().wait();
}

#[cfg(windows)]
#[test]
fn verbatim_trailing_dot_shadow_symlink_is_rejected_and_real_dir_normalizes() {
    let paths = TestPaths::new();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let real_shadow = paths.dir.path().join("real_shadow");
    let shadow_link = paths.dir.path().join("shadow_link");
    std::fs::create_dir_all(&real_shadow).expect("create real_shadow");
    match std::os::windows::fs::symlink_dir(&real_shadow, &shadow_link) {
        Ok(()) => {}
        // ERROR_PRIVILEGE_NOT_HELD on unprivileged local Windows hosts
        Err(err) if err.raw_os_error() == Some(1314) => return,
        Err(err) => panic!("symlink_dir failed: {err}"),
    }

    let verbatim_link = {
        let s = shadow_link.to_string_lossy();
        let body = s.strip_prefix(r"\\?\").unwrap_or(&s);
        PathBuf::from(format!(r"\\?\{body}\."))
    };
    let err =
        recover_interrupted_migration(&paths.live, &verbatim_link, &paths.backup, &codec, &auth)
            .expect_err("verbatim trailing-dot symlink shadow_dir must be rejected");
    assert!(
        matches!(err, MigrationError::Validation(ref msg) if msg.contains("symlink")),
        "expected symlink validation error, got {err:?}"
    );

    let verbatim_real = {
        let s = real_shadow.to_string_lossy();
        let body = s.strip_prefix(r"\\?\").unwrap_or(&s);
        PathBuf::from(format!(r"\\?\{body}\."))
    };
    let outcome =
        recover_interrupted_migration(&paths.live, &verbatim_real, &paths.backup, &codec, &auth)
            .expect("verbatim trailing-dot real shadow_dir must normalize cleanly");
    assert!(matches!(outcome, CutoverRecoveryOutcome::NoJournal));
}

#[cfg(windows)]
#[test]
fn recover_interrupted_migration_handles_dangling_verbatim_trailing_dot_source_symlink() {
    let paths = TestPaths::new();
    let verbatim_live_dot = {
        let s = paths.live.to_string_lossy();
        let body = s.strip_prefix(r"\\?\").unwrap_or(&s);
        PathBuf::from(format!(r"\\?\{body}\."))
    };
    let link_dir = paths.dir.path().join("live_symlink");
    match std::os::windows::fs::symlink_dir(&verbatim_live_dot, &link_dir) {
        Ok(()) => {}
        // ERROR_PRIVILEGE_NOT_HELD on unprivileged local Windows hosts
        Err(err) if err.raw_os_error() == Some(1314) => return,
        Err(err) => panic!("symlink_dir failed: {err}"),
    }

    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    seed_store_at_epoch(
        &paths.live,
        &[("auth", vec![(1_u64, b"alice".as_slice())])],
        1,
    );

    let report = {
        let store = open_store(&paths.live);
        let report = make_runner(
            &registry,
            &store,
            &paths,
            &["auth"],
            1,
            2,
            &codec,
            &auth,
            run_policy(),
        )
        .dry_run()
        .expect("build shadow");
        store.prepare_for_closing().wait();
        report
    };

    std::fs::rename(&paths.live, &paths.backup).expect("simulate live -> backup rename");
    assert!(
        std::fs::symlink_metadata(&link_dir)
            .expect("lstat link")
            .file_type()
            .is_symlink()
    );
    assert!(
        !link_dir.exists(),
        "link_dir should be dangling mid-cutover"
    );
    let journal_path = write_test_journal(&paths, None, &report.manifest.manifest_hash_hex(), "");

    assert_eq!(
        recover_interrupted_migration(&link_dir, &paths.shadow, &paths.backup, &codec, &auth)
            .expect("recover roll-forward through dangling verbatim trailing-dot symlink"),
        CutoverRecoveryOutcome::RolledForward
    );
    assert!(!journal_path.exists());
    assert!(
        std::fs::symlink_metadata(&link_dir)
            .expect("lstat link after recovery")
            .file_type()
            .is_symlink()
    );
    let live_store = open_store(&paths.live);
    assert_eq!(
        live_store.load_from("auth", 0).expect("live rows"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
    verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify rolled forward");
    live_store.prepare_for_closing().wait();
}
