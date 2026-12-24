#![cfg(feature = "migrations")]

use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use shared_lmdb::migrations::{
    AuthError, Codec, CodecAad, CodecError, CutoverRecoveryOutcome, LossyConsentVerifier,
    ManifestAuthTag, ManifestAuthenticator, Migration, MigrationError, MigrationInput,
    MigrationOutSink, MigrationOutputRecord, MigrationRegistry, MigrationRunner, ProgressEvent,
    ProgressSink, RunnerPolicies, compute_lossy_consent_hash, compute_source_fingerprint,
    recover_interrupted_migration, verify_migration_artifacts,
};
use shared_lmdb::{LmdbTimeseriesStore, MAX_SERIES_KEY_BYTES, RotationPolicy, StoreConfig};

#[cfg(feature = "migrations-test")]
use proptest::prelude::*;

type SeenAad = (String, u64, Option<String>, u32, &'static str);
const TEST_AUTH_KEY: [u8; 32] = [42; 32];
const TEST_ADMIN_KEY: [u8; 32] = [99; 32];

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

type SeedSeries<'a> = (&'a str, Vec<(u64, &'a [u8])>);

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
        let expected = self.sign_manifest(manifest_hash)?;
        if expected == *tag {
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
    fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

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
        Self::new(TEST_ADMIN_KEY)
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
    fail_encode_prefix: Option<Vec<u8>>,
    fingerprint: Option<[u8; 32]>,
}

impl AadRecordingCodec {
    fn with_fail_decode(prefix: &[u8]) -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
            fail_decode_prefix: Some(prefix.to_vec()),
            fail_encode_prefix: None,
            fingerprint: None,
        }
    }

    fn with_fingerprint(fp: [u8; 32]) -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
            fail_decode_prefix: None,
            fail_encode_prefix: None,
            fingerprint: Some(fp),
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
        if self
            .fail_encode_prefix
            .as_ref()
            .is_some_and(|prefix| plain.starts_with(prefix))
        {
            return Err(CodecError::Message("encode rejected".to_string()));
        }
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
    const LOSSY: bool = false;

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

#[test]
fn registry_rejects_gaps_duplicates_backwards_and_lossy_without_policy() {
    let gap = MigrationRegistry::new().add::<V1ToV2>();
    let err = gap.validate_chain(1, 3).expect_err("gap");
    assert!(
        err.to_string()
            .contains("missing migration step from epoch 2")
    );

    let duplicate = MigrationRegistry::new().add::<V1ToV2>().add::<V1ToV2>();
    let err = duplicate.validate_chain(1, 2).expect_err("duplicate");
    assert!(err.to_string().contains("duplicate migration step 1->2"));

    let err = MigrationRegistry::new()
        .validate_chain(2, 1)
        .expect_err("backward");
    assert!(err.to_string().contains("target epoch 1 is lower"));

    let lossy = MigrationRegistry::new()
        .add::<V1ToV2>()
        .add::<V2ToV3>()
        .add::<LossyDrop>();
    let err = lossy.validate_chain(1, 4).expect_err("lossy");
    assert!(err.to_string().contains("lossy migration step 3->4"));
}

#[test]
fn exact_source_epoch_is_enforced_for_fresh_epoch_zero_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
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
    .expect_err("epoch 0 store must reject source_epoch=1");
    assert!(err.to_string().contains("source schema epoch mismatch"));
}

#[test]
fn lossy_migration_requires_independent_admin_consent_verifier_and_v2_digest() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    let store = open_store(&live);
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

    // Even with a valid admin tag, omitting the separate `lossy_consent_verifier` must fail.
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 4,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag.clone()),
            ..run_policy()
        },
    }
    .dry_run()
    .expect_err("missing lossy_consent_verifier must fail");
    assert!(matches!(err, MigrationError::Auth { .. }));

    // Runner's own manifest_auth key must NOT be accepted as admin consent.
    let runner_signed_tag = auth.sign_manifest(consent_hash).expect("runner sign");
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 4,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: Some(&admin),
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(runner_signed_tag),
            ..run_policy()
        },
    }
    .dry_run()
    .expect_err("runner-signed consent tag must fail");
    assert!(matches!(err, MigrationError::Auth { .. }));

    let invalid_err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 4,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: Some(&admin),
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(ManifestAuthTag(vec![0; 32])),
            ..run_policy()
        },
    }
    .dry_run()
    .expect_err("invalid lossy consent tag must fail");
    assert!(matches!(invalid_err, MigrationError::Auth { .. }));

    // Valid admin consent succeeds without needing an unauthenticated preview dry run.
    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 4,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: Some(&admin),
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag),
            ..run_policy()
        },
    }
    .dry_run()
    .expect("lossy dry run with admin consent");
    assert_eq!(report.records_in, 1);
    assert_eq!(report.records_out, 0);
    assert!(report.manifest.lossy);
}

#[test]
fn multi_output_migration_writes_explicit_destinations() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 4);
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<MultiOutput>();
    let codec = AadRecordingCodec::default();
    MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 4,
        target_epoch: 5,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect("multi output migration");

    let migrated = open_store(&shadow)
        .load_from("auth", 0)
        .expect("shadow auth");
    assert_eq!(
        migrated,
        vec![(1_u64, b"alice".to_vec()), (1001_u64, b"alice".to_vec())]
    );
}

#[test]
fn duplicate_output_destinations_are_rejected_before_overwrite() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 5);
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<DuplicateOutput>();
    let codec = AadRecordingCodec::default();
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 5,
        target_epoch: 6,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
        &[
            (
                "auth",
                vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
            ),
            ("other", vec![(1_u64, b"untouched".as_slice())]),
        ],
        1,
    );
    let store = open_store(&live);

    let registry = MigrationRegistry::new().add::<V1ToV2>().add::<V2ToV3>();
    let codec = AadRecordingCodec::default();
    let progress = RecordingProgress::default();
    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 3,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: Some(&progress),
        policies: run_policy(),
    }
    .dry_run()
    .expect("dry run");

    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);
    assert!(!backup.exists());
    assert_eq!(
        store.load_from("auth", 0).expect("live auth")[0].1,
        b"alice"
    );

    let migrated = open_store(&shadow)
        .load_from("auth", 0)
        .expect("shadow auth");
    assert_eq!(migrated[0].1, b"v2:alice:v3");
    assert_eq!(migrated[1].1, b"v2:bob:v3");
    assert!(
        open_store(&shadow)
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            run_policy(),
        )
        .expect("run");
    }

    let live_rows = open_store(&live).load_from("auth", 0).expect("live rows");
    assert_eq!(live_rows[0].1, b"v2:alice");
    let backup_rows = open_store(&backup)
        .load_from("auth", 0)
        .expect("backup rows");
    assert_eq!(backup_rows[0].1, b"alice");
    let manifest = std::fs::read_to_string(live.join(".migration.manifest")).expect("manifest");
    assert!(manifest.contains("source_epoch=1"));
    assert!(manifest.contains("target_epoch=2"));
    assert!(manifest.contains("records_in=1"));
    assert!(manifest.contains("lossy=false"));
    assert!(manifest.contains("auth_tag="));
    assert!(live.join(".migration.manifest.history").exists());
    assert!(!live.join(".in_progress").exists());
    assert!(!dir.path().join(".live.migration.journal").exists());
}

#[test]
fn commit_rejects_partial_series_selection_without_promoting_shadow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
        &[
            ("tenant_a", vec![(1_u64, b"alice".as_slice())]),
            ("tenant_b", vec![(1_u64, b"bob".as_slice())]),
        ],
        1,
    );
    let store = open_store(&live);

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["tenant_a"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .run()
    .expect_err("partial commit rejected");

    assert!(
        err.to_string()
            .contains("commit migrations must include every source record")
    );
    assert!(!backup.exists());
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(
        &live,
        &[(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            run_policy(),
        )
        .expect("run");
    }

    let live_store = open_store(&live);
    let verified =
        verify_migration_artifacts(live_store.env(), &codec, &TestManifestAuth::default())
            .expect("verify committed env");
    assert_eq!(verified.records_out, 2);
    assert_eq!(verified.manifest.source_epoch, 1);
    assert_eq!(verified.manifest.target_epoch, 2);
}

#[test]
fn committed_env_verification_rejects_manifest_tampering() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            run_policy(),
        )
        .expect("run");
    }

    let manifest_path = live.join(".migration.manifest");
    let manifest = std::fs::read_to_string(&manifest_path).expect("manifest");
    std::fs::write(
        &manifest_path,
        manifest.replace("target_epoch=2", "target_epoch=3"),
    )
    .expect("tamper manifest");

    let live_store = open_store(&live);
    let err = verify_migration_artifacts(live_store.env(), &codec, &TestManifestAuth::default())
        .expect_err("tamper must fail");
    assert!(err.to_string().contains("manifest hash mismatch"));
}

#[test]
fn committed_env_verification_rejects_codec_key_mismatch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            run_policy(),
        )
        .expect("run");
    }

    let live_store = open_store(&live);
    let err = verify_migration_artifacts(
        live_store.env(),
        &DifferentFingerprintCodec,
        &TestManifestAuth::default(),
    )
    .expect_err("wrong codec key must fail");
    assert!(err.to_string().contains("codec fingerprint mismatch"));
}

#[test]
fn committed_env_verification_rejects_manifest_auth_key_mismatch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            run_policy(),
        )
        .expect("run");
    }

    let live_store = open_store(&live);
    let wrong_auth = TestManifestAuth::new([99; 32]);
    let err = verify_migration_artifacts(live_store.env(), &codec, &wrong_auth)
        .expect_err("wrong manifest auth key must fail");
    assert!(err.to_string().contains("manifest authentication failed"));
}

#[test]
fn committed_env_verification_rejects_leaked_sentinel() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            run_policy(),
        )
        .expect("run");
    }
    std::fs::write(live.join(".in_progress"), "stale").expect("write sentinel");

    let live_store = open_store(&live);
    let err = verify_migration_artifacts(live_store.env(), &codec, &TestManifestAuth::default())
        .expect_err("sentinel must fail");
    assert!(err.to_string().contains("sentinel is present"));
}

#[test]
fn verify_migration_artifacts_rejects_extra_unmanifested_rows_and_wrong_meta_epoch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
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
        .expect("run");
    }

    // Insert a rogue record into an unmanifested series key.
    let live_store = open_store(&live);
    live_store
        .replace_history("rogue", vec![(1_u64, b"evil".as_slice())])
        .expect("insert rogue");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("extra unmanifested row must fail verification");
    assert!(err.to_string().contains("total records_out mismatch"));
    drop(live_store);

    // Corrupt sm2: schema_epoch on disk (2 -> 9) while keeping manifest at target_epoch=2.
    let live2 = dir.path().join("live2");
    let shadow2 = dir.path().join("live2.shadow");
    let backup2 = dir.path().join("live2.preupgrade");
    seed_store_at_epoch(&live2, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live2);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow2,
            &backup2,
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
        .expect("run2");
    }
    let live2_store = open_store(&live2);
    {
        let mut wtxn = live2_store.env().write_txn().expect("wtxn");
        let meta_db = live2_store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(
                &wtxn,
                Some("__shared_lmdb_meta"),
            )
            .expect("open meta")
            .expect("meta db");
        let mut key = Vec::from(b"sm2:".as_slice());
        key.extend_from_slice(b"ts");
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
    let err = verify_migration_artifacts(live2_store.env(), &codec, &auth)
        .expect_err("wrong schema_epoch must fail verification");
    assert!(err.to_string().contains("schema metadata epoch mismatch"));
}

#[test]
fn shadow_payload_validation_aborts_before_promotion_when_encoded_payload_is_not_decodable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = CorruptingEncodeCodec;
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .run()
    .expect_err("shadow validation failure");

    assert!(err.to_string().contains("shadow validation decode failed"));
    assert!(!backup.exists());
    assert_eq!(store.load_from("auth", 0).expect("source")[0].1, b"alice");
}

#[test]
fn commit_with_default_policy_runs_and_removes_preflight_dry_run_shadow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let dry_shadow = dir.path().join("live.shadow.dry-run");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &codec,
            &codec,
            &TestManifestAuth::default(),
            None,
            None,
            RunnerPolicies::default(),
        )
        .expect("run with preflight");
    }

    assert!(!dry_shadow.exists());
    assert_eq!(
        open_store(&live).load_from("auth", 0).expect("live rows")[0].1,
        b"v2:alice"
    );
}

#[test]
fn codec_decode_failure_aborts_before_shadow_write_and_keeps_source() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
        &[("auth", vec![(1_u64, b"bad-record".as_slice())])],
        1,
    );
    let store = open_store(&live);

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::with_fail_decode(b"bad");
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .run()
    .expect_err("decode failure");

    assert!(err.to_string().contains("decode failed"));
    assert!(!backup.exists());
    assert_eq!(
        store.load_from("auth", 0).expect("source")[0].1,
        b"bad-record"
    );
}

#[test]
fn resumable_rejects_stale_shadow_parameters_by_rebuilding_clean_shadow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    let store = open_store(&live);
    std::fs::create_dir_all(&shadow).expect("shadow dir");
    std::fs::write(shadow.join(".in_progress"), "version=2\nsource_epoch=9\n").expect("sentinel");
    std::fs::write(shadow.join("junk"), "stale").expect("junk");

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        1,
        2,
        &codec,
        &codec,
        &TestManifestAuth::default(),
        None,
        None,
        run_policy(),
    )
    .expect("resumable");

    assert!(!shadow.exists());
    assert!(!backup.join("junk").exists());
    assert_eq!(
        open_store(&live).load_from("auth", 0).expect("live rows")[0].1,
        b"v2:alice"
    );
}

#[test]
fn resumable_rebuilds_when_codec_out_or_series_keys_change() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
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
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();

    let codec_in = AadRecordingCodec::with_fail_decode(b"fail-");
    let codec_out_a = AadRecordingCodec::with_fingerprint([10; 32]);
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec_in,
        codec_out: &codec_out_a,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .run_resumable()
    .expect_err("first run fails at row 3");
    assert!(err.to_string().contains("decode failed"));

    // Resume with a DIFFERENT codec_out fingerprint: must NOT reuse stale shadow!
    let codec_ok = AadRecordingCodec::default();
    let codec_out_b = AadRecordingCodec::with_fingerprint([11; 32]);
    MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        1,
        2,
        &codec_ok,
        &codec_out_b,
        &auth,
        None,
        None,
        run_policy(),
    )
    .expect("rebuild with new codec_out succeeds");

    // All 3 rows must have been freshly decoded and encoded under codec_out_b.
    let encoded_ts = codec_out_b
        .seen()
        .into_iter()
        .filter(|(_, _, _, _, op)| *op == "encode")
        .map(|(_, ts, _, _, _)| ts)
        .collect::<Vec<_>>();
    assert_eq!(encoded_ts, vec![1, 2, 3]);
    let live_store = open_store(&live);
    verify_migration_artifacts(live_store.env(), &codec_out_b, &auth).expect("verify");
}

#[test]
fn pb03_resumable_retry_after_sign_manifest_failure_skips_row_replay() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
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
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let fail_auth = FailSignOnceAuth::new(true);
    let codec1 = AadRecordingCodec::default();

    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec1,
        codec_out: &codec1,
        manifest_auth: &fail_auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("injected sign_manifest failure");
    assert!(err.to_string().contains("injected sign failure"));
    assert!(shadow.join(".in_progress").exists());

    // Retry must load RowsComplete checkpoint, skip row replay completely (no MDB_KEYEXIST),
    // sign manifest, validate shadow, and promote cleanly.
    let codec2 = AadRecordingCodec::default();
    let report = MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        1,
        2,
        &codec2,
        &codec2,
        &fail_auth,
        None,
        None,
        RunnerPolicies {
            batch_size: 2,
            validate_with_dry_run_first: true,
            ..run_policy()
        },
    )
    .expect("resume after sign_manifest failure must succeed");
    assert_eq!(report.records_in, 3);
    assert_eq!(report.records_out, 3);

    let replayed_encodes = codec2
        .seen()
        .into_iter()
        .filter(|(_, _, _, _, op)| *op == "encode")
        .count();
    assert_eq!(
        replayed_encodes, 0,
        "RowsComplete retry must not re-encode rows"
    );

    let live_store = open_store(&live);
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
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.preupgrade");
        let outcome = recover_interrupted_migration(&live, &shadow, &backup, &codec, &auth)
            .expect("no journal");
        assert_eq!(outcome, CutoverRecoveryOutcome::NoJournal);
    }

    // Roll-forward case: journal exists, live is missing, backup + complete shadow exist.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.preupgrade");
        seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
        let report = {
            let store = open_store(&live);
            MigrationRunner {
                registry: &registry,
                source_env: store.env(),
                shadow_dir: &shadow,
                backup_dir: &backup,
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
            .expect("build shadow")
        };

        std::fs::rename(&live, &backup).expect("simulate live -> backup rename");
        let journal_path = dir.path().join(".live.migration.journal");
        let manifest_hash_hex = report.manifest.manifest_hash_hex();
        std::fs::write(
            &journal_path,
            format!(
                "version=1\nsource_dir={}\nshadow_dir={}\nbackup_dir={}\nprev_dir=\nmanifest_hash={manifest_hash_hex}\n",
                live.display(),
                shadow.display(),
                backup.display(),
            ),
        )
        .expect("write journal");

        // Opening live must fail closed instead of creating an empty DB.
        let open_err = LmdbTimeseriesStore::open(
            &live,
            StoreConfig::new("ts", RotationPolicy::Forever),
            "should-fail",
        )
        .expect_err("journal must block open");
        assert!(open_err.to_string().contains("migration cutover journal"));
        assert!(!live.exists());

        let outcome = recover_interrupted_migration(&live, &shadow, &backup, &codec, &auth)
            .expect("recover roll forward");
        assert_eq!(outcome, CutoverRecoveryOutcome::RolledForward);
        assert!(!journal_path.exists());
        let live_store = open_store(&live);
        assert_eq!(
            live_store.load_from("auth", 0).expect("live rows"),
            vec![(1_u64, b"v2:alice".to_vec())]
        );
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify rolled forward");
    }

    // Roll-back case: journal exists, live is missing, backup + prev exist, shadow is incomplete.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.preupgrade");
        let prev = dir.path().join(".live.preupgrade.prev.1.1");
        seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"orig".as_slice())])], 1);
        std::fs::create_dir_all(&prev).expect("create prev dir");
        std::fs::write(prev.join("marker"), "old-backup").expect("prev marker");
        std::fs::create_dir_all(&shadow).expect("create incomplete shadow");
        std::fs::write(shadow.join(".in_progress"), "incomplete").expect("sentinel");
        std::fs::rename(&live, &backup).expect("simulate live -> backup");

        let journal_path = dir.path().join(".live.migration.journal");
        std::fs::write(
            &journal_path,
            format!(
                "version=1\nsource_dir={}\nshadow_dir={}\nbackup_dir={}\nprev_dir={}\nmanifest_hash={}\n",
                live.display(),
                shadow.display(),
                backup.display(),
                prev.display(),
                "00".repeat(32),
            ),
        )
        .expect("write journal");

        let outcome = recover_interrupted_migration(&live, &shadow, &backup, &codec, &auth)
            .expect("recover rollback");
        assert_eq!(outcome, CutoverRecoveryOutcome::RolledBack);
        assert!(!journal_path.exists());
        assert_eq!(
            std::fs::read_to_string(backup.join("marker")).expect("restored prev backup"),
            "old-backup"
        );
        assert_eq!(
            open_store(&live).load_from("auth", 0).expect("restored"),
            vec![(1_u64, b"orig".to_vec())]
        );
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

    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);

    let store = open_store(&live);
    let progress = ConcurrentWriterProgress {
        store: store.clone(),
        fired: AtomicBool::new(false),
    };
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: Some(&progress),
        policies: run_policy(),
    }
    .run()
    .expect_err("concurrent write must abort promotion");
    assert!(err.to_string().contains("concurrent writes detected"));
    assert!(!backup.exists());
    assert_eq!(
        store.load_from("auth", 0).expect("live preserved"),
        vec![
            (1_u64, b"alice".to_vec()),
            (2_u64, b"concurrent-write".to_vec()),
        ]
    );

    // Clone held across run_closing_store must time out instead of hanging forever.
    let leaked_clone = store.clone();
    let err = MigrationRunner::run_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        1,
        2,
        &codec,
        &codec,
        &auth,
        None,
        None,
        RunnerPolicies {
            close_timeout: Duration::from_millis(50),
            ..run_policy()
        },
    )
    .expect_err("leaked clone must hit close_timeout");
    assert!(err.to_string().contains("timed out"));
    assert!(!backup.exists());
    assert_eq!(
        leaked_clone.load_from("auth", 0).expect("still intact"),
        vec![
            (1_u64, b"alice".to_vec()),
            (2_u64, b"concurrent-write".to_vec()),
        ]
    );
}

#[test]
fn pb06_malformed_manifest_hex_and_key_list_counts_never_panic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    {
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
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
        .expect("run");
    }

    let live_store = open_store(&live);
    let manifest_path = live.join(".migration.manifest");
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

    // 1. 64-byte UTF-8 non-ASCII hex field (multi-byte char boundary).
    let multibyte_64 = format!("aé{}", "0".repeat(61));
    assert_eq!(multibyte_64.len(), 64);
    std::fs::write(
        &manifest_path,
        replace_line("source_fingerprint", &multibyte_64),
    )
    .expect("write multibyte");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("multibyte hex must fail cleanly");
    assert!(matches!(err, MigrationError::Validation(_)));

    // 2. Leading '+' hex prefix.
    let plus_hex = format!("+a{}", "0".repeat(62));
    std::fs::write(&manifest_path, replace_line("manifest_hash", &plus_hex))
        .expect("write plus hex");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("+a hex must fail cleanly");
    assert!(matches!(err, MigrationError::Validation(_)));

    // 3. Overflowing key list count (usize::MAX).
    std::fs::write(
        &manifest_path,
        replace_line("series_keys", "18446744073709551615=a"),
    )
    .expect("write huge count");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("huge key count must fail cleanly");
    assert!(matches!(err, MigrationError::Validation(_)));

    // 4. Legacy uncounted key list rejected.
    std::fs::write(&manifest_path, replace_line("series_keys", "auth")).expect("write uncounted");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("uncounted legacy key list must fail");
    assert!(err.to_string().contains("missing required <count>= prefix"));

    // 5. Missing output_series_keys field rejected.
    let missing_out = valid
        .lines()
        .filter(|line| !line.starts_with("output_series_keys="))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(&manifest_path, missing_out).expect("write missing output_series_keys");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("missing output_series_keys must fail");
    assert!(err.to_string().contains("output_series_keys"));

    // 6. Missing lossy field rejected.
    let missing_lossy = valid
        .lines()
        .filter(|line| !line.starts_with("lossy="))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    std::fs::write(&manifest_path, missing_lossy).expect("write missing lossy");
    let err = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect_err("missing lossy must fail");
    assert!(err.to_string().contains("lossy"));
}

#[test]
fn target_map_size_allows_expanding_migration_and_rejects_unaligned_size() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    // Tiny 256 KiB source map size cannot hold 80 * 4 KiB expanded payloads.
    let store = open_store_with_map_size(&live, 256 * 1024);
    let rows = (0..80_u64)
        .map(|ts| (ts, b"tiny".as_slice()))
        .collect::<Vec<_>>();
    store.replace_history("auth", rows).expect("seed");

    let registry = MigrationRegistry::new().add::<ExpandPayload>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 0,
        target_epoch: 1,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            target_map_size: Some(12345),
            ..run_policy()
        },
    }
    .dry_run()
    .expect_err("unaligned map size rejected");
    assert!(err.to_string().contains("aligned to host page size"));

    MigrationRunner::run_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        0,
        1,
        &codec,
        &codec,
        &auth,
        None,
        None,
        RunnerPolicies {
            target_map_size: Some(4 * 1024 * 1024),
            ..run_policy()
        },
    )
    .expect("expanding migration succeeds with larger target_map_size");

    let live_store = open_store_with_map_size(&live, 4 * 1024 * 1024);
    assert_eq!(
        live_store
            .load_from("auth", 0)
            .expect("expanded rows")
            .len(),
        80
    );
}

#[test]
fn undeclared_drop_resume_enforces_lossy_consent_even_when_step_declares_non_lossy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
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
    let store = open_store(&live);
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

    // First run commits batch 0 (row 1 dropped, row 2 kept) under valid admin consent, fails on row 3.
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &fail_codec,
        codec_out: &fail_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: Some(&admin),
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag.clone()),
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("fails at row 3 after dropping row 1");
    assert!(err.to_string().contains("decode failed"));

    // Resuming WITHOUT admin consent verifier/tag must fail closed because batch 0 dropped a row!
    let ok_codec = AadRecordingCodec::default();
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &ok_codec,
        codec_out: &ok_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: None,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("resume without admin consent must fail");
    assert!(matches!(err, MigrationError::Auth { .. }));

    // Resuming WITH valid admin consent succeeds and marks manifest.lossy == true.
    let report = MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        1,
        2,
        &ok_codec,
        &ok_codec,
        &auth,
        Some(&admin),
        None,
        RunnerPolicies {
            batch_size: 2,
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
        let samples = rows
            .iter()
            .map(|(ts, raw)| (u64::from(*ts), raw.as_slice()))
            .collect::<Vec<_>>();
        seed_store_at_epoch(&live, &[("auth", samples)], 1);
        let store = open_store(&live);

        let registry = MigrationRegistry::new().add::<V1ToV2>().add::<V2ToV3>();
        let codec = AadRecordingCodec::default();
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
                manifest_auth: &TestManifestAuth::default(),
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();

    seed_store_at_epoch(
        &live,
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
        let store = open_store(&live);
        let dry = MigrationRunner {
            registry: &registry,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &["tenant-a", "tenant-a:device-42"],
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
        .expect("hierarchical dry run");
        assert_eq!(dry.records_in, 3);
        assert_eq!(dry.records_out, 3);

        let committed = MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["tenant-a", "tenant-a:device-42"],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect("hierarchical commit");
        assert_eq!(committed.records_in, 3);
        assert_eq!(committed.records_out, 3);
    }

    let live_store = open_store(&live);
    let verified = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect("verify hierarchical migration");
    assert_eq!(verified.records_out, 3);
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

    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
        &[(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    let store = open_store(&live);

    let registry = MigrationRegistry::new()
        .add::<CountingStep1>()
        .add::<CountingStep2>();
    let codec = AadRecordingCodec::default();
    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 3,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect("multi-step validate chain");
    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);
    assert_eq!(STEP1_VALIDATE_COUNT.load(Ordering::SeqCst), 2);
    assert_eq!(STEP2_VALIDATE_COUNT.load(Ordering::SeqCst), 2);

    let migrated = open_store(&shadow)
        .load_from("auth", 0)
        .expect("shadow rows");
    assert_eq!(
        migrated,
        vec![(1_u64, b"s2:alice".to_vec()), (2_u64, b"s2:bob".to_vec())]
    );
}

#[test]
fn multi_step_chain_validates_intermediate_and_final_outputs_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(
        &live,
        &[(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    let store = open_store(&live);

    let registry = MigrationRegistry::new()
        .add::<V1ToV2>()
        .add::<V2ToV3RewritePrefix>();
    let codec = AadRecordingCodec::default();
    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 3,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &TestManifestAuth::default(),
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect("multi-step rewrite chain");
    assert_eq!(report.records_in, 2);
    assert_eq!(report.records_out, 2);

    let migrated = open_store(&shadow)
        .load_from("auth", 0)
        .expect("shadow rows");
    assert_eq!(
        migrated,
        vec![(1_u64, b"v3:alice".to_vec()), (2_u64, b"v3:bob".to_vec())]
    );
}

#[test]
fn key_renaming_migration_passes_commit_and_artifact_verification() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<RenameLegacyAuth>();

    seed_store_at_epoch(
        &live,
        &[(
            "legacy_auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )],
        1,
    );
    {
        let store = open_store(&live);
        let report = MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["legacy_auth"],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect("rename commit");
        assert_eq!(report.manifest.series_keys, vec!["legacy_auth"]);
        assert_eq!(report.manifest.output_series_keys, vec!["v2_auth"]);
    }

    let live_store = open_store(&live);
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let special_key = "tenant,a=1 with spaces";
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    seed_store_at_epoch(
        &live,
        &[(special_key, vec![(1_u64, b"alice".as_slice())])],
        1,
    );
    {
        let store = open_store(&live);
        let reg12 = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner::run_closing_store(
            &reg12,
            store,
            &shadow,
            &backup,
            &[special_key],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect("migration 1->2");
    }

    {
        let store = open_store(&live);
        let verified_12 = verify_migration_artifacts(store.env(), &codec, &auth)
            .expect("verify 1->2 manifest escaping");
        assert_eq!(verified_12.manifest.series_keys, vec![special_key]);
        assert_eq!(verified_12.manifest.output_series_keys, vec![special_key]);

        let reg23 = MigrationRegistry::new().add::<V2ToV3>();
        MigrationRunner::run_closing_store(
            &reg23,
            store,
            &shadow,
            &backup,
            &[special_key],
            2,
            3,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect("migration 2->3");
    }

    let history = std::fs::read_to_string(live.join(".migration.manifest.history"))
        .expect("read manifest history");
    assert!(history.contains("source_epoch=1"));
    assert!(history.contains("target_epoch=2"));
    assert!(history.contains("source_epoch=2"));
    assert!(history.contains("target_epoch=3"));

    let live_store = open_store(&live);
    let verified_23 = verify_migration_artifacts(live_store.env(), &codec, &auth)
        .expect("verify 2->3 manifest escaping");
    assert_eq!(verified_23.manifest.source_epoch, 2);
    assert_eq!(verified_23.manifest.target_epoch, 3);
    assert_eq!(verified_23.manifest.series_keys, vec![special_key]);
    assert_eq!(
        live_store.load_from(special_key, 0).expect("final row"),
        vec![(1_u64, b"v2:alice:v3".to_vec())]
    );
}

#[test]
fn overlapping_paths_and_concurrent_lock_contention_are_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err_backup = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &live,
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
    .expect_err("backup_dir == source_dir must fail");
    assert!(err_backup.to_string().contains("non-overlapping"));

    let err_shadow = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &live,
        backup_dir: &backup,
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
    .expect_err("shadow_dir == source_dir must fail");
    assert!(err_shadow.to_string().contains("non-overlapping"));

    let lock_path = dir.path().join(".live.migration.lock");
    let lock_file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .expect("open lock file");
    lock_file.try_lock().expect("acquire exclusive lock");

    let err_locked = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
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
    .expect_err("contended lock must return Locked");
    assert!(matches!(err_locked, MigrationError::Locked(_)));
    drop(lock_file);
}

#[test]
fn run_resumable_resumes_from_committed_checkpoint_without_reprocessing_batch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();

    seed_store_at_epoch(
        &live,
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
    let store = open_store(&live);

    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &failing_codec,
        codec_out: &failing_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("first resumable run fails on row 3 after committing batch 0");
    assert!(err.to_string().contains("decode failed"));
    assert!(shadow.join(".in_progress").exists());

    let resuming_codec = AadRecordingCodec::default();
    let report = MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["auth"],
        1,
        2,
        &resuming_codec,
        &resuming_codec,
        &auth,
        None,
        None,
        RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    )
    .expect("resume succeeds from batch 0 checkpoint");
    assert_eq!(report.records_in, 4);
    assert_eq!(report.records_out, 4);

    let source_decoded_ts = resuming_codec
        .seen()
        .into_iter()
        .filter(|(_, _, _, epoch, op)| *epoch == 1 && *op == "decode")
        .map(|(_, ts, _, _, _)| ts)
        .collect::<Vec<_>>();
    assert_eq!(source_decoded_ts, vec![3, 4]);
    let encoded_ts = resuming_codec
        .seen()
        .into_iter()
        .filter(|(_, _, _, _, op)| *op == "encode")
        .map(|(_, ts, _, _, _)| ts)
        .collect::<Vec<_>>();
    assert_eq!(encoded_ts, vec![3, 4]);

    let live_store = open_store(&live);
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    seed_store_at_epoch(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])], 1);
    let store = open_store(&live);

    let report = MigrationRunner::run_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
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
    .expect("run closing store");
    assert_eq!(report.records_in, 1);
    assert_eq!(report.records_out, 1);

    let live_store = open_store(&live);
    assert_eq!(
        live_store.load_from("auth", 0).expect("live rows"),
        vec![(1_u64, b"v2:alice".to_vec())]
    );
    verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify artifacts");
}

// ============================================================================
// Adversarial & Non-Happy-Path Tests for 16-Byte Dictionary-Interned Engine
// ============================================================================

fn read_db_id(env: &heed::Env<heed::WithoutTls>, db_name: &str) -> u32 {
    let rtxn = env.read_txn().expect("rtxn");
    let meta_db = env
        .open_database::<heed::types::Bytes, heed::types::Bytes>(&rtxn, Some("__shared_lmdb_meta"))
        .expect("open meta")
        .expect("meta db");
    let mut key = Vec::from(b"sm2:".as_slice());
    key.extend_from_slice(db_name.as_bytes());
    let raw = meta_db
        .get(&rtxn, key.as_slice())
        .expect("get")
        .expect("sm2");
    assert_eq!(raw.len(), 20);
    u32::from_le_bytes(raw[8..12].try_into().unwrap())
}

fn s2i_meta_key(db_id: u32, series_key: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(8 + series_key.len());
    key.extend_from_slice(b"s2i:");
    key.extend_from_slice(&db_id.to_be_bytes());
    key.extend_from_slice(series_key.as_bytes());
    key
}

fn i2s_meta_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..4].copy_from_slice(b"i2s:");
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key[8..16].copy_from_slice(&series_id.to_be_bytes());
    key
}

fn sc3_meta_key(db_id: u32, series_id: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..4].copy_from_slice(b"sc3:");
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key[8..16].copy_from_slice(&series_id.to_be_bytes());
    key
}

fn ni2_meta_key(db_id: u32) -> [u8; 8] {
    let mut key = [0_u8; 8];
    key[0..4].copy_from_slice(b"ni2:");
    key[4..8].copy_from_slice(&db_id.to_be_bytes());
    key
}

fn sample_key_16(series_id: u64, ts: u64) -> [u8; 16] {
    let mut key = [0_u8; 16];
    key[0..8].copy_from_slice(&series_id.to_be_bytes());
    key[8..16].copy_from_slice(&ts.to_be_bytes());
    key
}

#[allow(clippy::too_many_arguments)]
fn assert_all_entrypoints_fail_validation(
    store: &LmdbTimeseriesStore,
    shadow: &Path,
    backup: &Path,
    series_keys: &[&str],
    source_epoch: u32,
    target_epoch: u32,
    registry: &MigrationRegistry,
    check_artifacts: bool,
    label: &str,
) {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let fp_err = compute_source_fingerprint(store.env())
        .expect_err(&format!("{label}: compute_source_fingerprint must fail"));
    assert!(
        matches!(fp_err, MigrationError::Validation(_)),
        "{label}: expected Validation from compute_source_fingerprint, got {fp_err:?}"
    );

    let dry_err = MigrationRunner {
        registry,
        source_env: store.env(),
        shadow_dir: shadow,
        backup_dir: backup,
        series_keys,
        source_epoch,
        target_epoch,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect_err(&format!("{label}: dry_run must fail"));
    assert!(
        matches!(dry_err, MigrationError::Validation(_)),
        "{label}: expected Validation from dry_run, got {dry_err:?}"
    );

    let run_err = MigrationRunner {
        registry,
        source_env: store.env(),
        shadow_dir: shadow,
        backup_dir: backup,
        series_keys,
        source_epoch,
        target_epoch,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .run()
    .expect_err(&format!("{label}: run must fail"));
    assert!(
        matches!(run_err, MigrationError::Validation(_)),
        "{label}: expected Validation from run, got {run_err:?}"
    );

    if check_artifacts {
        let verify_err = verify_migration_artifacts(store.env(), &codec, &auth)
            .expect_err(&format!("{label}: verify_migration_artifacts must fail"));
        assert!(
            matches!(verify_err, MigrationError::Validation(_)),
            "{label}: expected Validation from verify_migration_artifacts, got {verify_err:?}"
        );
    }
}

fn seed_migrated_epoch_1(live: &Path, rows: &[SeedSeries<'_>]) {
    let dir_parent = live.parent().expect("parent");
    let stem = live.file_name().expect("file_name").to_string_lossy();
    let shadow = dir_parent.join(format!("{stem}.init.shadow"));
    let backup = dir_parent.join(format!("{stem}.init.backup"));
    let store = open_store(live);
    let mut keys = Vec::with_capacity(rows.len());
    for (k, r) in rows {
        store.replace_history(k, r.clone()).expect("seed");
        keys.push(*k);
    }
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();
    let registry = MigrationRegistry::new().add::<IdentityStep<0>>();
    MigrationRunner::run_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &keys,
        0,
        1,
        &codec,
        &codec,
        &auth,
        None,
        None,
        run_policy(),
    )
    .expect("seed migrated epoch 1");
    if backup.exists() {
        std::fs::remove_dir_all(&backup).expect("remove init backup");
    }
}

#[test]
fn orphan_and_malformed_payload_keys_fail_closed_everywhere() {
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let cases: [(&str, Vec<u8>); 4] = [
        ("orphan_series_id_999", sample_key_16(999, 100).to_vec()),
        ("zero_series_id", sample_key_16(0, 100).to_vec()),
        ("short_15_byte_key", vec![1_u8; 15]),
        ("long_17_byte_key", vec![1_u8; 17]),
    ];

    for (label, bad_key) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let store = open_store(&live);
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
        assert_all_entrypoints_fail_validation(
            &store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &registry,
            true,
            label,
        );
    }
}

#[test]
fn corrupt_dictionary_bijection_fails_closed_in_source_and_migrated_envs() {
    let registry = MigrationRegistry::new().add::<V1ToV2>();

    // Case 1: s2i entry without matching i2s entry.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let store = open_store(&live);
        let db_id = read_db_id(store.env(), "ts");
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            let meta_db = store
                .env()
                .open_database::<heed::types::Bytes, heed::types::Bytes>(
                    &wtxn,
                    Some("__shared_lmdb_meta"),
                )
                .expect("open meta")
                .expect("meta db");
            let k = s2i_meta_key(db_id, "dangling_s2i");
            meta_db
                .put(&mut wtxn, k.as_slice(), &77_u64.to_be_bytes())
                .expect("put dangling s2i");
            wtxn.commit().expect("commit");
        }
        assert_all_entrypoints_fail_validation(
            &store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &registry,
            true,
            "s2i_without_i2s",
        );
    }

    // Case 2: i2s entry without matching s2i entry.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let store = open_store(&live);
        let db_id = read_db_id(store.env(), "ts");
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            let meta_db = store
                .env()
                .open_database::<heed::types::Bytes, heed::types::Bytes>(
                    &wtxn,
                    Some("__shared_lmdb_meta"),
                )
                .expect("open meta")
                .expect("meta db");
            let k = i2s_meta_key(db_id, 88);
            meta_db
                .put(&mut wtxn, k.as_slice(), b"dangling_i2s")
                .expect("put dangling i2s");
            wtxn.commit().expect("commit");
        }
        assert_all_entrypoints_fail_validation(
            &store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &registry,
            true,
            "i2s_without_s2i",
        );
    }

    // Case 3: s2i and i2s disagree on the series_key for the same series_id.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let store = open_store(&live);
        let db_id = read_db_id(store.env(), "ts");
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            let meta_db = store
                .env()
                .open_database::<heed::types::Bytes, heed::types::Bytes>(
                    &wtxn,
                    Some("__shared_lmdb_meta"),
                )
                .expect("open meta")
                .expect("meta db");
            let s2i_k = s2i_meta_key(db_id, "auth");
            let id = u64::from_be_bytes(
                meta_db
                    .get(&wtxn, s2i_k.as_slice())
                    .expect("get s2i")
                    .expect("auth id")
                    .try_into()
                    .unwrap(),
            );
            let i2s_k = i2s_meta_key(db_id, id);
            meta_db
                .put(&mut wtxn, i2s_k.as_slice(), b"tampered_name")
                .expect("tamper i2s");
            wtxn.commit().expect("commit");
        }
        assert_all_entrypoints_fail_validation(
            &store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &registry,
            true,
            "s2i_i2s_disagreement",
        );
    }

    // Case 4: ni2 next_series_id <= existing series_id.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("auth", vec![(1_u64, b"alice".as_slice())])]);
        let store = open_store(&live);
        let db_id = read_db_id(store.env(), "ts");
        {
            let mut wtxn = store.env().write_txn().expect("wtxn");
            let meta_db = store
                .env()
                .open_database::<heed::types::Bytes, heed::types::Bytes>(
                    &wtxn,
                    Some("__shared_lmdb_meta"),
                )
                .expect("open meta")
                .expect("meta db");
            let ni2_k = ni2_meta_key(db_id);
            meta_db
                .put(&mut wtxn, ni2_k.as_slice(), &1_u64.to_le_bytes())
                .expect("rewind ni2");
            wtxn.commit().expect("commit");
        }
        assert_all_entrypoints_fail_validation(
            &store,
            &shadow,
            &backup,
            &["auth"],
            1,
            2,
            &registry,
            true,
            "ni2_rewound",
        );
    }
}

#[test]
fn canonical_source_fingerprint_is_independent_of_series_id_assignment_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live_a = dir.path().join("live_a");
    let live_b = dir.path().join("live_b");

    let store_a = open_store(&live_a);
    store_a
        .replace_history("zeta", vec![(10_u64, b"z1".as_slice()), (20, b"z2")])
        .expect("a zeta");
    store_a
        .replace_history("alpha", vec![(1_u64, b"a1".as_slice()), (2, b"a2")])
        .expect("a alpha");

    let store_b = open_store(&live_b);
    store_b
        .replace_history("alpha", vec![(1_u64, b"a1".as_slice()), (2, b"a2")])
        .expect("b alpha");
    store_b
        .replace_history("zeta", vec![(10_u64, b"z1".as_slice()), (20, b"z2")])
        .expect("b zeta");

    // Verify series_ids are actually swapped between the two stores.
    let read_id = |store: &LmdbTimeseriesStore, series: &str| -> u64 {
        let db_id = read_db_id(store.env(), "ts");
        let rtxn = store.env().read_txn().expect("rtxn");
        let meta_db = store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(
                &rtxn,
                Some("__shared_lmdb_meta"),
            )
            .expect("open meta")
            .expect("meta db");
        let k = s2i_meta_key(db_id, series);
        u64::from_be_bytes(
            meta_db
                .get(&rtxn, k.as_slice())
                .expect("get")
                .expect("id")
                .try_into()
                .unwrap(),
        )
    };
    assert_ne!(read_id(&store_a, "alpha"), read_id(&store_b, "alpha"));

    let fp_a = compute_source_fingerprint(store_a.env()).expect("fp_a");
    let fp_b = compute_source_fingerprint(store_b.env()).expect("fp_b");
    assert_eq!(fp_a, fp_b);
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.backup");

    let store = open_store(&live);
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
    let report = MigrationRunner::run_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["legacy_metric", "raw_split", "merge_src_1", "merge_src_2"],
        0,
        2,
        &codec,
        &codec,
        &auth,
        None,
        None,
        run_policy(),
    )
    .expect("multi-step rename/split/merge migration");

    // Input: 1 + 1 + 2 + 1 = 5; Output: 1 + 3 + 3 = 7.
    assert_eq!(report.records_in, 5);
    assert_eq!(report.records_out, 7);

    // Reopen promoted live store under RotationPolicy::Circular { max_count: 3 }.
    let circular_store = LmdbTimeseriesStore::open(
        &live,
        StoreConfig::new("ts", RotationPolicy::Circular { max_count: 3 }),
        "post-migration-circular",
    )
    .expect("reopen circular");
    verify_migration_artifacts(circular_store.env(), &codec, &auth).expect("verify artifacts");

    // Verify exact sc3 counts were populated by migration.
    {
        let db_id = read_db_id(circular_store.env(), "ts");
        let rtxn = circular_store.env().read_txn().expect("rtxn");
        let meta_db = circular_store
            .env()
            .open_database::<heed::types::Bytes, heed::types::Bytes>(
                &rtxn,
                Some("__shared_lmdb_meta"),
            )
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

    // Post-migration write into merged_metric triggers circular eviction (max_count = 3).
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

    // Post-migration write into a brand-new series allocates cleanly via ni2 without collision.
    circular_store
        .upsert_sample("brand_new_series", 100_u64, b"hello", |_| Ok(()))
        .expect("insert brand new series");
    assert_eq!(
        circular_store
            .load_from("brand_new_series", 0)
            .expect("brand new"),
        vec![(100_u64, b"hello".to_vec())]
    );
    // Existing series remain intact after brand-new series allocation.
    assert_eq!(
        circular_store
            .load_from("v2::metric", 0)
            .expect("still intact"),
        vec![(10_u64, b"renamed:m10".to_vec())]
    );
}

#[test]
fn merge_collision_fails_closed_leaving_live_untouched() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.backup");

    seed_migrated_epoch_1(
        &live,
        &[
            ("merge_src_1", vec![(42_u64, b"one".as_slice())]),
            ("merge_src_2", vec![(42_u64, b"two".as_slice())]),
        ],
    );
    let store = open_store(&live);
    let registry = MigrationRegistry::new().add::<Merge1To2>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["merge_src_1", "merge_src_2"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &codec,
        codec_out: &codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: run_policy(),
    }
    .run()
    .expect_err("colliding merge must fail");
    assert!(
        err.to_string().contains("duplicate destination"),
        "unexpected error: {err}"
    );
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.backup");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();

    seed_migrated_epoch_1(
        &live,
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
    );
    let store = open_store(&live);

    // batch_size=2 commits checkpoint right at ("alpha", u64::MAX), then fails on ("beta", 0).
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["alpha", "beta"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &failing_codec,
        codec_out: &failing_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("first resumable run must fail on beta ts=0 after alpha ts=u64::MAX checkpoint");
    assert!(err.to_string().contains("decode failed"));

    let resuming_codec = AadRecordingCodec::default();
    let report = MigrationRunner::run_resumable_closing_store(
        &registry,
        store,
        &shadow,
        &backup,
        &["alpha", "beta"],
        1,
        2,
        &resuming_codec,
        &resuming_codec,
        &auth,
        None,
        None,
        RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    )
    .expect("resume past u64::MAX checkpoint must succeed cleanly");
    assert_eq!(report.records_in, 5);
    assert_eq!(report.records_out, 5);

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

    let live_store = open_store(&live);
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
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.backup");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();

    seed_migrated_epoch_1(
        &live,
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
    );
    let store = open_store(&live);
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");

    let run_fail = || {
        MigrationRunner {
            registry: &registry,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &["alpha", "beta"],
            source_epoch: 1,
            target_epoch: 2,
            codec_in: &failing_codec,
            codec_out: &failing_codec,
            manifest_auth: &auth,
            lossy_consent_verifier: None,
            progress: None,
            policies: RunnerPolicies {
                batch_size: 2,
                ..run_policy()
            },
        }
        .run_resumable()
    };

    let err = run_fail().expect_err("initial failure");
    assert!(err.to_string().contains("decode failed"));

    // Helper to rewrite last_key in shadow checkpoint_v2.
    let tamper_checkpoint = |new_series_idx: u64, new_last_key: &[u8]| {
        let shadow_env = unsafe {
            heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .open(&shadow)
                .expect("open shadow")
        };
        let mut wtxn = shadow_env.write_txn().expect("wtxn");
        let audit_db = shadow_env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(
                &wtxn,
                Some("__shared_lmdb_migration_audit"),
            )
            .expect("open audit")
            .expect("audit db");
        let orig = audit_db
            .get(&wtxn, b"checkpoint_v2")
            .expect("get cp")
            .expect("cp present")
            .to_vec();
        // Layout: ver(1) phase(1) consent(1) dropped(1) rec_in(8) rec_out(8) batch_idx(8) series_idx(8) key_len(4) key(...) tail(...)
        let orig_key_len = u32::from_le_bytes(orig[36..40].try_into().unwrap()) as usize;
        let tail = &orig[40 + orig_key_len..];
        let mut patched = Vec::with_capacity(40 + new_last_key.len() + tail.len());
        patched.extend_from_slice(&orig[..28]);
        patched.extend_from_slice(&new_series_idx.to_le_bytes());
        patched.extend_from_slice(&(new_last_key.len() as u32).to_le_bytes());
        patched.extend_from_slice(new_last_key);
        patched.extend_from_slice(tail);
        audit_db
            .put(&mut wtxn, b"checkpoint_v2", patched.as_slice())
            .expect("put patched cp");
        wtxn.commit().expect("commit");
        shadow_env.prepare_for_closing().wait();
    };

    let ok_codec = AadRecordingCodec::default();
    let resume_err = || {
        MigrationRunner {
            registry: &registry,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &["alpha", "beta"],
            source_epoch: 1,
            target_epoch: 2,
            codec_in: &ok_codec,
            codec_out: &ok_codec,
            manifest_auth: &auth,
            lossy_consent_verifier: None,
            progress: None,
            policies: RunnerPolicies {
                batch_size: 2,
                ..run_policy()
            },
        }
        .run_resumable()
    };

    // 1. Non-16-byte last_key.
    tamper_checkpoint(0, &[1_u8; 15]);
    let err = resume_err().expect_err("15-byte last_key must fail");
    assert!(
        err.to_string().contains("last_key length 15"),
        "unexpected error: {err}"
    );

    // 2. 16-byte last_key belonging to another series_id.
    tamper_checkpoint(0, &sample_key_16(999, 1));
    let err = resume_err().expect_err("out-of-bounds series_id last_key must fail");
    assert!(
        err.to_string().contains("outside series bounds"),
        "unexpected error: {err}"
    );
}

#[test]
fn resumable_rejects_checkpoint_pointing_to_unmapped_series() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.backup");
    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let auth = TestManifestAuth::default();
    let series_keys = ["alpha", "beta", "empty_unmapped"];

    seed_migrated_epoch_1(
        &live,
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
    );
    let store = open_store(&live);
    let failing_codec = AadRecordingCodec::with_fail_decode(b"fail-");
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &series_keys,
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &failing_codec,
        codec_out: &failing_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("initial failure");
    assert!(err.to_string().contains("decode failed"));

    // Patch checkpoint series_idx to 2 ("empty_unmapped" in canonical sorted order).
    {
        let shadow_env = unsafe {
            heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .max_dbs(16)
                .open(&shadow)
                .expect("open shadow")
        };
        let mut wtxn = shadow_env.write_txn().expect("wtxn");
        let audit_db = shadow_env
            .open_database::<heed::types::Bytes, heed::types::Bytes>(
                &wtxn,
                Some("__shared_lmdb_migration_audit"),
            )
            .expect("open audit")
            .expect("audit db");
        let mut cp = audit_db
            .get(&wtxn, b"checkpoint_v2")
            .expect("get cp")
            .expect("cp present")
            .to_vec();
        cp[28..36].copy_from_slice(&2_u64.to_le_bytes());
        audit_db
            .put(&mut wtxn, b"checkpoint_v2", cp.as_slice())
            .expect("put patched cp");
        wtxn.commit().expect("commit");
        shadow_env.prepare_for_closing().wait();
    }

    let ok_codec = AadRecordingCodec::default();
    let err = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &series_keys,
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &ok_codec,
        codec_out: &ok_codec,
        manifest_auth: &auth,
        lossy_consent_verifier: None,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect_err("checkpoint pointing to unmapped series must fail");
    assert!(
        err.to_string().contains("unmapped series empty_unmapped"),
        "unexpected error: {err}"
    );
}

struct EmitKeyLen503;

impl Migration for EmitKeyLen503 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push(
            "k".repeat(MAX_SERIES_KEY_BYTES),
            input.timestamp,
            input.plain.to_vec(),
        );
        Ok(())
    }
}

struct EmitKeyLen504;

impl Migration for EmitKeyLen504 {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push(
            "k".repeat(MAX_SERIES_KEY_BYTES + 1),
            input.timestamp,
            input.plain.to_vec(),
        );
        Ok(())
    }
}

struct EmitEmptyKey;

impl Migration for EmitEmptyKey {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push("", input.timestamp, input.plain.to_vec());
        Ok(())
    }
}

struct EmitNulKey;

impl Migration for EmitNulKey {
    const FROM: u32 = 1;
    const TO: u32 = 2;

    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError> {
        out.push("bad\0key", input.timestamp, input.plain.to_vec());
        Ok(())
    }
}

#[test]
fn boundary_series_key_lengths_in_migration_output() {
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

    // Exact MAX_SERIES_KEY_BYTES (503) succeeds and verifies.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("src", vec![(7_u64, b"payload".as_slice())])]);
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<EmitKeyLen503>();
        let report = MigrationRunner::run_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            &["src"],
            1,
            2,
            &codec,
            &codec,
            &auth,
            None,
            None,
            run_policy(),
        )
        .expect("503-byte output key must succeed");
        assert_eq!(report.records_out, 1);

        let live_store = open_store(&live);
        verify_migration_artifacts(live_store.env(), &codec, &auth).expect("verify 503-byte key");
        let expected_key = "k".repeat(MAX_SERIES_KEY_BYTES);
        assert_eq!(
            live_store.load_from(&expected_key, 0).expect("load 503"),
            vec![(7_u64, b"payload".to_vec())]
        );
    }

    // Invalid output keys (504 bytes, empty, interior NUL) fail closed leaving live untouched.
    let invalid_registries = [
        ("504_bytes", MigrationRegistry::new().add::<EmitKeyLen504>()),
        ("empty_key", MigrationRegistry::new().add::<EmitEmptyKey>()),
        ("nul_key", MigrationRegistry::new().add::<EmitNulKey>()),
    ];
    for (label, registry) in invalid_registries {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");
        seed_migrated_epoch_1(&live, &[("src", vec![(7_u64, b"intact".as_slice())])]);
        let store = open_store(&live);
        let err = MigrationRunner {
            registry: &registry,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &["src"],
            source_epoch: 1,
            target_epoch: 2,
            codec_in: &codec,
            codec_out: &codec,
            manifest_auth: &auth,
            lossy_consent_verifier: None,
            progress: None,
            policies: run_policy(),
        }
        .run()
        .expect_err(&format!("{label} must fail closed"));
        assert!(
            matches!(err, MigrationError::Validation(_)),
            "{label}: expected Validation, got {err:?}"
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
                prop_oneof![
                    Just(0_u64),
                    Just(u64::MAX),
                    1_u64..500_u64,
                ],
                proptest::collection::vec(any::<u8>(), 0..32),
                0..10,
            ),
            5,
        ),
        fail_seed in any::<usize>(),
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = dir.path().join("live");
        let shadow = dir.path().join("live.shadow");
        let backup = dir.path().join("live.backup");

        let candidate_names = ["s0", "s0:child", "s1", "s2::nested", "s3"];
        let selected_names = &candidate_names[..series_count];

        let mut total_rows = 0_usize;
        let mut seed_data: Vec<SeedSeries<'_>> = Vec::with_capacity(series_count);
        let mut expected: std::collections::BTreeMap<String, Vec<(u64, Vec<u8>)>> =
            std::collections::BTreeMap::new();

        for (idx, &name) in selected_names.iter().enumerate() {
            let map = &rows_per_series[idx];
            let rows = map.iter().map(|(&ts, v)| (ts, v.as_slice())).collect::<Vec<_>>();
            total_rows += rows.len();
            if !rows.is_empty() {
                let transformed = rows
                    .iter()
                    .map(|&(ts, v)| {
                        let mut out = b"v2:".to_vec();
                        out.extend_from_slice(v);
                        out.extend_from_slice(b":v3");
                        (ts, out)
                    })
                    .collect::<Vec<_>>();
                expected.insert(name.to_string(), transformed);
            }
            seed_data.push((name, rows));
        }

        seed_migrated_epoch_1(&live, &seed_data);
        let store = open_store(&live);
        let registry = MigrationRegistry::new().add::<V1ToV2>().add::<V2ToV3>();
        let auth = TestManifestAuth::default();

        if total_rows > 0 {
            let fail_at = fail_seed % total_rows;
            let fail_codec = FailAtDecodeIndexCodec::new(fail_at);
            let err = MigrationRunner {
                registry: &registry,
                source_env: store.env(),
                shadow_dir: &shadow,
                backup_dir: &backup,
                series_keys: selected_names,
                source_epoch: 1,
                target_epoch: 3,
                codec_in: &fail_codec,
                codec_out: &fail_codec,
                manifest_auth: &auth,
                lossy_consent_verifier: None,
                progress: None,
                policies: RunnerPolicies {
                    batch_size,
                    fsync_every_batch: false,
                    ..run_policy()
                },
            }
            .run_resumable()
            .expect_err("injected mid-run failure must abort first run");
            prop_assert!(err.to_string().contains("decode failed"));
        }

        let ok_codec = AadRecordingCodec::default();
        let report = MigrationRunner::run_resumable_closing_store(
            &registry,
            store,
            &shadow,
            &backup,
            selected_names,
            1,
            3,
            &ok_codec,
            &ok_codec,
            &auth,
            None,
            None,
            RunnerPolicies {
                batch_size,
                fsync_every_batch: false,
                ..run_policy()
            },
        )
        .expect("resumable completion must succeed");
        prop_assert_eq!(report.records_in, total_rows as u64);
        prop_assert_eq!(report.records_out, total_rows as u64);

        let live_store = open_store(&live);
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
