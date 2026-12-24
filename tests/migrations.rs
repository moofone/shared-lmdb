#![cfg(feature = "migrations")]

use std::path::Path;
use std::sync::Mutex;

use shared_lmdb::migrations::{
    AuthError, Codec, CodecAad, CodecError, ManifestAuthTag, ManifestAuthenticator, Migration,
    MigrationError, MigrationInput, MigrationOutSink, MigrationOutputRecord, MigrationRegistry,
    MigrationRunner, ProgressEvent, ProgressSink, RunnerPolicies, compute_lossy_consent_hash,
    verify_migration_artifacts,
};
use shared_lmdb::{LmdbTimeseriesStore, RotationPolicy, StoreConfig};

#[cfg(feature = "migrations-test")]
use proptest::prelude::*;

type SeenAad = (String, u64, Option<String>, u32, &'static str);
const TEST_AUTH_KEY: [u8; 32] = [42; 32];

fn open_store(root: &Path) -> LmdbTimeseriesStore {
    LmdbTimeseriesStore::open(
        root,
        StoreConfig::new("ts", RotationPolicy::Forever),
        "migration-test-store",
    )
    .expect("open store")
}

fn run_policy() -> RunnerPolicies {
    RunnerPolicies {
        batch_size: 2,
        fsync_every_batch: true,
        allow_lossy: false,
        require_admin_signature_for_lossy: true,
        validate_with_dry_run_first: false,
        lossy_consent_tag: None,
        target_key_encoding: None,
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

#[derive(Default)]
struct AadRecordingCodec {
    seen: Mutex<Vec<SeenAad>>,
    fail_decode_prefix: Option<Vec<u8>>,
    fail_encode_prefix: Option<Vec<u8>>,
}

impl AadRecordingCodec {
    fn with_fail_decode(prefix: &[u8]) -> Self {
        Self {
            seen: Mutex::new(Vec::new()),
            fail_decode_prefix: Some(prefix.to_vec()),
            fail_encode_prefix: None,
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
        [7; 32]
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
fn lossy_migration_with_required_manifest_auth_drops_records_only_with_lossy_policy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
    let registry = MigrationRegistry::new()
        .add::<V1ToV2>()
        .add::<V2ToV3>()
        .add::<LossyDrop>();
    let codec = AadRecordingCodec::default();
    let auth = TestManifestAuth::default();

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
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: None,
            ..run_policy()
        },
    }
    .dry_run()
    .expect_err("missing lossy consent tag must fail");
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

    // Preview without admin signature requirement to obtain the exact source fingerprint.
    let preview = MigrationRunner {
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
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: false,
            ..run_policy()
        },
    }
    .dry_run()
    .expect("preview dry run");

    let consent_hash = compute_lossy_consent_hash(1, 4, preview.manifest.source_fingerprint);
    let consent_tag = auth.sign_manifest(consent_hash).expect("sign consent");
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
        progress: None,
        policies: RunnerPolicies {
            allow_lossy: true,
            require_admin_signature_for_lossy: true,
            lossy_consent_tag: Some(consent_tag),
            ..run_policy()
        },
    }
    .dry_run()
    .expect("lossy dry run with signed consent tag");
    assert_eq!(report.records_in, 1);
    assert_eq!(report.records_out, 0);
}

#[test]
fn multi_output_migration_writes_explicit_destinations() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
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
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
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
        input_rows: vec![(1_u64, b"alice".to_vec()), (2, b"bob".to_vec())],
        expected_rows: vec![(1_u64, b"v2:alice".to_vec()), (2, b"v2:bob".to_vec())],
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
    let store = open_store(&live);
    store
        .replace_history(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
        )
        .expect("seed auth");
    store
        .replace_history("other", vec![(1_u64, b"untouched".as_slice())])
        .expect("seed other");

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
    {
        let store = open_store(&live);
        store
            .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: run_policy(),
        }
        .run()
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
    assert!(manifest.contains("auth_tag="));
    assert!(live.join(".migration.manifest.history").exists());
    assert!(!live.join(".in_progress").exists());
}

#[test]
fn commit_rejects_partial_series_selection_without_promoting_shadow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let store = open_store(&live);
    store
        .replace_history("tenant_a", vec![(1_u64, b"alice".as_slice())])
        .expect("seed tenant_a");
    store
        .replace_history("tenant_b", vec![(1_u64, b"bob".as_slice())])
        .expect("seed tenant_b");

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
    {
        let store = open_store(&live);
        store
            .replace_history(
                "auth",
                vec![(1_u64, b"alice".as_slice()), (2, b"bob".as_slice())],
            )
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: run_policy(),
        }
        .run()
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
    {
        let store = open_store(&live);
        store
            .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: run_policy(),
        }
        .run()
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
    {
        let store = open_store(&live);
        store
            .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: run_policy(),
        }
        .run()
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
    {
        let store = open_store(&live);
        store
            .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: run_policy(),
        }
        .run()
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
    {
        let store = open_store(&live);
        store
            .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: run_policy(),
        }
        .run()
        .expect("run");
    }
    std::fs::write(live.join(".in_progress"), "stale").expect("write sentinel");

    let live_store = open_store(&live);
    let err = verify_migration_artifacts(live_store.env(), &codec, &TestManifestAuth::default())
        .expect_err("sentinel must fail");
    assert!(err.to_string().contains("sentinel is present"));
}

#[test]
fn shadow_payload_validation_aborts_before_promotion_when_encoded_payload_is_not_decodable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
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
    {
        let store = open_store(&live);
        store
            .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let registry = MigrationRegistry::new().add::<V1ToV2>();
        let codec = AadRecordingCodec::default();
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
            manifest_auth: &TestManifestAuth::default(),
            progress: None,
            policies: RunnerPolicies::default(),
        }
        .run()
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
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"bad-record".as_slice())])
        .expect("seed");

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
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
    std::fs::create_dir_all(&shadow).expect("shadow dir");
    std::fs::write(shadow.join(".in_progress"), "source_epoch=9\n").expect("sentinel");
    std::fs::write(shadow.join("junk"), "stale").expect("junk");

    let registry = MigrationRegistry::new().add::<V1ToV2>();
    let codec = AadRecordingCodec::default();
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
        manifest_auth: &TestManifestAuth::default(),
        progress: None,
        policies: run_policy(),
    }
    .run_resumable()
    .expect("resumable");

    assert!(!shadow.exists());
    assert!(!backup.join("junk").exists());
    drop(store);
    assert_eq!(
        open_store(&live).load_from("auth", 0).expect("live rows")[0].1,
        b"v2:alice"
    );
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
        let store = open_store(&live);
        let samples = rows
            .iter()
            .map(|(ts, raw)| (u64::from(*ts), raw.as_slice()))
            .collect::<Vec<_>>();
        store.replace_history("auth", samples).expect("seed");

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

    {
        let store = open_store(&live);
        store
            .replace_history("tenant-a", vec![(1_u64, b"parent".as_slice())])
            .expect("seed parent");
        store
            .replace_history(
                "tenant-a:device-42",
                vec![
                    (1_u64, b"child-1".as_slice()),
                    (2_u64, b"child-2".as_slice()),
                ],
            )
            .expect("seed child");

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
            progress: None,
            policies: run_policy(),
        }
        .dry_run()
        .expect("hierarchical dry run");
        assert_eq!(dry.records_in, 3);
        assert_eq!(dry.records_out, 3);

        let committed = MigrationRunner {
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
            progress: None,
            policies: run_policy(),
        }
        .run()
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
fn multi_step_chain_validates_intermediate_and_final_outputs_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live");
    let shadow = dir.path().join("live.shadow");
    let backup = dir.path().join("live.preupgrade");
    let store = open_store(&live);
    store
        .replace_history(
            "auth",
            vec![(1_u64, b"alice".as_slice()), (2_u64, b"bob".as_slice())],
        )
        .expect("seed");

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
        vec![(1_u64, b"v3:alice".to_vec()), (2_u64, b"v3:bob".to_vec()),]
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

    {
        let store = open_store(&live);
        store
            .replace_history(
                "legacy_auth",
                vec![(1_u64, b"alice".as_slice()), (2_u64, b"bob".as_slice())],
            )
            .expect("seed");
        let report = MigrationRunner {
            registry: &registry,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &["legacy_auth"],
            source_epoch: 1,
            target_epoch: 2,
            codec_in: &codec,
            codec_out: &codec,
            manifest_auth: &auth,
            progress: None,
            policies: run_policy(),
        }
        .run()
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

    {
        let store = open_store(&live);
        store
            .replace_history(special_key, vec![(1_u64, b"alice".as_slice())])
            .expect("seed");
        let reg12 = MigrationRegistry::new().add::<V1ToV2>();
        MigrationRunner {
            registry: &reg12,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &[special_key],
            source_epoch: 1,
            target_epoch: 2,
            codec_in: &codec,
            codec_out: &codec,
            manifest_auth: &auth,
            progress: None,
            policies: run_policy(),
        }
        .run()
        .expect("migration 1->2");
    }

    {
        let store = open_store(&live);
        let verified_12 = verify_migration_artifacts(store.env(), &codec, &auth)
            .expect("verify 1->2 manifest escaping");
        assert_eq!(verified_12.manifest.series_keys, vec![special_key]);
        assert_eq!(verified_12.manifest.output_series_keys, vec![special_key]);

        let reg23 = MigrationRegistry::new().add::<V2ToV3>();
        MigrationRunner {
            registry: &reg23,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &[special_key],
            source_epoch: 2,
            target_epoch: 3,
            codec_in: &codec,
            codec_out: &codec,
            manifest_auth: &auth,
            progress: None,
            policies: run_policy(),
        }
        .run()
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
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");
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
        progress: None,
        policies: run_policy(),
    }
    .dry_run()
    .expect_err("shadow_dir == source_dir must fail");
    assert!(err_shadow.to_string().contains("non-overlapping"));

    // Hold the sibling migration lock exclusively from another file handle.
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

    let store = open_store(&live);
    store
        .replace_history(
            "auth",
            vec![
                (1_u64, b"ok-1".as_slice()),
                (2_u64, b"ok-2".as_slice()),
                (3_u64, b"fail-3".as_slice()),
                (4_u64, b"ok-4".as_slice()),
            ],
        )
        .expect("seed");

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
    let report = MigrationRunner {
        registry: &registry,
        source_env: store.env(),
        shadow_dir: &shadow,
        backup_dir: &backup,
        series_keys: &["auth"],
        source_epoch: 1,
        target_epoch: 2,
        codec_in: &resuming_codec,
        codec_out: &resuming_codec,
        manifest_auth: &auth,
        progress: None,
        policies: RunnerPolicies {
            batch_size: 2,
            ..run_policy()
        },
    }
    .run_resumable()
    .expect("resume succeeds from batch 0 checkpoint");
    assert_eq!(report.records_in, 4);
    assert_eq!(report.records_out, 4);

    // Source rows 1 and 2 (epoch 1) must NOT have been re-decoded or re-encoded
    // on resume, while final shadow validation (epoch 2) verifies all 4 rows.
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

    drop(store);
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
    let store = open_store(&live);
    store
        .replace_history("auth", vec![(1_u64, b"alice".as_slice())])
        .expect("seed");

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
