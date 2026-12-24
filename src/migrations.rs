use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::Write;
use std::ops::Bound;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use heed::types::{Bytes, DecodeIgnore, Str};
use heed::{Database, Env, EnvFlags, EnvOpenOptions, PutFlags, RoTxn, WithoutTls};
use thiserror::Error;

use crate::{
    DEFAULT_LMDB_MAX_DBS, EnvSchemaMeta, INTERNAL_RESERVED_DBS, KeyEncoding, LmdbError,
    LmdbTimeseriesStore, create_unique_temp_file, detect_legacy_encoding_in_txn, encode_key_with,
    fsync_dir_io, parse_timestamp_from_key_with, read_env_schema_meta, series_bounds_with,
    write_env_schema_meta,
};

/// Monotonic schema version identifier for timeseries payload migrations.
pub type SchemaEpoch = u32;
/// Payload format version tag carried inside application records.
pub type BodyVersion = u16;

const INTERNAL_DB_PREFIX: &str = "__shared_lmdb_";
const AUDIT_DB_NAME: &str = "__shared_lmdb_migration_audit";
const AUDIT_KEY: &[u8] = b"manifest_hash";
const CHECKPOINT_KEY: &[u8] = b"checkpoint_v1";
const SENTINEL_FILE: &str = ".in_progress";
const MANIFEST_FILE: &str = ".migration.manifest";
const MANIFEST_HISTORY_FILE: &str = ".migration.manifest.history";
const LOSSY_CONSENT_DOMAIN: &[u8] = b"shared-lmdb:migration:lossy-consent:v1";

static STAGING_NONCE: AtomicU64 = AtomicU64::new(1);

/// Single-epoch schema transformation step registered with [`MigrationRegistry`].
pub trait Migration: Send + Sync + 'static {
    /// Source schema epoch accepted by this step.
    const FROM: SchemaEpoch;
    /// Target schema epoch produced by this step (must equal `FROM + 1`).
    const TO: SchemaEpoch;
    /// Whether this step may drop records or irreversibly discard data.
    const LOSSY: bool = false;

    /// Transforms one decoded record from `FROM` into zero or more records for `TO`.
    fn migrate(
        input: MigrationInput<'_>,
        out: &mut MigrationOutSink<'_>,
    ) -> Result<(), MigrationError>;

    /// Validates a batch of records emitted by this migration step.
    fn validate_batch(_out: &[MigrationOutputRecord]) -> Result<(), MigrationError> {
        Ok(())
    }
}

/// Borrowed input record passed to [`Migration::migrate`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MigrationInput<'a> {
    pub series_key: &'a str,
    pub timestamp: u64,
    pub plain: &'a [u8],
}

/// Owned record produced by [`Migration::migrate`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationOutputRecord {
    pub series_key: String,
    pub timestamp: u64,
    pub plain: Vec<u8>,
}

/// Output collector passed to [`Migration::migrate`].
pub struct MigrationOutSink<'a> {
    records: &'a mut Vec<MigrationOutputRecord>,
}

impl<'a> MigrationOutSink<'a> {
    /// Creates a new sink appending emitted records into `records`.
    pub fn new(records: &'a mut Vec<MigrationOutputRecord>) -> Self {
        Self { records }
    }

    /// Emits a transformed record preserving the input `(series_key, timestamp)`.
    pub fn push_same_key(&mut self, input: MigrationInput<'_>, plain: impl Into<Vec<u8>>) {
        self.push(input.series_key, input.timestamp, plain);
    }

    /// Emits a transformed record with an explicit destination `(series_key, timestamp)`.
    pub fn push(
        &mut self,
        series_key: impl Into<String>,
        timestamp: u64,
        plain: impl Into<Vec<u8>>,
    ) {
        self.records.push(MigrationOutputRecord {
            series_key: series_key.into(),
            timestamp,
            plain: plain.into(),
        });
    }
}

/// Detached authentication tag covering a manifest hash or lossy consent digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestAuthTag(pub Vec<u8>);

/// Signer and verifier for migration manifests and lossy migration consent tags.
pub trait ManifestAuthenticator: Send + Sync {
    /// Signs a 32-byte digest and returns its detached authentication tag.
    fn sign_manifest(&self, manifest_hash: [u8; 32]) -> Result<ManifestAuthTag, AuthError>;
    /// Verifies `tag` against a 32-byte digest.
    fn verify_manifest(
        &self,
        manifest_hash: [u8; 32],
        tag: &ManifestAuthTag,
    ) -> Result<(), AuthError>;
}

/// Error returned by [`ManifestAuthenticator`] operations.
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("{0}")]
    Message(String),
}

/// Record payload encoder/decoder bound to [`CodecAad`] context.
pub trait Codec: Send + Sync {
    /// Decodes and authenticates a stored payload byte slice.
    fn decode(&self, raw: &[u8], aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError>;
    /// Encodes and authenticates a plaintext payload byte slice.
    fn encode(&self, plain: &[u8], aad: CodecAad<'_>) -> Result<Vec<u8>, CodecError>;
    /// Returns a 32-byte fingerprint uniquely identifying the codec key/configuration.
    fn key_fingerprint(&self) -> [u8; 32];
}

/// Additional authenticated data bound to each encoded timeseries record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodecAad<'a> {
    pub series_key: &'a str,
    pub timestamp: u64,
    pub sub_db_name: Option<&'a str>,
    pub schema_epoch: SchemaEpoch,
}

/// Error returned by [`Codec::encode`] or [`Codec::decode`].
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("{0}")]
    Message(String),
}

/// Errors returned when validating or planning a [`MigrationRegistry`] chain.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum RegistryError {
    #[error("target epoch {to} is lower than source epoch {from}")]
    Backward { from: SchemaEpoch, to: SchemaEpoch },
    #[error("missing migration step from epoch {0}")]
    Gap(SchemaEpoch),
    #[error("duplicate migration step {from}->{to}")]
    Duplicate { from: SchemaEpoch, to: SchemaEpoch },
    #[error("invalid migration step {from}->{to}")]
    InvalidStep { from: SchemaEpoch, to: SchemaEpoch },
    #[error("lossy migration step {from}->{to} requires explicit policy consent")]
    LossyRejected { from: SchemaEpoch, to: SchemaEpoch },
}

/// Errors returned by migration execution, locking, validation, and verification.
#[non_exhaustive]
#[derive(Debug, Error)]
pub enum MigrationError {
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error("migration lock is already held at {0}")]
    Locked(PathBuf),
    #[error("{context}: {source}")]
    Io {
        context: String,
        #[source]
        source: std::io::Error,
    },
    #[error("{context}: {source}")]
    Heed {
        context: String,
        #[source]
        source: heed::Error,
    },
    #[error("{context}: {source}")]
    Codec {
        context: String,
        #[source]
        source: CodecError,
    },
    #[error("{context}: {source}")]
    Auth {
        context: String,
        #[source]
        source: AuthError,
    },
    #[error("{0}")]
    Validation(String),
}

#[derive(Clone, Copy)]
struct MigrationStep {
    from: SchemaEpoch,
    to: SchemaEpoch,
    lossy: bool,
    migrate: fn(MigrationInput<'_>, &mut MigrationOutSink<'_>) -> Result<(), MigrationError>,
    validate_batch: fn(&[MigrationOutputRecord]) -> Result<(), MigrationError>,
}

impl MigrationStep {
    fn from_type<M: Migration>() -> Self {
        Self {
            from: M::FROM,
            to: M::TO,
            lossy: M::LOSSY,
            migrate: M::migrate,
            validate_batch: M::validate_batch,
        }
    }
}

/// Registry of single-epoch [`Migration`] steps validated into contiguous upgrade chains.
#[derive(Clone, Default)]
pub struct MigrationRegistry {
    steps: Vec<MigrationStep>,
}

impl MigrationRegistry {
    /// Creates an empty migration registry.
    pub const fn new() -> Self {
        Self { steps: Vec::new() }
    }

    /// Registers a migration step type `M` with this registry.
    pub fn add<M: Migration>(mut self) -> Self {
        self.steps.push(MigrationStep::from_type::<M>());
        self
    }

    /// Validates that a contiguous non-lossy chain exists from `from` to `to`.
    pub fn validate_chain(&self, from: SchemaEpoch, to: SchemaEpoch) -> Result<(), RegistryError> {
        self.plan(from, to, false).map(|_| ())
    }

    fn plan(
        &self,
        from: SchemaEpoch,
        to: SchemaEpoch,
        allow_lossy: bool,
    ) -> Result<Vec<MigrationStep>, RegistryError> {
        if to < from {
            return Err(RegistryError::Backward { from, to });
        }
        let mut seen = BTreeSet::new();
        let mut by_from = BTreeMap::new();
        for step in &self.steps {
            if step.to <= step.from {
                return Err(RegistryError::InvalidStep {
                    from: step.from,
                    to: step.to,
                });
            }
            if !seen.insert((step.from, step.to)) || by_from.insert(step.from, *step).is_some() {
                return Err(RegistryError::Duplicate {
                    from: step.from,
                    to: step.to,
                });
            }
        }

        let mut epoch = from;
        let mut out = Vec::new();
        while epoch < to {
            let step = by_from
                .get(&epoch)
                .copied()
                .ok_or(RegistryError::Gap(epoch))?;
            if step.to != epoch.saturating_add(1) {
                return Err(RegistryError::Gap(epoch));
            }
            if step.lossy && !allow_lossy {
                return Err(RegistryError::LossyRejected {
                    from: step.from,
                    to: step.to,
                });
            }
            out.push(step);
            epoch = step.to;
        }
        Ok(out)
    }
}

/// Observer receiving migration lifecycle progress events.
pub trait ProgressSink: Send + Sync {
    /// Handles a progress event emitted during migration execution.
    fn on_event(&self, event: ProgressEvent<'_>);
}

/// Lifecycle progress events emitted by [`MigrationRunner`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProgressEvent<'a> {
    Started {
        source_epoch: SchemaEpoch,
        target_epoch: SchemaEpoch,
        expected_records: u64,
    },
    BatchCommitted {
        batch_index: u64,
        records_in: u64,
        records_out: u64,
    },
    Finished {
        records_in: u64,
        records_out: u64,
        manifest_hash: &'a str,
    },
}

/// Operational policy controls for [`MigrationRunner`].
#[derive(Debug, Clone)]
pub struct RunnerPolicies {
    pub batch_size: usize,
    pub fsync_every_batch: bool,
    pub allow_lossy: bool,
    pub require_admin_signature_for_lossy: bool,
    pub validate_with_dry_run_first: bool,
    /// Optional detached administrator signature over [`compute_lossy_consent_hash`].
    pub lossy_consent_tag: Option<ManifestAuthTag>,
    /// Optional target [`KeyEncoding`] for the migrated shadow environment.
    /// Defaults to `None`, preserving the detected source encoding.
    pub target_key_encoding: Option<KeyEncoding>,
}

impl Default for RunnerPolicies {
    fn default() -> Self {
        Self {
            batch_size: 1024,
            fsync_every_batch: true,
            allow_lossy: false,
            require_admin_signature_for_lossy: true,
            validate_with_dry_run_first: true,
            lossy_consent_tag: None,
            target_key_encoding: None,
        }
    }
}

/// Computes the domain-separated BLAKE3 digest authorized by an administrator
/// before executing a lossy migration when
/// [`RunnerPolicies::require_admin_signature_for_lossy`] is enabled.
pub fn compute_lossy_consent_hash(
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    source_fingerprint: [u8; 32],
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(LOSSY_CONSENT_DOMAIN);
    hasher.update(&source_epoch.to_le_bytes());
    hasher.update(&target_epoch.to_le_bytes());
    hasher.update(&source_fingerprint);
    *hasher.finalize().as_bytes()
}

/// Signed manifest recording inputs, outputs, fingerprints, and record counts
/// for a completed migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationManifest {
    pub source_epoch: SchemaEpoch,
    pub target_epoch: SchemaEpoch,
    pub source_path: PathBuf,
    pub database_name: String,
    pub series_keys: Vec<String>,
    /// Distinct destination series keys emitted into the migrated environment.
    pub output_series_keys: Vec<String>,
    pub records_in: u64,
    pub records_out: u64,
    pub source_fingerprint: [u8; 32],
    pub codec_in_fingerprint: [u8; 32],
    pub codec_out_fingerprint: [u8; 32],
    pub manifest_hash: [u8; 32],
    pub auth_tag: ManifestAuthTag,
}

impl MigrationManifest {
    /// Returns [`Self::manifest_hash`] encoded as lowercase hexadecimal.
    pub fn manifest_hash_hex(&self) -> String {
        hex_lower(&self.manifest_hash)
    }

    /// Returns [`Self::auth_tag`] encoded as lowercase hexadecimal.
    pub fn auth_tag_hex(&self) -> String {
        hex_lower(&self.auth_tag.0)
    }

    /// Verifies manifest hash integrity, output codec fingerprint, and auth tag.
    pub fn verify(
        &self,
        codec_out_fingerprint: [u8; 32],
        manifest_auth: &dyn ManifestAuthenticator,
    ) -> Result<(), MigrationError> {
        let expected_hash = manifest_hash(self);
        if self.manifest_hash != expected_hash {
            return Err(MigrationError::Validation(
                "migration manifest hash mismatch".to_string(),
            ));
        }
        if self.codec_out_fingerprint != codec_out_fingerprint {
            return Err(MigrationError::Validation(
                "migration manifest codec fingerprint mismatch".to_string(),
            ));
        }
        manifest_auth
            .verify_manifest(self.manifest_hash, &self.auth_tag)
            .map_err(|source| MigrationError::Auth {
                context: "migration manifest authentication failed".to_string(),
                source,
            })?;
        Ok(())
    }
}

/// Summary report returned after a successful migration or dry run.
#[derive(Debug, Clone)]
pub struct MigrationReport {
    pub records_in: u64,
    pub records_out: u64,
    pub elapsed: Duration,
    pub manifest: MigrationManifest,
}

/// Coordinates shadow-copy LMDB schema migrations with locking, validation,
/// manifest authentication, optional resumable checkpointing, and atomic promotion.
pub struct MigrationRunner<'a> {
    pub registry: &'a MigrationRegistry,
    pub source_env: &'a Env<WithoutTls>,
    pub shadow_dir: &'a Path,
    pub backup_dir: &'a Path,
    pub series_keys: &'a [&'a str],
    pub source_epoch: SchemaEpoch,
    pub target_epoch: SchemaEpoch,
    pub codec_in: &'a dyn Codec,
    pub codec_out: &'a dyn Codec,
    pub manifest_auth: &'a dyn ManifestAuthenticator,
    pub progress: Option<&'a dyn ProgressSink>,
    pub policies: RunnerPolicies,
}

/// Verified manifest and output record count returned by [`verify_migration_artifacts`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedMigrationArtifacts {
    pub manifest: MigrationManifest,
    pub records_out: u64,
}

/// Verifies a migrated environment's manifest file, sentinel absence, audit record,
/// codec fingerprint, and persisted destination record count.
pub fn verify_migration_artifacts(
    env: &Env<WithoutTls>,
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<VerifiedMigrationArtifacts, MigrationError> {
    let manifest_path = env.path().join(MANIFEST_FILE);
    let manifest_text =
        fs::read_to_string(&manifest_path).map_err(|source| MigrationError::Io {
            context: format!("failed to read manifest {}", manifest_path.display()),
            source,
        })?;
    let manifest = parse_manifest(manifest_text.as_str())?;
    manifest.verify(codec_out.key_fingerprint(), manifest_auth)?;
    if env.path().join(SENTINEL_FILE).exists() {
        return Err(MigrationError::Validation(
            "migration sentinel is present in verified env".to_string(),
        ));
    }

    let rtxn = env.read_txn().map_err(|source| MigrationError::Heed {
        context: "failed to open read transaction for artifact verification".to_string(),
        source,
    })?;
    verify_audit_record_in_txn(env, &rtxn, &manifest)?;
    let db = open_payload_db(env, &rtxn, manifest.database_name.as_str())?;
    let encoding = resolve_encoding_in_txn(env, &rtxn, db)?;
    let output_series_keys = manifest
        .output_series_keys
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let records_out = count_selected_records_in_txn(&rtxn, db, &output_series_keys, encoding)?;
    if records_out != manifest.records_out {
        return Err(MigrationError::Validation(format!(
            "manifest records_out mismatch: manifest={}, env={records_out}",
            manifest.records_out
        )));
    }
    Ok(VerifiedMigrationArtifacts {
        manifest,
        records_out,
    })
}

/// Test harness utilities enabled under the `migrations-test` feature.
#[cfg(feature = "migrations-test")]
pub mod test_harness {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::{LmdbTimeseriesStore, RotationPolicy, StoreConfig};

    static FIXTURE_ID: AtomicU64 = AtomicU64::new(1);

    struct TempRootGuard(PathBuf);

    impl Drop for TempRootGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// Declarative input/output fixture specification for [`run_fixture_corpus`].
    pub struct MigrationFixtureSpec<'a> {
        pub registry: &'a MigrationRegistry,
        pub series_key: &'a str,
        pub source_epoch: SchemaEpoch,
        pub target_epoch: SchemaEpoch,
        pub codec_in: &'a dyn Codec,
        pub codec_out: &'a dyn Codec,
        pub manifest_auth: &'a dyn ManifestAuthenticator,
        pub input_rows: Vec<(u64, Vec<u8>)>,
        pub expected_rows: Vec<(u64, Vec<u8>)>,
        pub policies: RunnerPolicies,
    }

    /// Executes a migration fixture in an isolated temporary directory, always
    /// cleaning up temporary files even when validation fails.
    pub fn run_fixture_corpus(
        spec: MigrationFixtureSpec<'_>,
    ) -> Result<MigrationReport, MigrationError> {
        let fixture_id = FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-migration-fixture-{}-{fixture_id}",
            std::process::id()
        ));
        if root.exists() {
            fs::remove_dir_all(&root).map_err(|source| MigrationError::Io {
                context: format!("failed to reset fixture root {}", root.display()),
                source,
            })?;
        }
        let _cleanup = TempRootGuard(root.clone());

        let live = root.join("live");
        let shadow = root.join("live.shadow");
        let backup = root.join("live.preupgrade");
        let store = LmdbTimeseriesStore::open(
            &live,
            StoreConfig::new("fixture", RotationPolicy::Forever),
            "migration-fixture",
        )
        .map_err(store_error)?;
        let seed_rows = spec
            .input_rows
            .iter()
            .map(|(timestamp, raw)| (*timestamp, raw.as_slice()))
            .collect::<Vec<_>>();
        store
            .replace_history(spec.series_key, seed_rows)
            .map_err(store_error)?;

        let report = MigrationRunner {
            registry: spec.registry,
            source_env: store.env(),
            shadow_dir: &shadow,
            backup_dir: &backup,
            series_keys: &[spec.series_key],
            source_epoch: spec.source_epoch,
            target_epoch: spec.target_epoch,
            codec_in: spec.codec_in,
            codec_out: spec.codec_out,
            manifest_auth: spec.manifest_auth,
            progress: None,
            policies: spec.policies,
        }
        .dry_run()?;

        let migrated = LmdbTimeseriesStore::open(
            &shadow,
            StoreConfig::new("fixture", RotationPolicy::Forever),
            "migration-fixture-shadow",
        )
        .map_err(store_error)?
        .load_from(spec.series_key, 0)
        .map_err(store_error)?;
        if migrated != spec.expected_rows {
            return Err(MigrationError::Validation(format!(
                "migration fixture mismatch: expected {} rows, got {} rows",
                spec.expected_rows.len(),
                migrated.len()
            )));
        }
        Ok(report)
    }

    fn store_error(err: LmdbError) -> MigrationError {
        MigrationError::Validation(format!("migration fixture store error: {err}"))
    }
}

impl<'a> MigrationRunner<'a> {
    /// Builds and validates the shadow environment, then atomically promotes it over
    /// `source_env.path()`.
    pub fn run(self) -> Result<MigrationReport, MigrationError> {
        self.run_inner(RunMode::Commit, ResumeMode::Fresh)
    }

    /// Builds and validates the shadow environment with per-batch LMDB checkpoints,
    /// resuming from existing progress when `.in_progress` matches the current source.
    pub fn run_resumable(self) -> Result<MigrationReport, MigrationError> {
        self.run_inner(RunMode::Commit, ResumeMode::Resumable)
    }

    /// Builds and validates the shadow environment without promoting it over the live directory.
    pub fn dry_run(self) -> Result<MigrationReport, MigrationError> {
        self.run_inner(RunMode::DryRun, ResumeMode::Fresh)
    }

    /// Runs a commit migration for `store`, cleanly closing `store` before
    /// atomically promoting `shadow_dir` over the live directory.
    #[allow(clippy::too_many_arguments)]
    pub fn run_closing_store(
        registry: &MigrationRegistry,
        store: LmdbTimeseriesStore,
        shadow_dir: &Path,
        backup_dir: &Path,
        series_keys: &[&str],
        source_epoch: SchemaEpoch,
        target_epoch: SchemaEpoch,
        codec_in: &dyn Codec,
        codec_out: &dyn Codec,
        manifest_auth: &dyn ManifestAuthenticator,
        progress: Option<&dyn ProgressSink>,
        policies: RunnerPolicies,
    ) -> Result<MigrationReport, MigrationError> {
        let (report, source_path, _lock) = {
            let runner = MigrationRunner {
                registry,
                source_env: store.env(),
                shadow_dir,
                backup_dir,
                series_keys,
                source_epoch,
                target_epoch,
                codec_in,
                codec_out,
                manifest_auth,
                progress,
                policies,
            };
            runner.prepare_and_build(RunMode::Commit, ResumeMode::Fresh)?
        };

        store.prepare_for_closing().wait();
        atomic_promote(&source_path, shadow_dir, backup_dir)?;

        if let Some(sink) = progress {
            let hash_hex = report.manifest.manifest_hash_hex();
            sink.on_event(ProgressEvent::Finished {
                records_in: report.records_in,
                records_out: report.records_out,
                manifest_hash: hash_hex.as_str(),
            });
        }
        Ok(report)
    }

    fn run_inner(
        self,
        mode: RunMode,
        resume_mode: ResumeMode,
    ) -> Result<MigrationReport, MigrationError> {
        let (report, source_path, _lock) = self.prepare_and_build(mode, resume_mode)?;
        if mode == RunMode::Commit {
            atomic_promote(&source_path, self.shadow_dir, self.backup_dir)?;
        }
        if let Some(progress) = self.progress {
            let manifest_hash_hex = report.manifest.manifest_hash_hex();
            progress.on_event(ProgressEvent::Finished {
                records_in: report.records_in,
                records_out: report.records_out,
                manifest_hash: manifest_hash_hex.as_str(),
            });
        }
        Ok(report)
    }

    fn prepare_and_build(
        &self,
        mode: RunMode,
        resume_mode: ResumeMode,
    ) -> Result<(MigrationReport, PathBuf, File), MigrationError> {
        let source_path = self.source_env.path().to_path_buf();
        validate_distinct_non_overlapping_paths(&source_path, self.shadow_dir, self.backup_dir)?;
        let lock_file = acquire_migration_lock(&source_path)?;

        if mode == RunMode::Commit && self.policies.validate_with_dry_run_first {
            let dry_shadow_dir = preflight_shadow_dir(self.shadow_dir)?;
            validate_distinct_non_overlapping_paths(
                &source_path,
                &dry_shadow_dir,
                self.backup_dir,
            )?;
            if dry_shadow_dir.exists() {
                fs::remove_dir_all(&dry_shadow_dir).map_err(|source| MigrationError::Io {
                    context: format!(
                        "failed to remove existing dry-run shadow {}",
                        dry_shadow_dir.display()
                    ),
                    source,
                })?;
            }
            let mut dry_policies = self.policies.clone();
            dry_policies.validate_with_dry_run_first = false;
            let dry_runner = MigrationRunner {
                registry: self.registry,
                source_env: self.source_env,
                shadow_dir: &dry_shadow_dir,
                backup_dir: self.backup_dir,
                series_keys: self.series_keys,
                source_epoch: self.source_epoch,
                target_epoch: self.target_epoch,
                codec_in: self.codec_in,
                codec_out: self.codec_out,
                manifest_auth: self.manifest_auth,
                progress: None,
                policies: dry_policies,
            };
            dry_runner.execute_build(RunMode::DryRun, ResumeMode::Fresh)?;
            fs::remove_dir_all(&dry_shadow_dir).map_err(|source| MigrationError::Io {
                context: format!(
                    "failed to remove successful dry-run shadow {}",
                    dry_shadow_dir.display()
                ),
                source,
            })?;
        }

        let report = self.execute_build(mode, resume_mode)?;
        Ok((report, source_path, lock_file))
    }

    fn execute_build(
        &self,
        mode: RunMode,
        resume_mode: ResumeMode,
    ) -> Result<MigrationReport, MigrationError> {
        let started = Instant::now();
        let batch_size = self.policies.batch_size.max(1);
        let plan = self.registry.plan(
            self.source_epoch,
            self.target_epoch,
            self.policies.allow_lossy,
        )?;
        let selected_series_keys = self
            .series_keys
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();

        let rtxn = self
            .source_env
            .read_txn()
            .map_err(|source| MigrationError::Heed {
                context: "failed to open source read transaction".to_string(),
                source,
            })?;
        let db_name = discover_single_payload_db(self.source_env, &rtxn)?;
        let source_db = open_payload_db(self.source_env, &rtxn, db_name.as_str())?;
        let source_meta =
            read_env_schema_meta(self.source_env, &rtxn).map_err(lmdb_err_to_migration_err)?;
        if let Some(meta) = source_meta
            && meta.schema_epoch > 0
            && meta.schema_epoch != self.source_epoch
        {
            return Err(MigrationError::Validation(format!(
                "source schema epoch mismatch: on-disk={}, expected={}",
                meta.schema_epoch, self.source_epoch
            )));
        }
        let source_encoding = match source_meta.and_then(|meta| meta.key_encoding) {
            Some(enc) => enc,
            None => detect_legacy_encoding_in_txn(&rtxn, source_db)
                .map_err(lmdb_err_to_migration_err)?
                .unwrap_or(KeyEncoding::AsciiPadded20),
        };
        let target_encoding = self.policies.target_key_encoding.unwrap_or(source_encoding);

        let source_fingerprint = source_fingerprint_in_txn(&rtxn, source_db)?;
        let mut lossy_consent_verified = false;
        if plan.iter().any(|step| step.lossy) {
            verify_lossy_consent(
                self.source_epoch,
                self.target_epoch,
                source_fingerprint,
                &self.policies,
                self.manifest_auth,
            )?;
            lossy_consent_verified = true;
        }

        let expected_records = count_selected_records_in_txn(
            &rtxn,
            source_db,
            &selected_series_keys,
            source_encoding,
        )?;
        if mode == RunMode::Commit {
            let total_records = count_all_records_in_txn(&rtxn, source_db)?;
            if expected_records != total_records {
                return Err(MigrationError::Validation(format!(
                    "commit migrations must include every source record: selected={expected_records}, total={total_records}"
                )));
            }
        }

        if let Some(progress) = self.progress {
            progress.on_event(ProgressEvent::Started {
                source_epoch: self.source_epoch,
                target_epoch: self.target_epoch,
                expected_records,
            });
        }

        let is_resuming = prepare_shadow(
            self.shadow_dir,
            resume_mode,
            self.source_epoch,
            self.target_epoch,
            target_encoding,
            source_fingerprint,
        )?;

        let shadow_env = open_shadow_env(self.shadow_dir, self.source_env)?;
        let checkpoint = if is_resuming {
            read_checkpoint(&shadow_env)?
        } else {
            None
        };
        let mut records_in = checkpoint.as_ref().map_or(0, |cp| cp.records_in);
        let mut records_out = checkpoint.as_ref().map_or(0, |cp| cp.records_out);
        let mut batch_index = checkpoint.as_ref().map_or(0, |cp| cp.batch_index);
        let mut output_series_keys = checkpoint
            .as_ref()
            .map_or_else(BTreeSet::new, |cp| cp.output_series_keys.clone());
        let mut output_batch = Vec::with_capacity(batch_size);

        {
            let mut wtxn = shadow_env
                .write_txn()
                .map_err(|source| MigrationError::Heed {
                    context: "failed to open shadow write transaction".to_string(),
                    source,
                })?;
            let shadow_db: Database<Bytes, Bytes> = shadow_env
                .create_database(&mut wtxn, Some(db_name.as_str()))
                .map_err(|source| MigrationError::Heed {
                    context: format!("failed to create shadow database {db_name}"),
                    source,
                })?;
            let audit_db: Database<Bytes, Bytes> = shadow_env
                .create_database(&mut wtxn, Some(AUDIT_DB_NAME))
                .map_err(|source| MigrationError::Heed {
                    context: "failed to create migration audit database".to_string(),
                    source,
                })?;
            write_env_schema_meta(
                &shadow_env,
                &mut wtxn,
                EnvSchemaMeta {
                    format_version: 1,
                    key_encoding: Some(target_encoding),
                    schema_epoch: self.target_epoch,
                    min_reader_epoch: self.target_epoch,
                },
            )
            .map_err(lmdb_err_to_migration_err)?;

            for (series_idx, series_key) in selected_series_keys.iter().enumerate() {
                let series_idx_u64 = series_idx as u64;
                let (min_key, max_key) =
                    series_bounds_with(series_key, 0, u64::MAX, source_encoding);
                let start_bound = if let Some(cp) = &checkpoint {
                    if series_idx_u64 < cp.series_idx {
                        continue;
                    }
                    if series_idx_u64 == cp.series_idx {
                        if cp.last_key.as_slice() < min_key.as_slice() {
                            return Err(MigrationError::Validation(
                                "corrupt migration checkpoint key precedes series start"
                                    .to_string(),
                            ));
                        }
                        if cp.last_key.as_slice() >= max_key.as_slice() {
                            continue;
                        }
                        Bound::Excluded(cp.last_key.as_slice())
                    } else {
                        Bound::Included(min_key.as_slice())
                    }
                } else {
                    Bound::Included(min_key.as_slice())
                };
                let range = (start_bound, Bound::Included(max_key.as_slice()));
                let iter =
                    source_db
                        .range(&rtxn, &range)
                        .map_err(|source| MigrationError::Heed {
                            context: format!("failed to iterate source series {series_key}"),
                            source,
                        })?;

                for row in iter {
                    let (key, raw) = row.map_err(|source| MigrationError::Heed {
                        context: format!("failed reading source row for series {series_key}"),
                        source,
                    })?;
                    let Some(timestamp) =
                        parse_timestamp_from_key_with(key, series_key, source_encoding)
                            .map_err(lmdb_err_to_migration_err)?
                    else {
                        continue;
                    };
                    let source_aad = CodecAad {
                        series_key,
                        timestamp,
                        sub_db_name: Some(db_name.as_str()),
                        schema_epoch: self.source_epoch,
                    };
                    let plain = self.codec_in.decode(raw, source_aad).map_err(|source| {
                        MigrationError::Codec {
                            context: format!(
                                "decode failed for series_key={series_key} ts={timestamp}"
                            ),
                            source,
                        }
                    })?;
                    let migrated = apply_plan(
                        MigrationInput {
                            series_key,
                            timestamp,
                            plain: plain.as_slice(),
                        },
                        &plan,
                    )?;

                    records_in = records_in.checked_add(1).ok_or_else(|| {
                        MigrationError::Validation("records_in overflow".to_string())
                    })?;

                    if migrated.is_empty() {
                        if !self.policies.allow_lossy {
                            return Err(MigrationError::Validation(
                                "migration dropped a record without allow_lossy".to_string(),
                            ));
                        }
                        if !lossy_consent_verified {
                            verify_lossy_consent(
                                self.source_epoch,
                                self.target_epoch,
                                source_fingerprint,
                                &self.policies,
                                self.manifest_auth,
                            )?;
                            lossy_consent_verified = true;
                        }
                    }

                    for record in migrated {
                        output_series_keys.insert(record.series_key.clone());
                        let target_aad = CodecAad {
                            series_key: record.series_key.as_str(),
                            timestamp: record.timestamp,
                            sub_db_name: Some(db_name.as_str()),
                            schema_epoch: self.target_epoch,
                        };
                        let encoded =
                            self.codec_out
                                .encode(&record.plain, target_aad)
                                .map_err(|source| MigrationError::Codec {
                                    context: format!(
                                        "encode failed for series_key={} ts={}",
                                        record.series_key, record.timestamp
                                    ),
                                    source,
                                })?;
                        let output_key = encode_key_with(
                            record.series_key.as_str(),
                            record.timestamp,
                            target_encoding,
                        );
                        shadow_db
                            .put_with_flags(
                                &mut wtxn,
                                PutFlags::NO_OVERWRITE,
                                output_key.as_slice(),
                                encoded.as_slice(),
                            )
                            .map_err(|source| match source {
                                heed::Error::Mdb(heed::MdbError::KeyExist) => {
                                    MigrationError::Validation(format!(
                                        "migration produced duplicate destination series_key={} ts={}",
                                        record.series_key, record.timestamp
                                    ))
                                }
                                other => MigrationError::Heed {
                                    context: format!(
                                        "failed writing shadow row for series_key={} ts={}",
                                        record.series_key, record.timestamp
                                    ),
                                    source: other,
                                },
                            })?;
                        output_batch.push(record);
                        records_out = records_out.checked_add(1).ok_or_else(|| {
                            MigrationError::Validation("records_out overflow".to_string())
                        })?;
                    }

                    if records_in.is_multiple_of(batch_size as u64) {
                        validate_steps(&plan, &output_batch)?;
                        output_batch.clear();
                        let next_batch_index = batch_index.checked_add(1).ok_or_else(|| {
                            MigrationError::Validation("batch index overflow".to_string())
                        })?;
                        if resume_mode == ResumeMode::Resumable {
                            let cp = MigrationCheckpoint {
                                records_in,
                                records_out,
                                batch_index: next_batch_index,
                                series_idx: series_idx_u64,
                                last_key: key.to_vec(),
                                output_series_keys: output_series_keys.clone(),
                            };
                            write_checkpoint_in_txn(audit_db, &mut wtxn, &cp)?;
                        }
                        wtxn.commit().map_err(|source| MigrationError::Heed {
                            context: "failed to commit shadow batch".to_string(),
                            source,
                        })?;
                        if self.policies.fsync_every_batch {
                            shadow_env
                                .force_sync()
                                .map_err(|source| MigrationError::Heed {
                                    context: "failed to fsync shadow batch".to_string(),
                                    source,
                                })?;
                        }
                        if let Some(progress) = self.progress {
                            progress.on_event(ProgressEvent::BatchCommitted {
                                batch_index,
                                records_in,
                                records_out,
                            });
                        }
                        batch_index = next_batch_index;
                        wtxn = shadow_env
                            .write_txn()
                            .map_err(|source| MigrationError::Heed {
                                context: "failed to open next shadow write transaction".to_string(),
                                source,
                            })?;
                    }
                }
            }

            validate_steps(&plan, &output_batch)?;
            wtxn.commit().map_err(|source| MigrationError::Heed {
                context: "failed to commit final shadow batch".to_string(),
                source,
            })?;
        }
        drop(rtxn);

        if records_in != expected_records {
            return Err(MigrationError::Validation(format!(
                "source record count changed during migration: expected {expected_records}, saw {records_in}"
            )));
        }

        let mut manifest = MigrationManifest {
            source_epoch: self.source_epoch,
            target_epoch: self.target_epoch,
            source_path: self.source_env.path().to_path_buf(),
            database_name: db_name,
            series_keys: selected_series_keys
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            output_series_keys: output_series_keys.into_iter().collect(),
            records_in,
            records_out,
            source_fingerprint,
            codec_in_fingerprint: self.codec_in.key_fingerprint(),
            codec_out_fingerprint: self.codec_out.key_fingerprint(),
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(Vec::new()),
        };
        manifest.manifest_hash = manifest_hash(&manifest);
        manifest.auth_tag = self
            .manifest_auth
            .sign_manifest(manifest.manifest_hash)
            .map_err(|source| MigrationError::Auth {
                context: "failed to authenticate migration manifest".to_string(),
                source,
            })?;

        write_audit_and_clear_checkpoint(&shadow_env, &manifest)?;
        validate_shadow_payloads(
            &shadow_env,
            &manifest,
            target_encoding,
            self.codec_out,
            self.manifest_auth,
        )?;
        shadow_env
            .force_sync()
            .map_err(|source| MigrationError::Heed {
                context: "failed to fsync complete shadow env".to_string(),
                source,
            })?;

        write_manifest_files_to_shadow(self.source_env.path(), self.shadow_dir, &manifest)?;
        let sentinel = self.shadow_dir.join(SENTINEL_FILE);
        if sentinel.exists() {
            fs::remove_file(&sentinel).map_err(|source| MigrationError::Io {
                context: format!("failed to remove sentinel {}", sentinel.display()),
                source,
            })?;
        }
        fsync_dir(self.shadow_dir)?;

        shadow_env.prepare_for_closing().wait();

        Ok(MigrationReport {
            records_in,
            records_out,
            elapsed: started.elapsed(),
            manifest,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RunMode {
    Commit,
    DryRun,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ResumeMode {
    Fresh,
    Resumable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MigrationCheckpoint {
    records_in: u64,
    records_out: u64,
    batch_index: u64,
    series_idx: u64,
    last_key: Vec<u8>,
    output_series_keys: BTreeSet<String>,
}

impl MigrationCheckpoint {
    fn encode(&self) -> Result<Vec<u8>, MigrationError> {
        let last_key_len = u32::try_from(self.last_key.len()).map_err(|_| {
            MigrationError::Validation("checkpoint last_key exceeds u32 length".to_string())
        })?;
        let out_count = u32::try_from(self.output_series_keys.len()).map_err(|_| {
            MigrationError::Validation(
                "checkpoint output_series_keys count exceeds u32".to_string(),
            )
        })?;
        let mut out = Vec::with_capacity(40 + self.last_key.len());
        out.extend_from_slice(&self.records_in.to_le_bytes());
        out.extend_from_slice(&self.records_out.to_le_bytes());
        out.extend_from_slice(&self.batch_index.to_le_bytes());
        out.extend_from_slice(&self.series_idx.to_le_bytes());
        out.extend_from_slice(&last_key_len.to_le_bytes());
        out.extend_from_slice(&self.last_key);
        out.extend_from_slice(&out_count.to_le_bytes());
        for key in &self.output_series_keys {
            let key_len = u32::try_from(key.len()).map_err(|_| {
                MigrationError::Validation("checkpoint series_key exceeds u32 length".to_string())
            })?;
            out.extend_from_slice(&key_len.to_le_bytes());
            out.extend_from_slice(key.as_bytes());
        }
        Ok(out)
    }

    fn decode(raw: &[u8]) -> Result<Self, MigrationError> {
        let mut cursor = 0_usize;
        let read_u64 = |cursor: &mut usize| -> Result<u64, MigrationError> {
            let end = cursor
                .checked_add(8)
                .ok_or_else(|| MigrationError::Validation("checkpoint truncated".to_string()))?;
            let slice = raw
                .get(*cursor..end)
                .ok_or_else(|| MigrationError::Validation("checkpoint truncated".to_string()))?;
            *cursor = end;
            Ok(u64::from_le_bytes(slice.try_into().expect("8 bytes")))
        };
        let read_u32 = |cursor: &mut usize| -> Result<u32, MigrationError> {
            let end = cursor
                .checked_add(4)
                .ok_or_else(|| MigrationError::Validation("checkpoint truncated".to_string()))?;
            let slice = raw
                .get(*cursor..end)
                .ok_or_else(|| MigrationError::Validation("checkpoint truncated".to_string()))?;
            *cursor = end;
            Ok(u32::from_le_bytes(slice.try_into().expect("4 bytes")))
        };
        let read_bytes = |cursor: &mut usize, len: usize| -> Result<&[u8], MigrationError> {
            let end = cursor
                .checked_add(len)
                .ok_or_else(|| MigrationError::Validation("checkpoint truncated".to_string()))?;
            let slice = raw
                .get(*cursor..end)
                .ok_or_else(|| MigrationError::Validation("checkpoint truncated".to_string()))?;
            *cursor = end;
            Ok(slice)
        };

        let records_in = read_u64(&mut cursor)?;
        let records_out = read_u64(&mut cursor)?;
        let batch_index = read_u64(&mut cursor)?;
        let series_idx = read_u64(&mut cursor)?;
        let last_key_len = read_u32(&mut cursor)? as usize;
        let last_key = read_bytes(&mut cursor, last_key_len)?.to_vec();
        let out_count = read_u32(&mut cursor)? as usize;
        let mut output_series_keys = BTreeSet::new();
        for _ in 0..out_count {
            let key_len = read_u32(&mut cursor)? as usize;
            let key_bytes = read_bytes(&mut cursor, key_len)?;
            let key = std::str::from_utf8(key_bytes).map_err(|err| {
                MigrationError::Validation(format!("checkpoint series_key is not utf8: {err}"))
            })?;
            output_series_keys.insert(key.to_string());
        }
        if cursor != raw.len() {
            return Err(MigrationError::Validation(
                "checkpoint contains trailing bytes".to_string(),
            ));
        }
        Ok(Self {
            records_in,
            records_out,
            batch_index,
            series_idx,
            last_key,
            output_series_keys,
        })
    }
}

fn read_checkpoint(env: &Env<WithoutTls>) -> Result<Option<MigrationCheckpoint>, MigrationError> {
    let rtxn = env.read_txn().map_err(|source| MigrationError::Heed {
        context: "failed to open read transaction for migration checkpoint".to_string(),
        source,
    })?;
    let Some(audit_db): Option<Database<Bytes, Bytes>> = env
        .open_database(&rtxn, Some(AUDIT_DB_NAME))
        .map_err(|source| MigrationError::Heed {
            context: "failed to open migration audit database for checkpoint".to_string(),
            source,
        })?
    else {
        return Ok(None);
    };
    let Some(raw) = audit_db
        .get(&rtxn, CHECKPOINT_KEY)
        .map_err(|source| MigrationError::Heed {
            context: "failed to read migration checkpoint".to_string(),
            source,
        })?
    else {
        return Ok(None);
    };
    MigrationCheckpoint::decode(raw).map(Some)
}

fn write_checkpoint_in_txn(
    audit_db: Database<Bytes, Bytes>,
    wtxn: &mut heed::RwTxn<'_>,
    checkpoint: &MigrationCheckpoint,
) -> Result<(), MigrationError> {
    let encoded = checkpoint.encode()?;
    audit_db
        .put(wtxn, CHECKPOINT_KEY, encoded.as_slice())
        .map_err(|source| MigrationError::Heed {
            context: "failed to write migration checkpoint".to_string(),
            source,
        })
}

fn verify_lossy_consent(
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    source_fingerprint: [u8; 32],
    policies: &RunnerPolicies,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<(), MigrationError> {
    if !policies.require_admin_signature_for_lossy {
        return Ok(());
    }
    let Some(tag) = policies.lossy_consent_tag.as_ref() else {
        return Err(MigrationError::Auth {
            context: "lossy migration requires admin lossy_consent_tag".to_string(),
            source: AuthError::Message("missing lossy consent tag".to_string()),
        });
    };
    let consent_hash = compute_lossy_consent_hash(source_epoch, target_epoch, source_fingerprint);
    manifest_auth
        .verify_manifest(consent_hash, tag)
        .map_err(|source| MigrationError::Auth {
            context: "lossy migration consent signature verification failed".to_string(),
            source,
        })
}

fn apply_plan(
    input: MigrationInput<'_>,
    plan: &[MigrationStep],
) -> Result<Vec<MigrationOutputRecord>, MigrationError> {
    let mut current = vec![MigrationOutputRecord {
        series_key: input.series_key.to_string(),
        timestamp: input.timestamp,
        plain: input.plain.to_vec(),
    }];
    for step in plan {
        let mut next = Vec::new();
        for record in &current {
            let mut sink = MigrationOutSink::new(&mut next);
            (step.migrate)(
                MigrationInput {
                    series_key: record.series_key.as_str(),
                    timestamp: record.timestamp,
                    plain: record.plain.as_slice(),
                },
                &mut sink,
            )?;
        }
        (step.validate_batch)(&next)?;
        current = next;
    }
    Ok(current)
}

fn validate_steps(
    plan: &[MigrationStep],
    batch: &[MigrationOutputRecord],
) -> Result<(), MigrationError> {
    if let Some(final_step) = plan.last() {
        (final_step.validate_batch)(batch)?;
    }
    Ok(())
}

fn open_payload_db(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    db_name: &str,
) -> Result<Database<Bytes, Bytes>, MigrationError> {
    env.open_database(rtxn, Some(db_name))
        .map_err(|source| MigrationError::Heed {
            context: format!("failed to open database {db_name}"),
            source,
        })?
        .ok_or_else(|| MigrationError::Validation(format!("database {db_name} not found")))
}

fn resolve_encoding_in_txn(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    db: Database<Bytes, Bytes>,
) -> Result<KeyEncoding, MigrationError> {
    if let Some(enc) = read_env_schema_meta(env, rtxn)
        .map_err(lmdb_err_to_migration_err)?
        .and_then(|meta| meta.key_encoding)
    {
        return Ok(enc);
    }
    Ok(detect_legacy_encoding_in_txn(rtxn, db)
        .map_err(lmdb_err_to_migration_err)?
        .unwrap_or(KeyEncoding::AsciiPadded20))
}

fn discover_single_payload_db(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
) -> Result<String, MigrationError> {
    let names_db: Database<Str, DecodeIgnore> = env
        .open_database(rtxn, None)
        .map_err(|source| MigrationError::Heed {
            context: "failed to open unnamed database for database discovery".to_string(),
            source,
        })?
        .ok_or_else(|| MigrationError::Validation("unnamed database not found".to_string()))?;

    let mut names = Vec::new();
    let iter = names_db.iter(rtxn).map_err(|source| MigrationError::Heed {
        context: "failed to iterate database names".to_string(),
        source,
    })?;
    for row in iter {
        let (name, ()) = row.map_err(|source| MigrationError::Heed {
            context: "failed reading database name".to_string(),
            source,
        })?;
        if !name.starts_with(INTERNAL_DB_PREFIX)
            && env
                .open_database::<Bytes, Bytes>(rtxn, Some(name))
                .map_err(|source| MigrationError::Heed {
                    context: format!("failed to probe database {name}"),
                    source,
                })?
                .is_some()
        {
            names.push(name.to_string());
        }
    }

    match names.as_slice() {
        [name] => Ok(name.clone()),
        [] => Err(MigrationError::Validation(
            "no named payload database found".to_string(),
        )),
        _ => Err(MigrationError::Validation(format!(
            "expected exactly one named payload database, found {}: {}",
            names.len(),
            names.join(",")
        ))),
    }
}

fn count_all_records_in_txn(
    rtxn: &RoTxn<'_>,
    db: Database<Bytes, Bytes>,
) -> Result<u64, MigrationError> {
    let mut count = 0_u64;
    let iter = db
        .remap_data_type::<DecodeIgnore>()
        .iter(rtxn)
        .map_err(|source| MigrationError::Heed {
            context: "failed to count all records in database".to_string(),
            source,
        })?;
    for row in iter {
        row.map_err(|source| MigrationError::Heed {
            context: "failed reading total count row".to_string(),
            source,
        })?;
        count = count
            .checked_add(1)
            .ok_or_else(|| MigrationError::Validation("record count overflow".to_string()))?;
    }
    Ok(count)
}

fn count_selected_records_in_txn(
    rtxn: &RoTxn<'_>,
    db: Database<Bytes, Bytes>,
    series_keys: &[&str],
    encoding: KeyEncoding,
) -> Result<u64, MigrationError> {
    let mut count = 0_u64;
    let key_only_db = db.remap_data_type::<DecodeIgnore>();
    for series_key in series_keys {
        let (min_key, max_key) = series_bounds_with(series_key, 0, u64::MAX, encoding);
        let range = (
            Bound::Included(min_key.as_slice()),
            Bound::Included(max_key.as_slice()),
        );
        let iter = key_only_db
            .range(rtxn, &range)
            .map_err(|source| MigrationError::Heed {
                context: format!("failed to count series {series_key}"),
                source,
            })?;
        for row in iter {
            let (key, ()) = row.map_err(|source| MigrationError::Heed {
                context: format!("failed reading count row for series {series_key}"),
                source,
            })?;
            if parse_timestamp_from_key_with(key, series_key, encoding)
                .map_err(lmdb_err_to_migration_err)?
                .is_some()
            {
                count = count.checked_add(1).ok_or_else(|| {
                    MigrationError::Validation("record count overflow".to_string())
                })?;
            }
        }
    }
    Ok(count)
}

fn source_fingerprint_in_txn(
    rtxn: &RoTxn<'_>,
    db: Database<Bytes, Bytes>,
) -> Result<[u8; 32], MigrationError> {
    let mut hasher = blake3::Hasher::new();
    let iter = db.iter(rtxn).map_err(|source| MigrationError::Heed {
        context: "failed to iterate source fingerprint".to_string(),
        source,
    })?;
    for row in iter {
        let (key, value) = row.map_err(|source| MigrationError::Heed {
            context: "failed reading source fingerprint row".to_string(),
            source,
        })?;
        update_len_prefixed(&mut hasher, key);
        update_len_prefixed(&mut hasher, value);
    }
    Ok(*hasher.finalize().as_bytes())
}

fn prepare_shadow(
    shadow_dir: &Path,
    resume_mode: ResumeMode,
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    target_encoding: KeyEncoding,
    source_fingerprint: [u8; 32],
) -> Result<bool, MigrationError> {
    let sentinel = shadow_dir.join(SENTINEL_FILE);
    let expected = sentinel_contents(
        source_epoch,
        target_epoch,
        target_encoding,
        source_fingerprint,
    );
    if shadow_dir.exists() {
        if resume_mode == ResumeMode::Resumable && sentinel.exists() {
            let existing = fs::read_to_string(&sentinel).map_err(|source| MigrationError::Io {
                context: format!("failed to read sentinel {}", sentinel.display()),
                source,
            })?;
            if existing == expected {
                return Ok(true);
            }
        }
        fs::remove_dir_all(shadow_dir).map_err(|source| MigrationError::Io {
            context: format!("failed to remove existing shadow {}", shadow_dir.display()),
            source,
        })?;
    }
    fs::create_dir_all(shadow_dir).map_err(|source| MigrationError::Io {
        context: format!("failed to create shadow {}", shadow_dir.display()),
        source,
    })?;
    write_atomic(&sentinel, expected.as_bytes())?;
    Ok(false)
}

fn preflight_shadow_dir(shadow_dir: &Path) -> Result<PathBuf, MigrationError> {
    let file_name = shadow_dir
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            MigrationError::Validation(format!(
                "shadow dir {} must have a valid utf8 final path component",
                shadow_dir.display()
            ))
        })?;
    Ok(shadow_dir.with_file_name(format!("{file_name}.dry-run")))
}

fn validate_distinct_non_overlapping_paths(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
) -> Result<(), MigrationError> {
    let source_norm = normalize_path(source_dir)?;
    let shadow_norm = normalize_path(shadow_dir)?;
    let backup_norm = normalize_path(backup_dir)?;

    let pairs = [
        ("source_dir", &source_norm, "shadow_dir", &shadow_norm),
        ("source_dir", &source_norm, "backup_dir", &backup_norm),
        ("shadow_dir", &shadow_norm, "backup_dir", &backup_norm),
    ];
    for (name_a, path_a, name_b, path_b) in pairs {
        if path_a == path_b || path_a.starts_with(path_b) || path_b.starts_with(path_a) {
            return Err(MigrationError::Validation(format!(
                "migration paths must be distinct and non-overlapping: {name_a}={} overlaps {name_b}={}",
                path_a.display(),
                path_b.display()
            )));
        }
    }
    Ok(())
}

fn normalize_path(path: &Path) -> Result<PathBuf, MigrationError> {
    if path.exists() {
        return fs::canonicalize(path).map_err(|source| MigrationError::Io {
            context: format!("failed to canonicalize path {}", path.display()),
            source,
        });
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|source| MigrationError::Io {
                context: "failed to resolve current working directory".to_string(),
                source,
            })?
            .join(path)
    };
    let mut cleaned = PathBuf::new();
    for component in abs.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                cleaned.pop();
            }
            other => cleaned.push(other.as_os_str()),
        }
    }
    let mut existing = cleaned.as_path();
    let mut suffix = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        suffix.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            break;
        };
        existing = parent;
    }
    let mut normalized = if existing.exists() {
        fs::canonicalize(existing).map_err(|source| MigrationError::Io {
            context: format!("failed to canonicalize ancestor {}", existing.display()),
            source,
        })?
    } else {
        PathBuf::new()
    };
    for part in suffix.into_iter().rev() {
        normalized.push(part);
    }
    Ok(normalized)
}

fn acquire_migration_lock(source_dir: &Path) -> Result<File, MigrationError> {
    let dir_name = source_dir
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            MigrationError::Validation(format!(
                "source dir {} must have a valid utf8 final path component",
                source_dir.display()
            ))
        })?;
    let parent = parent_dir_or_dot(source_dir)?;
    let lock_path = parent.join(format!(".{dir_name}.migration.lock"));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&lock_path)
        .map_err(|source| MigrationError::Io {
            context: format!("failed to open migration lock {}", lock_path.display()),
            source,
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(MigrationError::Locked(lock_path)),
        Err(TryLockError::Error(source)) => Err(MigrationError::Io {
            context: format!("failed to acquire migration lock {}", lock_path.display()),
            source,
        }),
    }
}

fn open_shadow_env(
    shadow_dir: &Path,
    source_env: &Env<WithoutTls>,
) -> Result<Env<WithoutTls>, MigrationError> {
    let map_size = source_env.info().map_size.max(64 * 1024);
    let max_readers = source_env.max_readers().max(1);
    let max_dbs = DEFAULT_LMDB_MAX_DBS.saturating_add(INTERNAL_RESERVED_DBS);
    // SAFETY: `shadow_dir` is owned exclusively by this migration under the
    // advisory migration lock, `WithoutTls` binds reader slots to transactions
    // rather than OS threads, and `NO_SYNC` is paired with explicit
    // `force_sync()` calls per policy and prior to closing.
    unsafe {
        EnvOpenOptions::new()
            .read_txn_without_tls()
            .map_size(map_size)
            .max_dbs(max_dbs)
            .max_readers(max_readers)
            .flags(EnvFlags::NO_SYNC)
            .open(shadow_dir)
    }
    .map_err(|source| MigrationError::Heed {
        context: format!("failed to open shadow env {}", shadow_dir.display()),
        source,
    })
}

fn write_audit_and_clear_checkpoint(
    env: &Env<WithoutTls>,
    manifest: &MigrationManifest,
) -> Result<(), MigrationError> {
    let mut wtxn = env.write_txn().map_err(|source| MigrationError::Heed {
        context: "failed to open audit write transaction".to_string(),
        source,
    })?;
    let audit_db: Database<Bytes, Bytes> = env
        .create_database(&mut wtxn, Some(AUDIT_DB_NAME))
        .map_err(|source| MigrationError::Heed {
            context: "failed to create migration audit database".to_string(),
            source,
        })?;
    let hash_hex = manifest.manifest_hash_hex();
    audit_db
        .put(&mut wtxn, AUDIT_KEY, hash_hex.as_bytes())
        .map_err(|source| MigrationError::Heed {
            context: "failed to write migration audit record".to_string(),
            source,
        })?;
    audit_db
        .delete(&mut wtxn, CHECKPOINT_KEY)
        .map_err(|source| MigrationError::Heed {
            context: "failed to clear migration checkpoint".to_string(),
            source,
        })?;
    wtxn.commit().map_err(|source| MigrationError::Heed {
        context: "failed to commit migration audit record".to_string(),
        source,
    })
}

fn verify_audit_record_in_txn(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    manifest: &MigrationManifest,
) -> Result<(), MigrationError> {
    let audit_db: Database<Bytes, Bytes> = env
        .open_database(rtxn, Some(AUDIT_DB_NAME))
        .map_err(|source| MigrationError::Heed {
            context: "failed to open migration audit database".to_string(),
            source,
        })?
        .ok_or_else(|| {
            MigrationError::Validation("migration audit database is missing".to_string())
        })?;
    let raw = audit_db
        .get(rtxn, AUDIT_KEY)
        .map_err(|source| MigrationError::Heed {
            context: "failed to read migration audit record".to_string(),
            source,
        })?
        .ok_or_else(|| {
            MigrationError::Validation("migration audit record is missing".to_string())
        })?;
    let audit_hash = std::str::from_utf8(raw)
        .map_err(|err| MigrationError::Validation(format!("audit hash is not utf8: {err}")))?;
    if audit_hash != manifest.manifest_hash_hex() {
        return Err(MigrationError::Validation(
            "migration audit hash does not match manifest".to_string(),
        ));
    }
    Ok(())
}

fn validate_shadow_payloads(
    env: &Env<WithoutTls>,
    manifest: &MigrationManifest,
    target_encoding: KeyEncoding,
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<(), MigrationError> {
    manifest.verify(codec_out.key_fingerprint(), manifest_auth)?;
    let rtxn = env.read_txn().map_err(|source| MigrationError::Heed {
        context: "failed to open shadow validation read transaction".to_string(),
        source,
    })?;
    verify_audit_record_in_txn(env, &rtxn, manifest)?;
    let db = open_payload_db(env, &rtxn, manifest.database_name.as_str())?;
    let output_series_keys = manifest
        .output_series_keys
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let records_out =
        count_selected_records_in_txn(&rtxn, db, &output_series_keys, target_encoding)?;
    if records_out != manifest.records_out {
        return Err(MigrationError::Validation(format!(
            "shadow records_out mismatch: manifest={}, shadow={records_out}",
            manifest.records_out
        )));
    }

    for series_key in &output_series_keys {
        let (min_key, max_key) = series_bounds_with(series_key, 0, u64::MAX, target_encoding);
        let range = (
            Bound::Included(min_key.as_slice()),
            Bound::Included(max_key.as_slice()),
        );
        let iter = db
            .range(&rtxn, &range)
            .map_err(|source| MigrationError::Heed {
                context: format!("failed to validate shadow series {series_key}"),
                source,
            })?;
        for row in iter {
            let (key, raw) = row.map_err(|source| MigrationError::Heed {
                context: format!("failed reading shadow row for series {series_key}"),
                source,
            })?;
            let Some(timestamp) = parse_timestamp_from_key_with(key, series_key, target_encoding)
                .map_err(lmdb_err_to_migration_err)?
            else {
                continue;
            };
            codec_out
                .decode(
                    raw,
                    CodecAad {
                        series_key,
                        timestamp,
                        sub_db_name: Some(manifest.database_name.as_str()),
                        schema_epoch: manifest.target_epoch,
                    },
                )
                .map_err(|source| MigrationError::Codec {
                    context: format!(
                        "shadow validation decode failed for series_key={series_key} ts={timestamp}"
                    ),
                    source,
                })?;
        }
    }
    Ok(())
}

fn atomic_promote(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
) -> Result<(), MigrationError> {
    let parent = parent_dir_or_dot(source_dir)?;
    let backup_prev = if backup_dir.exists() {
        let prev_path = sibling_staging_path(backup_dir, "prev")?;
        fs::rename(backup_dir, &prev_path).map_err(|source| MigrationError::Io {
            context: format!(
                "failed to stage existing backup {} to {}",
                backup_dir.display(),
                prev_path.display()
            ),
            source,
        })?;
        Some(prev_path)
    } else {
        None
    };

    if let Err(source) = fs::rename(source_dir, backup_dir) {
        if let Some(prev_path) = &backup_prev {
            let _ = fs::rename(prev_path, backup_dir);
        }
        return Err(MigrationError::Io {
            context: format!(
                "failed to rename source {} to backup {}",
                source_dir.display(),
                backup_dir.display()
            ),
            source,
        });
    }

    if let Err(source) = fs::rename(shadow_dir, source_dir) {
        let _ = fs::rename(backup_dir, source_dir);
        if let Some(prev_path) = &backup_prev {
            let _ = fs::rename(prev_path, backup_dir);
        }
        let _ = fsync_dir(parent);
        return Err(MigrationError::Io {
            context: format!(
                "failed to rename shadow {} to source {}",
                shadow_dir.display(),
                source_dir.display()
            ),
            source,
        });
    }

    fsync_dir(parent)?;
    if let Some(backup_parent) = backup_dir.parent().filter(|p| !p.as_os_str().is_empty())
        && backup_parent != parent
    {
        fsync_dir(backup_parent)?;
    }
    if let Some(prev_path) = backup_prev {
        let _ = fs::remove_dir_all(&prev_path);
    }
    Ok(())
}

fn sibling_staging_path(target: &Path, label: &str) -> Result<PathBuf, MigrationError> {
    let file_name = target
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            MigrationError::Validation(format!(
                "path {} must have a valid utf8 final path component",
                target.display()
            ))
        })?;
    let pid = std::process::id();
    for _ in 0..16 {
        let nonce = STAGING_NONCE.fetch_add(1, Ordering::Relaxed);
        let candidate = target.with_file_name(format!(".{file_name}.{label}.{pid}.{nonce}"));
        if !candidate.exists() {
            return Ok(candidate);
        }
    }
    Err(MigrationError::Validation(format!(
        "exhausted staging path attempts for {}",
        target.display()
    )))
}

fn write_manifest_files_to_shadow(
    source_dir: &Path,
    shadow_dir: &Path,
    manifest: &MigrationManifest,
) -> Result<(), MigrationError> {
    let body = manifest_text(manifest);
    write_atomic(&shadow_dir.join(MANIFEST_FILE), body.as_bytes())?;

    let source_history_path = source_dir.join(MANIFEST_HISTORY_FILE);
    let mut history_bytes = match fs::read(&source_history_path) {
        Ok(existing) => existing,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(source) => {
            return Err(MigrationError::Io {
                context: format!(
                    "failed to read existing manifest history {}",
                    source_history_path.display()
                ),
                source,
            });
        }
    };
    history_bytes.extend_from_slice(body.as_bytes());
    history_bytes.extend_from_slice(b"\n---\n");
    write_atomic(&shadow_dir.join(MANIFEST_HISTORY_FILE), &history_bytes)
}

fn manifest_hash(manifest: &MigrationManifest) -> [u8; 32] {
    let mut clone = manifest.clone();
    clone.manifest_hash = [0; 32];
    clone.auth_tag = ManifestAuthTag(Vec::new());
    *blake3::hash(manifest_text(&clone).as_bytes()).as_bytes()
}

fn manifest_text(manifest: &MigrationManifest) -> String {
    format!(
        "source_epoch={}\ntarget_epoch={}\nsource_path={}\ndatabase_name={}\nseries_keys={}\noutput_series_keys={}\nrecords_in={}\nrecords_out={}\nsource_fingerprint={}\ncodec_in_fingerprint={}\ncodec_out_fingerprint={}\nmanifest_hash={}\nauth_tag={}\n",
        manifest.source_epoch,
        manifest.target_epoch,
        escape_manifest_value(&manifest.source_path.to_string_lossy()),
        escape_manifest_value(&manifest.database_name),
        encode_key_list(&manifest.series_keys),
        encode_key_list(&manifest.output_series_keys),
        manifest.records_in,
        manifest.records_out,
        hex_lower(&manifest.source_fingerprint),
        hex_lower(&manifest.codec_in_fingerprint),
        hex_lower(&manifest.codec_out_fingerprint),
        hex_lower(&manifest.manifest_hash),
        hex_lower(&manifest.auth_tag.0),
    )
}

fn parse_manifest(input: &str) -> Result<MigrationManifest, MigrationError> {
    let mut fields = BTreeMap::new();
    for line in input.lines() {
        if line.is_empty() {
            continue;
        }
        let (key, value) = line.split_once('=').ok_or_else(|| {
            MigrationError::Validation(format!("malformed migration manifest line: {line}"))
        })?;
        if fields.insert(key, value).is_some() {
            return Err(MigrationError::Validation(format!(
                "duplicate migration manifest field {key}"
            )));
        }
    }
    let required = [
        "source_epoch",
        "target_epoch",
        "source_path",
        "database_name",
        "series_keys",
        "records_in",
        "records_out",
        "source_fingerprint",
        "codec_in_fingerprint",
        "codec_out_fingerprint",
        "manifest_hash",
        "auth_tag",
    ];
    for field in required {
        if !fields.contains_key(field) {
            return Err(MigrationError::Validation(format!(
                "migration manifest missing field {field}"
            )));
        }
    }
    let series_keys = decode_key_list(required_field(&fields, "series_keys")?)?;
    let output_series_keys = match fields.get("output_series_keys") {
        Some(raw) => decode_key_list(raw)?,
        None => series_keys.clone(),
    };
    Ok(MigrationManifest {
        source_epoch: parse_u32_field(&fields, "source_epoch")?,
        target_epoch: parse_u32_field(&fields, "target_epoch")?,
        source_path: PathBuf::from(unescape_manifest_value(required_field(
            &fields,
            "source_path",
        )?)?),
        database_name: unescape_manifest_value(required_field(&fields, "database_name")?)?,
        series_keys,
        output_series_keys,
        records_in: parse_u64_field(&fields, "records_in")?,
        records_out: parse_u64_field(&fields, "records_out")?,
        source_fingerprint: parse_hex_32(required_field(&fields, "source_fingerprint")?)?,
        codec_in_fingerprint: parse_hex_32(required_field(&fields, "codec_in_fingerprint")?)?,
        codec_out_fingerprint: parse_hex_32(required_field(&fields, "codec_out_fingerprint")?)?,
        manifest_hash: parse_hex_32(required_field(&fields, "manifest_hash")?)?,
        auth_tag: ManifestAuthTag(parse_hex(required_field(&fields, "auth_tag")?)?),
    })
}

fn escape_manifest_value(input: &str) -> String {
    let mut out = Vec::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'%' | b',' | b'=' | b'\n' | b'\r' | b'\0' => {
                let _ = write!(&mut out, "%{b:02X}");
            }
            _ => out.push(b),
        }
    }
    String::from_utf8(out).expect("escaped manifest value is valid utf8")
}

fn unescape_manifest_value(input: &str) -> Result<String, MigrationError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%' {
            if idx + 2 >= bytes.len() {
                return Err(MigrationError::Validation(
                    "truncated percent-escape in migration manifest".to_string(),
                ));
            }
            let hex = std::str::from_utf8(&bytes[idx + 1..idx + 3]).map_err(|err| {
                MigrationError::Validation(format!(
                    "invalid utf8 percent-escape in migration manifest: {err}"
                ))
            })?;
            let decoded = u8::from_str_radix(hex, 16).map_err(|err| {
                MigrationError::Validation(format!(
                    "invalid hex percent-escape in migration manifest: {err}"
                ))
            })?;
            out.push(decoded);
            idx += 3;
        } else {
            out.push(bytes[idx]);
            idx += 1;
        }
    }
    String::from_utf8(out).map_err(|err| {
        MigrationError::Validation(format!(
            "unescaped migration manifest value is not valid utf8: {err}"
        ))
    })
}

fn encode_key_list(keys: &[String]) -> String {
    let mut out = format!("{}=", keys.len());
    for (idx, key) in keys.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&escape_manifest_value(key));
    }
    out
}

fn decode_key_list(raw: &str) -> Result<Vec<String>, MigrationError> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }
    if let Some((count_str, rest)) = raw.split_once('=') {
        let count = count_str.parse::<usize>().map_err(|err| {
            MigrationError::Validation(format!("invalid manifest key list count: {err}"))
        })?;
        if count == 0 {
            if !rest.is_empty() {
                return Err(MigrationError::Validation(
                    "manifest key list count 0 has trailing items".to_string(),
                ));
            }
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(count);
        for item in rest.split(',') {
            out.push(unescape_manifest_value(item)?);
        }
        if out.len() != count {
            return Err(MigrationError::Validation(format!(
                "manifest key list count mismatch: declared {count}, found {}",
                out.len()
            )));
        }
        return Ok(out);
    }
    // Backward-compatible fallback for legacy uncounted comma-separated manifests.
    let mut out = Vec::new();
    for item in raw.split(',').filter(|value| !value.is_empty()) {
        out.push(unescape_manifest_value(item)?);
    }
    Ok(out)
}

fn required_field<'a>(
    fields: &'a BTreeMap<&str, &str>,
    field: &str,
) -> Result<&'a str, MigrationError> {
    fields.get(field).copied().ok_or_else(|| {
        MigrationError::Validation(format!("migration manifest missing field {field}"))
    })
}

fn parse_u32_field(fields: &BTreeMap<&str, &str>, field: &str) -> Result<u32, MigrationError> {
    required_field(fields, field)?
        .parse::<u32>()
        .map_err(|err| MigrationError::Validation(format!("invalid manifest {field}: {err}")))
}

fn parse_u64_field(fields: &BTreeMap<&str, &str>, field: &str) -> Result<u64, MigrationError> {
    required_field(fields, field)?
        .parse::<u64>()
        .map_err(|err| MigrationError::Validation(format!("invalid manifest {field}: {err}")))
}

fn parse_hex_32(raw: &str) -> Result<[u8; 32], MigrationError> {
    if raw.len() != 64 {
        return Err(MigrationError::Validation(format!(
            "expected 32-byte hex field, got {} chars",
            raw.len()
        )));
    }
    let mut out = [0_u8; 32];
    for (idx, byte) in out.iter_mut().enumerate() {
        let offset = idx * 2;
        *byte = u8::from_str_radix(&raw[offset..offset + 2], 16).map_err(|err| {
            MigrationError::Validation(format!("invalid 32-byte hex field at byte {idx}: {err}"))
        })?;
    }
    Ok(out)
}

fn parse_hex(raw: &str) -> Result<Vec<u8>, MigrationError> {
    if !raw.len().is_multiple_of(2) {
        return Err(MigrationError::Validation(format!(
            "expected even-length hex field, got {} chars",
            raw.len()
        )));
    }
    let mut out = Vec::with_capacity(raw.len() / 2);
    for idx in 0..raw.len() / 2 {
        let offset = idx * 2;
        out.push(
            u8::from_str_radix(&raw[offset..offset + 2], 16).map_err(|err| {
                MigrationError::Validation(format!("invalid hex field at byte {idx}: {err}"))
            })?,
        );
    }
    Ok(out)
}

fn parent_dir_or_dot(path: &Path) -> Result<&Path, MigrationError> {
    let Some(parent) = path.parent() else {
        return Err(MigrationError::Validation(format!(
            "path {} has no parent directory",
            path.display()
        )));
    };
    if parent.as_os_str().is_empty() {
        Ok(Path::new("."))
    } else {
        Ok(parent)
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), MigrationError> {
    let parent = parent_dir_or_dot(path)?;
    let (tmp_path, mut file) = create_unique_temp_file(path).map_err(lmdb_err_to_migration_err)?;
    let result = (|| -> Result<(), MigrationError> {
        file.write_all(bytes)
            .and_then(|_| file.sync_all())
            .map_err(|source| MigrationError::Io {
                context: format!("failed to write temp file {}", tmp_path.display()),
                source,
            })?;
        drop(file);
        fs::rename(&tmp_path, path).map_err(|source| MigrationError::Io {
            context: format!(
                "failed to rename {} to {}",
                tmp_path.display(),
                path.display()
            ),
            source,
        })?;
        fsync_dir(parent)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    result
}

fn fsync_dir(path: &Path) -> Result<(), MigrationError> {
    fsync_dir_io(path).map_err(|source| MigrationError::Io {
        context: format!("failed to fsync dir {}", path.display()),
        source,
    })
}

fn sentinel_contents(
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    target_encoding: KeyEncoding,
    source_fingerprint: [u8; 32],
) -> String {
    format!(
        "source_epoch={source_epoch}\ntarget_epoch={target_epoch}\ntarget_encoding={}\nsource_fingerprint={}\n",
        target_encoding as u8,
        hex_lower(&source_fingerprint)
    )
}

fn lmdb_err_to_migration_err(err: LmdbError) -> MigrationError {
    match err {
        LmdbError::Io { context, source } => MigrationError::Io { context, source },
        LmdbError::Heed { context, source } => MigrationError::Heed { context, source },
        other => MigrationError::Validation(other.to_string()),
    }
}

fn update_len_prefixed(hasher: &mut blake3::Hasher, bytes: &[u8]) {
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
