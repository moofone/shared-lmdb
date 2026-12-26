use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, TryLockError};
use std::io::{Read, Write};
use std::ops::{Bound, Range};
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use heed::types::{Bytes, DecodeIgnore, Str};
use heed::{Database, Env, PutFlags, RoTxn, WithoutTls};
use thiserror::Error;

use crate::{
    ByteCursor, DEFAULT_LMDB_MAX_DBS, EnvSchemaMeta, LmdbError, LmdbTimeseriesStore, META_DB_NAME,
    OpenEnvHandle, SeriesDictionary, alloc_or_get_db_id_in_wtxn, bounded_meta_basename,
    decode_sample_key, decode_sample_key_for_series, encode_sample_key,
    ensure_dir_not_open_in_process, fsync_dir_io, get_or_create_series_id_raw, hex_lower,
    host_page_size, load_verified_series_dictionary, migration_cutover_journal_path,
    migration_lock_path, open_recovery_env_guarded, open_regular_file_nofollow,
    open_regular_file_rw_create_nofollow, open_shadow_env_guarded, path_starts_with_target,
    paths_equal_target, read_env_schema_meta_for_db, series_id_bounds, validate_series_key,
    write_env_schema_meta_for_db, write_file_atomically, write_series_count_raw,
};

/// Monotonic schema version identifier for timeseries payload migrations.
pub type SchemaEpoch = u32;
/// Payload format version tag carried inside application records.
pub type BodyVersion = u16;

const INTERNAL_DB_PREFIX: &str = "__shared_lmdb_";
const AUDIT_DB_NAME: &str = "__shared_lmdb_migration_audit";
const AUDIT_KEY: &[u8] = b"manifest_hash";
const CHECKPOINT_KEY: &[u8] = b"checkpoint_v2";
const CHECKPOINT_FORMAT_VERSION: u8 = 2;
const SENTINEL_FILE: &str = ".in_progress";
const SENTINEL_VERSION: &str = "3";
const MANIFEST_FILE: &str = ".migration.manifest";
const MANIFEST_HISTORY_FILE: &str = ".migration.manifest.history";
const MANIFEST_HISTORY_SEP: &[u8] = b"\n---\n";
const CUTOVER_JOURNAL_VERSION: u32 = 1;
const LOSSY_CONSENT_DOMAIN: &[u8] = b"shared-lmdb:migration:lossy-consent:v2";
const PLAN_DIGEST_DOMAIN: &[u8] = b"shared-lmdb:migration:plan:v1";
const DEFAULT_CLOSE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_PINNED_SNAPSHOT_RETRIES: usize = 64;
const MAX_INITIAL_KEY_LIST_CAPACITY: usize = 1024;
const MAX_CONTROL_FILE_BYTES: u64 = 16 * 1024 * 1024;
const KNOWN_JOURNAL_FIELDS: &[&str] = &[
    "version",
    "source_dir",
    "shadow_dir",
    "backup_dir",
    "prev_dir",
    "manifest_hash",
];
const KNOWN_MANIFEST_FIELDS: &[&str] = &[
    "source_epoch",
    "target_epoch",
    "source_path",
    "database_name",
    "series_keys",
    "output_series_keys",
    "records_in",
    "records_out",
    "lossy",
    "source_fingerprint",
    "codec_in_fingerprint",
    "codec_out_fingerprint",
    "manifest_hash",
    "auth_tag",
];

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

/// Signer and verifier for migration manifests.
pub trait ManifestAuthenticator: Send + Sync {
    /// Signs a 32-byte manifest digest and returns its detached authentication tag.
    fn sign_manifest(&self, manifest_hash: [u8; 32]) -> Result<ManifestAuthTag, AuthError>;
    /// Verifies `tag` against a 32-byte manifest digest.
    fn verify_manifest(
        &self,
        manifest_hash: [u8; 32],
        tag: &ManifestAuthTag,
    ) -> Result<(), AuthError>;
}

/// Independent verifier for administrator-issued detached lossy migration consent tags.
///
/// Keeping this trait separate from [`ManifestAuthenticator`] enforces privilege
/// separation between automated migration runners and human administrators
/// approving destructive or record-dropping migrations.
pub trait LossyConsentVerifier: Send + Sync {
    /// Verifies an administrator consent `tag` against the digest returned by
    /// [`compute_lossy_consent_hash`].
    fn verify_lossy_consent(
        &self,
        consent_hash: [u8; 32],
        tag: &ManifestAuthTag,
    ) -> Result<(), AuthError>;
}

/// Error returned by [`ManifestAuthenticator`] or [`LossyConsentVerifier`] operations.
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

/// Errors returned by migration execution, locking, validation, recovery, and verification.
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

/// Result returned by [`recover_interrupted_migration`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CutoverRecoveryOutcome {
    /// No cutover journal existed for `source_dir`.
    NoJournal,
    /// The cutover journal was resolved by completing promotion of the verified shadow env.
    RolledForward,
    /// The cutover journal was resolved by restoring the pre-migration backup (or keeping the untouched source).
    RolledBack,
}

#[derive(Clone, Copy)]
struct MigrationStep {
    from: SchemaEpoch,
    to: SchemaEpoch,
    lossy: bool,
    type_name: &'static str,
    migrate: fn(MigrationInput<'_>, &mut MigrationOutSink<'_>) -> Result<(), MigrationError>,
    validate_batch: fn(&[MigrationOutputRecord]) -> Result<(), MigrationError>,
}

impl MigrationStep {
    fn from_type<M: Migration>() -> Self {
        Self {
            from: M::FROM,
            to: M::TO,
            lossy: M::LOSSY,
            type_name: std::any::type_name::<M>(),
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
    /// Optional target LMDB map size in bytes for the migrated shadow environment.
    /// When `Some`, must be non-zero and aligned to the host OS page size.
    pub target_map_size: Option<usize>,
    /// Maximum duration to wait for cloned source handles to close before aborting
    /// promotion in [`MigrationRunner::run_closing_store`] and
    /// [`MigrationRunner::run_resumable_closing_store`].
    pub close_timeout: Duration,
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
            target_map_size: None,
            close_timeout: DEFAULT_CLOSE_TIMEOUT,
        }
    }
}

/// Computes the canonical deterministic BLAKE3 fingerprint of the single payload
/// database inside `env` over logical `(series_key, timestamp, raw_value)` entries
/// in ascending lexicographic `(series_key, timestamp)` order so administrators
/// can sign a lossy consent digest without running an unauthenticated dry run.
pub fn compute_source_fingerprint(env: &Env<WithoutTls>) -> Result<[u8; 32], MigrationError> {
    let rtxn = env.read_txn().map_err(heed_err(
        || "failed to open read transaction for source fingerprint",
    ))?;
    let snapshot = inspect_source_snapshot(env, &rtxn, None)?;
    Ok(snapshot.source_fingerprint)
}

/// Computes the domain-separated BLAKE3 digest authorized by an administrator
/// before executing a lossy migration when
/// [`RunnerPolicies::require_admin_signature_for_lossy`] is enabled.
#[allow(clippy::too_many_arguments)]
pub fn compute_lossy_consent_hash(
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    database_name: &str,
    series_keys: &[&str],
    source_fingerprint: [u8; 32],
    codec_in_fingerprint: [u8; 32],
    codec_out_fingerprint: [u8; 32],
) -> [u8; 32] {
    let sorted_keys = series_keys.iter().copied().collect::<BTreeSet<_>>();
    let mut hasher = blake3::Hasher::new();
    hasher.update(LOSSY_CONSENT_DOMAIN);
    hasher.update(&source_epoch.to_le_bytes());
    hasher.update(&target_epoch.to_le_bytes());
    update_len_prefixed(&mut hasher, database_name.as_bytes());
    hasher.update(&(sorted_keys.len() as u64).to_be_bytes());
    for key in sorted_keys {
        update_len_prefixed(&mut hasher, key.as_bytes());
    }
    hasher.update(&source_fingerprint);
    hasher.update(&codec_in_fingerprint);
    hasher.update(&codec_out_fingerprint);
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
    /// Whether the migration declared a lossy step or dropped any input record.
    pub lossy: bool,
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
        let expected_hash = manifest_hash(self)?;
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
/// manifest authentication, optional resumable checkpointing, durable cutover
/// journaling, and atomic promotion.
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
    /// Optional administrator verifier required when executing a lossy migration
    /// with [`RunnerPolicies::require_admin_signature_for_lossy`] enabled.
    pub lossy_consent_verifier: Option<&'a dyn LossyConsentVerifier>,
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
/// checkpoint absence, `sm2:` schema metadata epochs, codec fingerprint, total database
/// record count, and persisted destination record count.
pub fn verify_migration_artifacts(
    env: &Env<WithoutTls>,
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<VerifiedMigrationArtifacts, MigrationError> {
    verify_migration_artifacts_inner(env, codec_out, manifest_auth, false)
}

fn verify_migration_artifacts_inner(
    env: &Env<WithoutTls>,
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
    allow_sentinel: bool,
) -> Result<VerifiedMigrationArtifacts, MigrationError> {
    let manifest_path = env.path().join(MANIFEST_FILE);
    let manifest_text = read_bounded_utf8_file(&manifest_path, "manifest")?;
    let manifest = parse_manifest(manifest_text.as_str())?;
    manifest.verify(codec_out.key_fingerprint(), manifest_auth)?;
    if !allow_sentinel && path_exists(&env.path().join(SENTINEL_FILE), "migration sentinel")? {
        return Err(MigrationError::Validation(
            "migration sentinel is present in verified env".to_string(),
        ));
    }

    let rtxn = env.read_txn().map_err(heed_err(
        || "failed to open read transaction for artifact verification",
    ))?;
    let integrity =
        verify_env_integrity_in_txn(env, &rtxn, &manifest, true, None, "manifest", "env")?;
    Ok(VerifiedMigrationArtifacts {
        manifest,
        records_out: integrity.records_out,
    })
}

enum SourceManifestProbe {
    Absent,
    MatchesJournal,
    DifferentHash,
}

fn probe_source_manifest(
    source_dir: &Path,
    expected_hash: [u8; 32],
) -> Result<SourceManifestProbe, MigrationError> {
    let manifest_path = source_dir.join(MANIFEST_FILE);
    match fs::symlink_metadata(&manifest_path) {
        Ok(_) => {
            let text = read_bounded_utf8_file(&manifest_path, "manifest")?;
            let manifest = parse_manifest(&text)?;
            if manifest.manifest_hash == expected_hash {
                Ok(SourceManifestProbe::MatchesJournal)
            } else {
                Ok(SourceManifestProbe::DifferentHash)
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(SourceManifestProbe::Absent),
        Err(source) => Err(MigrationError::Io {
            context: format!("failed to stat manifest {}", manifest_path.display()),
            source,
        }),
    }
}

fn probe_source_audit_matches(
    source_dir: &Path,
    expected_hash: [u8; 32],
) -> Result<bool, MigrationError> {
    let (env, guard) = match open_recovery_env(source_dir) {
        Ok(pair) => pair,
        Err(err) if is_invalid_env_error(&err) => return Ok(false),
        Err(err) => return Err(err),
    };
    let check_res = (|| -> Result<bool, MigrationError> {
        let rtxn = env.read_txn().map_err(heed_err(
            || "failed to open read transaction for source audit probe",
        ))?;
        let Some(audit_db): Option<Database<Bytes, Bytes>> = env
            .open_database(&rtxn, Some(AUDIT_DB_NAME))
            .map_err(heed_err(
                || "failed to open migration audit database for source probe",
            ))?
        else {
            return Ok(false);
        };
        let Some(raw) = audit_db
            .get(&rtxn, AUDIT_KEY)
            .map_err(heed_err(|| "failed to read migration audit hash"))?
        else {
            return Ok(false);
        };
        Ok(raw == hex_lower(&expected_hash).as_bytes())
    })();
    close_recovery_env(env, guard);
    match check_res {
        Ok(matched) => Ok(matched),
        Err(err) if is_invalid_env_error(&err) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Resolves an interrupted migration cutover recorded in the sibling
/// `.migration.journal` file for `source_dir`.
///
/// If no journal exists, returns [`CutoverRecoveryOutcome::NoJournal`].
/// If `source_dir` already contains the verified promoted environment matching the
/// journal's `manifest_hash`, cleans up the journal and any staged previous backup
/// ([`CutoverRecoveryOutcome::RolledForward`]).
/// If `shadow_dir` contains a complete, verified migrated environment matching the
/// journal's `manifest_hash` while `source_dir` is absent, finishes promoting it to
/// `source_dir` ([`CutoverRecoveryOutcome::RolledForward`]). Otherwise restores
/// `backup_dir` to `source_dir` (and any staged `prev_dir` back to `backup_dir`),
/// or removes the journal when `source_dir` is already intact in its pre-cutover
/// state, and returns [`CutoverRecoveryOutcome::RolledBack`].
pub fn recover_interrupted_migration(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<CutoverRecoveryOutcome, MigrationError> {
    let source_norm = normalize_path_with_policy(source_dir, LeafPolicy::FollowAllowDangling)?;
    match fs::symlink_metadata(&source_norm) {
        Ok(meta) if !meta.file_type().is_dir() => {
            return Err(MigrationError::Validation(format!(
                "source dir {} must be a directory",
                source_dir.display()
            )));
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(MigrationError::Io {
                context: format!("failed to stat source dir {}", source_norm.display()),
                source,
            });
        }
    }
    let shadow_norm = normalize_path_with_policy(shadow_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    let backup_norm = normalize_path_with_policy(backup_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    validate_distinct_non_overlapping_normalized(&source_norm, &shadow_norm, &backup_norm)?;
    ensure_dir_not_open_in_process(&shadow_norm, "shadow").map_err(lmdb_err_to_migration_err)?;
    ensure_dir_not_open_in_process(&backup_norm, "backup").map_err(lmdb_err_to_migration_err)?;
    let _lock = acquire_migration_lock_normalized(&source_norm, true)?;
    let journal_path = required_journal_path_normalized(&source_norm)?;
    if !path_exists(&journal_path, "cutover journal")? {
        return Ok(CutoverRecoveryOutcome::NoJournal);
    }

    let journal_text = read_bounded_utf8_file(&journal_path, "cutover journal")?;
    let journal = parse_cutover_journal(&journal_text)?;
    if !paths_equal_target(
        &normalize_path_with_policy(&journal.source_dir, LeafPolicy::FollowAllowDangling)?,
        &source_norm,
    ) || !paths_equal_target(
        &normalize_path_with_policy(&journal.shadow_dir, LeafPolicy::RejectSymlinkOrNonDir)?,
        &shadow_norm,
    ) || !paths_equal_target(
        &normalize_path_with_policy(&journal.backup_dir, LeafPolicy::RejectSymlinkOrNonDir)?,
        &backup_norm,
    ) {
        return Err(MigrationError::Validation(format!(
            "cutover journal paths do not match recovery arguments: journal=({}, {}, {}), requested=({}, {}, {})",
            journal.source_dir.display(),
            journal.shadow_dir.display(),
            journal.backup_dir.display(),
            source_dir.display(),
            shadow_dir.display(),
            backup_dir.display()
        )));
    }

    let distinct_parents = distinct_parent_dirs(&source_norm, &shadow_norm, &backup_norm)?;
    let source_parent = parent_dir_or_dot(&source_norm)?;
    let backup_parent = parent_dir_or_dot(&backup_norm)?;

    let prev_norm = if let Some(prev_dir) = journal.prev_dir.as_deref() {
        let prev_norm = normalize_path_with_policy(prev_dir, LeafPolicy::RejectSymlink)?;
        reject_overlap("prev_dir", &prev_norm, "source_dir", &source_norm)?;
        reject_overlap("prev_dir", &prev_norm, "shadow_dir", &shadow_norm)?;
        reject_overlap("prev_dir", &prev_norm, "backup_dir", &backup_norm)?;
        if !paths_equal_target(parent_dir_or_dot(&prev_norm)?, backup_parent) {
            return Err(MigrationError::Validation(format!(
                "cutover journal prev_dir {} must reside in backup parent directory {}",
                prev_dir.display(),
                backup_parent.display()
            )));
        }
        ensure_dir_not_open_in_process(&prev_norm, "previous backup")
            .map_err(lmdb_err_to_migration_err)?;
        Some(prev_norm)
    } else {
        None
    };

    if path_exists(&source_norm, "source dir")? {
        let backup_exists = path_exists(&backup_norm, "backup dir")?;
        let prev_exists = match prev_norm.as_deref() {
            Some(p) => path_exists(p, "previous backup dir")?,
            None => false,
        };
        let shadow_exists = path_exists(&shadow_norm, "shadow dir")?;
        let is_pre_cutover_with_ready_shadow = prev_norm.is_some()
            && backup_exists
            && !prev_exists
            && shadow_exists
            && !path_exists(&shadow_norm.join(SENTINEL_FILE), "shadow sentinel")?
            && env_matches_journal(
                &shadow_norm,
                journal.manifest_hash,
                codec_out,
                manifest_auth,
            )?;

        // Distinguish a promoted target environment carrying `journal.manifest_hash`
        // (whose verification errors MUST fail closed and preserve the journal)
        // from an untouched pre-cutover directory (absent manifest or earlier generation).
        // A post-cutover promoted state always has `backup_exists == true` and cannot
        // match the pre-`backup->prev` ready-shadow state.
        if backup_exists && !is_pre_cutover_with_ready_shadow {
            match probe_source_manifest(&source_norm, journal.manifest_hash)? {
                SourceManifestProbe::MatchesJournal => {
                    let (env, guard) = open_recovery_env(&source_norm)?;
                    let verified = verify_migration_artifacts(&env, codec_out, manifest_auth);
                    close_recovery_env(env, guard);
                    let verified = verified?;
                    if verified.manifest.manifest_hash != journal.manifest_hash {
                        return Err(MigrationError::Validation(
                            "promoted source manifest hash changed during recovery verification"
                                .to_string(),
                        ));
                    }
                    cleanup_prev_and_journal(
                        prev_norm.as_deref(),
                        backup_parent,
                        &journal_path,
                        source_parent,
                        &distinct_parents,
                    )?;
                    return Ok(CutoverRecoveryOutcome::RolledForward);
                }
                SourceManifestProbe::Absent | SourceManifestProbe::DifferentHash => {
                    if probe_source_audit_matches(&source_norm, journal.manifest_hash)? {
                        return Err(MigrationError::Validation(format!(
                            "promoted source dir {} LMDB audit record matches journal manifest hash {}, but manifest file is missing or mismatched; refusing rollback",
                            source_norm.display(),
                            hex_lower(&journal.manifest_hash)
                        )));
                    }
                }
            }
        }

        // Crash after journal write & rename(backup_dir, prev_dir), before rename(source_dir, backup_dir).
        if !backup_exists
            && let Some(prev_dir) = prev_norm.as_deref()
            && prev_exists
        {
            fs::rename(prev_dir, &backup_norm).map_err(io_err(|| {
                format!(
                    "failed to restore staged backup {} to {}",
                    prev_dir.display(),
                    backup_norm.display()
                )
            }))?;
            fsync_all_dirs(&distinct_parents)?;
            remove_file_if_exists(&journal_path, "cutover journal")?;
            fsync_dir(source_parent)?;
            return Ok(CutoverRecoveryOutcome::RolledBack);
        }

        // Crash after journal write, before rename(backup_dir, prev_dir) on a subsequent migration.
        // Because `shadow_dir` is only moved away during promotion, requiring `shadow_dir` present
        // (together with the LMDB audit probe above) prevents misclassifying a post-promotion state
        // as a pre-cutover rollback.
        if prev_norm.is_some() && backup_exists && !prev_exists && shadow_exists {
            remove_file_if_exists(&journal_path, "cutover journal")?;
            fsync_dir(source_parent)?;
            return Ok(CutoverRecoveryOutcome::RolledBack);
        }

        // Crash after journal write with no prior backup — source is intact in pre-cutover position.
        // If `backup_dir` already exists while `prev_dir` is `None`, promotion MUST already have
        // occurred, so we fail closed instead of deleting the journal.
        if prev_norm.is_none() && !backup_exists {
            remove_file_if_exists(&journal_path, "cutover journal")?;
            fsync_dir(source_parent)?;
            return Ok(CutoverRecoveryOutcome::RolledBack);
        }

        return Err(MigrationError::Validation(format!(
            "cannot safely recover cutover journal {}: source dir {} exists but does not match manifest hash {}",
            journal_path.display(),
            source_norm.display(),
            hex_lower(&journal.manifest_hash)
        )));
    }

    let shadow_exists = path_exists(&shadow_norm, "shadow dir")?;
    let backup_exists = path_exists(&backup_norm, "backup dir")?;
    if shadow_exists
        && backup_exists
        && !path_exists(&shadow_norm.join(SENTINEL_FILE), "shadow sentinel")?
        && env_matches_journal(
            &shadow_norm,
            journal.manifest_hash,
            codec_out,
            manifest_auth,
        )?
    {
        fs::rename(&shadow_norm, &source_norm).map_err(io_err(|| {
            format!(
                "failed to roll forward shadow {} to source {}",
                shadow_norm.display(),
                source_norm.display()
            )
        }))?;
        cleanup_prev_and_journal(
            prev_norm.as_deref(),
            backup_parent,
            &journal_path,
            source_parent,
            &distinct_parents,
        )?;
        return Ok(CutoverRecoveryOutcome::RolledForward);
    }

    if backup_exists {
        fs::rename(&backup_norm, &source_norm).map_err(io_err(|| {
            format!(
                "failed to roll back backup {} to source {}",
                backup_norm.display(),
                source_norm.display()
            )
        }))?;
        if let Some(prev_dir) = prev_norm.as_deref()
            && path_exists(prev_dir, "previous backup dir")?
        {
            fs::rename(prev_dir, &backup_norm).map_err(io_err(|| {
                format!(
                    "failed to restore previous backup {} to {}",
                    prev_dir.display(),
                    backup_norm.display()
                )
            }))?;
        }
        fsync_all_dirs(&distinct_parents)?;
        remove_file_if_exists(&journal_path, "cutover journal")?;
        fsync_dir(source_parent)?;
        return Ok(CutoverRecoveryOutcome::RolledBack);
    }

    Err(MigrationError::Validation(format!(
        "cannot recover cutover journal {}: source {} is missing and backup {} is missing",
        journal_path.display(),
        source_norm.display(),
        backup_norm.display()
    )))
}

/// Checks whether `dir` holds a valid migrated environment matching `expected_hash`.
///
/// Propagates OS/LMDB resource errors (such as `EMFILE`, `EACCES`, `ReadersFull`)
/// instead of misclassifying them as corrupt artifacts that would trigger a bogus rollback.
fn env_matches_journal(
    dir: &Path,
    expected_hash: [u8; 32],
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<bool, MigrationError> {
    let (env, guard) = match open_recovery_env(dir) {
        Ok(pair) => pair,
        Err(err) if is_invalid_env_error(&err) => return Ok(false),
        Err(err) => return Err(err),
    };
    let verified = verify_migration_artifacts(&env, codec_out, manifest_auth);
    close_recovery_env(env, guard);
    match verified {
        Ok(v) => Ok(v.manifest.manifest_hash == expected_hash),
        Err(err) if is_artifact_mismatch_error(&err) => Ok(false),
        Err(err) => Err(err),
    }
}

fn is_invalid_env_error(err: &MigrationError) -> bool {
    match err {
        MigrationError::Io { source, .. } => source.kind() == std::io::ErrorKind::NotFound,
        MigrationError::Heed { source, .. } => match source {
            heed::Error::Io(io_err) => io_err.kind() == std::io::ErrorKind::NotFound,
            heed::Error::Mdb(
                heed::MdbError::Invalid
                | heed::MdbError::Corrupted
                | heed::MdbError::VersionMismatch,
            ) => true,
            _ => false,
        },
        _ => false,
    }
}

fn is_artifact_mismatch_error(err: &MigrationError) -> bool {
    matches!(
        err,
        MigrationError::Validation(_) | MigrationError::Auth { .. } | MigrationError::Codec { .. }
    ) || is_invalid_env_error(err)
}

/// Test harness utilities enabled under the `migrations-test` feature.
#[cfg(feature = "migrations-test")]
pub mod test_harness {
    use super::*;
    use crate::{LmdbTimeseriesStore, RotationPolicy, StoreConfig};

    static FIXTURE_ID: AtomicU64 = AtomicU64::new(1);

    /// Declarative input/output fixture specification for [`run_fixture_corpus`].
    pub struct MigrationFixtureSpec<'a> {
        pub registry: &'a MigrationRegistry,
        pub series_key: &'a str,
        pub source_epoch: SchemaEpoch,
        pub target_epoch: SchemaEpoch,
        pub codec_in: &'a dyn Codec,
        pub codec_out: &'a dyn Codec,
        pub manifest_auth: &'a dyn ManifestAuthenticator,
        pub lossy_consent_verifier: Option<&'a dyn LossyConsentVerifier>,
        pub input_rows: Vec<(u64, Vec<u8>)>,
        pub expected_rows: Vec<(u64, Vec<u8>)>,
        pub policies: RunnerPolicies,
    }

    /// Executes a migration fixture in an isolated temporary directory, always
    /// cleaning up temporary files even when validation fails.
    pub fn run_fixture_corpus(
        spec: MigrationFixtureSpec<'_>,
    ) -> Result<MigrationReport, MigrationError> {
        let base = std::env::temp_dir();
        let pid = std::process::id();
        let root = (0..64)
            .find_map(|_| {
                let id = FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
                let candidate = base.join(format!("shared-lmdb-migration-fixture-{pid}-{id}"));
                match fs::create_dir(&candidate) {
                    Ok(()) => Some(Ok(candidate)),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(source) => Some(Err(MigrationError::Io {
                        context: format!("failed to create fixture root {}", candidate.display()),
                        source,
                    })),
                }
            })
            .ok_or_else(|| {
                MigrationError::Validation("exhausted fixture temp directory attempts".to_string())
            })??;
        let _cleanup = RemoveDirGuard(root.clone());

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
        if spec.source_epoch != 0 {
            let mut wtxn = store.env().write_txn().map_err(heed_err(
                || "failed to open fixture epoch write transaction",
            ))?;
            let db_id = alloc_or_get_db_id_in_wtxn(store.env(), &mut wtxn, "fixture")
                .map_err(store_error)?;
            write_env_schema_meta_for_db(
                store.env(),
                &mut wtxn,
                "fixture",
                EnvSchemaMeta {
                    format_version: 2,
                    db_id,
                    schema_epoch: spec.source_epoch,
                    min_reader_epoch: spec.source_epoch,
                },
            )
            .map_err(store_error)?;
            wtxn.commit()
                .map_err(heed_err(|| "failed to commit fixture epoch metadata"))?;
        }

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
            lossy_consent_verifier: spec.lossy_consent_verifier,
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
    /// Builds and validates the shadow environment, verifies no concurrent writes
    /// landed on `source_env`, then atomically promotes it over `source_env.path()`.
    ///
    /// Prefer [`Self::run_closing_store`] when you own an [`LmdbTimeseriesStore`] so
    /// the live environment handle is closed before directory promotion. Callers
    /// using this method must not perform writes against `source_env` during or
    /// after promotion.
    pub fn run(self) -> Result<MigrationReport, MigrationError> {
        self.run_inner(RunMode::Commit, ResumeMode::Fresh)
    }

    /// Builds and validates the shadow environment with per-batch LMDB checkpoints
    /// and a `RowsComplete` phase marker, resuming from existing progress when
    /// `.in_progress` matches the current source and migration parameters.
    ///
    /// Prefer [`Self::run_resumable_closing_store`] when you own an
    /// [`LmdbTimeseriesStore`] so the live handle is closed before promotion.
    pub fn run_resumable(self) -> Result<MigrationReport, MigrationError> {
        self.run_inner(RunMode::Commit, ResumeMode::Resumable)
    }

    /// Builds and validates the shadow environment without promoting it over the live directory.
    ///
    /// Acquires a shared advisory lock on `.<dir>.migration.lock` so concurrent
    /// live store opens are not blocked while still failing with
    /// [`MigrationError::Locked`] if an exclusive commit migration or recovery
    /// holds the lock. Concurrent `dry_run` invocations against the same source
    /// directory should supply distinct `shadow_dir` paths.
    pub fn dry_run(self) -> Result<MigrationReport, MigrationError> {
        self.run_inner(RunMode::DryRun, ResumeMode::Fresh)
    }

    /// Runs a commit migration for `store`, verifies no concurrent writes landed on
    /// `store`, cleanly closes `store` with [`RunnerPolicies::close_timeout`], re-verifies
    /// no concurrent writes landed during close, and atomically promotes `shadow_dir`
    /// over the live directory.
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
        lossy_consent_verifier: Option<&dyn LossyConsentVerifier>,
        progress: Option<&dyn ProgressSink>,
        policies: RunnerPolicies,
    ) -> Result<MigrationReport, MigrationError> {
        Self::run_closing_store_inner(
            registry,
            store,
            shadow_dir,
            backup_dir,
            series_keys,
            source_epoch,
            target_epoch,
            codec_in,
            codec_out,
            manifest_auth,
            lossy_consent_verifier,
            progress,
            policies,
            ResumeMode::Fresh,
        )
    }

    /// Runs a resumable commit migration for `store`, verifies no concurrent writes landed on
    /// `store`, cleanly closes `store` with [`RunnerPolicies::close_timeout`], re-verifies
    /// no concurrent writes landed during close, and atomically promotes `shadow_dir`
    /// over the live directory.
    #[allow(clippy::too_many_arguments)]
    pub fn run_resumable_closing_store(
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
        lossy_consent_verifier: Option<&dyn LossyConsentVerifier>,
        progress: Option<&dyn ProgressSink>,
        policies: RunnerPolicies,
    ) -> Result<MigrationReport, MigrationError> {
        Self::run_closing_store_inner(
            registry,
            store,
            shadow_dir,
            backup_dir,
            series_keys,
            source_epoch,
            target_epoch,
            codec_in,
            codec_out,
            manifest_auth,
            lossy_consent_verifier,
            progress,
            policies,
            ResumeMode::Resumable,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn run_closing_store_inner(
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
        lossy_consent_verifier: Option<&dyn LossyConsentVerifier>,
        progress: Option<&dyn ProgressSink>,
        policies: RunnerPolicies,
        resume_mode: ResumeMode,
    ) -> Result<MigrationReport, MigrationError> {
        let close_timeout = policies.close_timeout;
        let (report, source_norm, shadow_norm, backup_norm, snapshot_txn_id, _lock) = {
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
                lossy_consent_verifier,
                progress,
                policies,
            };
            runner.prepare_and_build(RunMode::Commit, resume_mode)?
        };

        // Fast fail before waiting on cloned handles.
        ensure_source_unmodified(store.env(), snapshot_txn_id)?;
        if !store.prepare_for_closing().wait_timeout(close_timeout) {
            return Err(MigrationError::Validation(format!(
                "timed out after {close_timeout:?} waiting for source LMDB store handles to close; aborting promotion while leaving live directory intact"
            )));
        }
        // Re-verify after all cloned handles have closed to eliminate the TOCTOU write window.
        let (verify_env, verify_guard) = open_recovery_env(&source_norm)?;
        let post_close_check = ensure_source_unmodified(&verify_env, snapshot_txn_id);
        close_recovery_env(verify_env, verify_guard);
        post_close_check?;

        atomic_promote(
            &source_norm,
            &shadow_norm,
            &backup_norm,
            report.manifest.manifest_hash,
        )?;
        emit_finished(progress, &report);
        Ok(report)
    }

    fn run_inner(
        self,
        mode: RunMode,
        resume_mode: ResumeMode,
    ) -> Result<MigrationReport, MigrationError> {
        #[cfg(windows)]
        if mode == RunMode::Commit {
            return Err(MigrationError::Validation(
                "MigrationRunner::run and run_resumable are not supported on Windows because renaming directories containing open memory-mapped files fails; use run_closing_store or run_resumable_closing_store instead".to_string(),
            ));
        }

        let (report, source_norm, shadow_norm, backup_norm, snapshot_txn_id, _lock) =
            self.prepare_and_build(mode, resume_mode)?;
        if mode == RunMode::Commit {
            ensure_source_unmodified(self.source_env, snapshot_txn_id)?;
            atomic_promote(
                &source_norm,
                &shadow_norm,
                &backup_norm,
                report.manifest.manifest_hash,
            )?;
        }
        emit_finished(self.progress, &report);
        Ok(report)
    }

    fn with_overrides(
        &self,
        shadow_dir: &'a Path,
        progress: Option<&'a dyn ProgressSink>,
        policies: RunnerPolicies,
    ) -> Self {
        Self {
            shadow_dir,
            progress,
            policies,
            ..*self
        }
    }

    fn prepare_and_build(
        &self,
        mode: RunMode,
        resume_mode: ResumeMode,
    ) -> Result<(MigrationReport, PathBuf, PathBuf, PathBuf, usize, File), MigrationError> {
        let source_path = self.source_env.path().to_path_buf();
        let (source_norm, shadow_norm, backup_norm) = validate_distinct_non_overlapping_paths(
            &source_path,
            self.shadow_dir,
            self.backup_dir,
        )?;
        let normalized_runner =
            self.with_overrides(&shadow_norm, self.progress, self.policies.clone());
        ensure_dir_not_open_in_process(&shadow_norm, "shadow")
            .map_err(lmdb_err_to_migration_err)?;
        if mode == RunMode::Commit {
            ensure_dir_not_open_in_process(&backup_norm, "backup")
                .map_err(lmdb_err_to_migration_err)?;
            validate_same_filesystem(&source_norm, &shadow_norm, &backup_norm)?;
        }
        validate_target_map_size(self.policies.target_map_size)?;
        let lock_file = acquire_migration_lock_normalized(&source_norm, mode == RunMode::Commit)?;
        let journal_path = required_journal_path_normalized(&source_norm)?;
        if path_exists(&journal_path, "cutover journal")? {
            if mode == RunMode::Commit {
                return Err(MigrationError::Validation(format!(
                    "unfinished migration cutover journal exists at {}; run recover_interrupted_migration before starting a new commit migration",
                    journal_path.display()
                )));
            }
            let journal_text = read_bounded_utf8_file(&journal_path, "cutover journal")?;
            let journal = parse_cutover_journal(&journal_text)?;
            for (name, path) in [
                ("journal.shadow_dir", Some(journal.shadow_dir.as_path())),
                ("journal.backup_dir", Some(journal.backup_dir.as_path())),
                ("journal.prev_dir", journal.prev_dir.as_deref()),
            ] {
                if let Some(p) = path {
                    let norm = normalize_path(p)?;
                    reject_overlap("dry_run shadow_dir", &shadow_norm, name, &norm)?;
                }
            }
        }

        let plan = self.registry.plan(
            self.source_epoch,
            self.target_epoch,
            self.policies.allow_lossy,
        )?;
        let selected_series_keys = canonical_series_keys(self.series_keys);
        let current_plan_digest = plan_digest(&plan);
        let codec_in_fp = self.codec_in.key_fingerprint();
        let codec_out_fp = self.codec_out.key_fingerprint();

        // Single pinned read transaction and single-pass source snapshot shared across
        // sentinel check, optional dry-run preflight, and main shadow build.
        let (rtxn, snapshot_txn_id) = open_pinned_read_txn(self.source_env)?;
        let snapshot = inspect_source_snapshot(self.source_env, &rtxn, Some(self.source_epoch))?;
        let expected_records = compute_expected_records(&snapshot, &selected_series_keys);
        if mode == RunMode::Commit && expected_records != snapshot.total_records {
            return Err(MigrationError::Validation(format!(
                "commit migrations must include every source record: selected={expected_records}, total={}",
                snapshot.total_records
            )));
        }
        let manifest_budget = ManifestSizeBudget::new(
            self.source_epoch,
            self.target_epoch,
            &source_path,
            snapshot.db_name.as_str(),
            &selected_series_keys,
            MAX_CONTROL_FILE_BYTES as usize,
        )?;
        let expected_sentinel = sentinel_contents(
            self.source_epoch,
            self.target_epoch,
            snapshot.db_name.as_str(),
            snapshot.source_fingerprint,
            codec_in_fp,
            codec_out_fp,
            &selected_series_keys,
            self.policies.allow_lossy,
            current_plan_digest,
        );

        let should_run_preflight =
            if mode == RunMode::Commit && self.policies.validate_with_dry_run_first {
                if resume_mode == ResumeMode::Resumable
                    && path_exists(&shadow_norm.join(SENTINEL_FILE), "shadow sentinel")?
                {
                    !sentinel_matches(&shadow_norm, &expected_sentinel)?
                } else {
                    true
                }
            } else {
                false
            };

        if should_run_preflight {
            let dry_shadow_dir = create_unique_staging_dir(&shadow_norm, "dry-run")?;
            let _dry_guard = RemoveDirGuard(dry_shadow_dir.clone());
            let _ = validate_distinct_non_overlapping_paths(
                &source_norm,
                &dry_shadow_dir,
                &backup_norm,
            )?;
            let mut dry_policies = self.policies.clone();
            dry_policies.validate_with_dry_run_first = false;
            let dry_runner = self.with_overrides(&dry_shadow_dir, None, dry_policies);
            dry_runner.execute_build(
                RunMode::DryRun,
                ResumeMode::Fresh,
                &source_norm,
                &plan,
                &selected_series_keys,
                &rtxn,
                &snapshot,
                expected_records,
                manifest_budget.clone(),
                codec_in_fp,
                codec_out_fp,
                &expected_sentinel,
            )?;
        }

        let report = normalized_runner.execute_build(
            mode,
            resume_mode,
            &source_norm,
            &plan,
            &selected_series_keys,
            &rtxn,
            &snapshot,
            expected_records,
            manifest_budget,
            codec_in_fp,
            codec_out_fp,
            &expected_sentinel,
        )?;
        Ok((
            report,
            source_norm,
            shadow_norm,
            backup_norm,
            snapshot_txn_id,
            lock_file,
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_build(
        &self,
        mode: RunMode,
        resume_mode: ResumeMode,
        source_norm: &Path,
        plan: &[MigrationStep],
        selected_series_keys: &[&str],
        rtxn: &RoTxn<'_>,
        snapshot: &SourceSnapshot,
        expected_records: u64,
        mut manifest_budget: ManifestSizeBudget,
        codec_in_fp: [u8; 32],
        codec_out_fp: [u8; 32],
        expected_sentinel: &str,
    ) -> Result<MigrationReport, MigrationError> {
        let started = Instant::now();
        let source_db = open_payload_db(self.source_env, rtxn, snapshot.db_name.as_str())?;

        let consent_ctx = LossyConsentContext {
            source_epoch: self.source_epoch,
            target_epoch: self.target_epoch,
            database_name: snapshot.db_name.as_str(),
            series_keys: selected_series_keys,
            source_fingerprint: snapshot.source_fingerprint,
            codec_in_fingerprint: codec_in_fp,
            codec_out_fingerprint: codec_out_fp,
        };
        let mut lossy_consent_verified = false;
        let plan_is_lossy = plan.iter().any(|step| step.lossy);
        if plan_is_lossy {
            verify_lossy_consent(consent_ctx, &self.policies, self.lossy_consent_verifier)?;
            lossy_consent_verified = true;
        }

        if mode == RunMode::Commit && expected_records != snapshot.total_records {
            return Err(MigrationError::Validation(format!(
                "commit migrations must include every source record: selected={expected_records}, total={}",
                snapshot.total_records
            )));
        }

        let (shadow_env, shadow_guard, checkpoint) = match self.open_or_resume_shadow_env(
            resume_mode,
            expected_sentinel,
            snapshot,
            selected_series_keys,
            codec_in_fp,
            consent_ctx,
            lossy_consent_verified,
        )? {
            ShadowBuildInit::AlreadyCompleted(manifest) => {
                return Ok(MigrationReport {
                    records_in: manifest.records_in,
                    records_out: manifest.records_out,
                    elapsed: started.elapsed(),
                    manifest,
                });
            }
            ShadowBuildInit::Ready {
                shadow_env,
                shadow_guard,
                checkpoint,
            } => (shadow_env, shadow_guard, checkpoint),
        };

        if let Some(progress) = self.progress {
            progress.on_event(ProgressEvent::Started {
                source_epoch: self.source_epoch,
                target_epoch: self.target_epoch,
                expected_records,
            });
        }

        let output_series_keys = checkpoint
            .as_ref()
            .map_or_else(BTreeSet::new, |cp| cp.output_series_keys.clone());
        for key in &output_series_keys {
            manifest_budget.add_output_series_key(key.as_str())?;
        }
        let mut state = BatchBuildState {
            records_in: checkpoint.as_ref().map_or(0, |cp| cp.records_in),
            records_out: checkpoint.as_ref().map_or(0, |cp| cp.records_out),
            batch_index: checkpoint.as_ref().map_or(0, |cp| cp.batch_index),
            output_series_keys,
            dropped_any: checkpoint.as_ref().is_some_and(|cp| cp.dropped_any),
            lossy_consent_verified,
            manifest_budget,
        };

        // Enforce consent immediately on resume if an earlier batch dropped records,
        // even if the migration step now falsely declares `LOSSY = false`.
        if state.dropped_any {
            if !self.policies.allow_lossy {
                return Err(MigrationError::Validation(
                    "resumed migration previously dropped a record; allow_lossy is required"
                        .to_string(),
                ));
            }
            if !state.lossy_consent_verified {
                verify_lossy_consent(consent_ctx, &self.policies, self.lossy_consent_verifier)?;
                state.lossy_consent_verified = true;
            }
        }

        if let Some(cp) = checkpoint.as_ref() {
            if !(plan_is_lossy || cp.dropped_any) && cp.records_out < cp.records_in {
                return Err(MigrationError::Validation(format!(
                    "corrupt migration checkpoint dropped records in non-lossy migration: records_in={}, records_out={}",
                    cp.records_in, cp.records_out
                )));
            }
            match cp.phase {
                CheckpointPhase::Streaming => {
                    if cp.records_in == 0 || cp.batch_index == 0 {
                        return Err(MigrationError::Validation(format!(
                            "corrupt streaming migration checkpoint: records_in={}, batch_index={}",
                            cp.records_in, cp.batch_index
                        )));
                    }
                }
                CheckpointPhase::RowsComplete => {
                    if cp.series_idx != selected_series_keys.len() as u64 || !cp.last_key.is_empty()
                    {
                        return Err(MigrationError::Validation(format!(
                            "corrupt RowsComplete migration checkpoint: series_idx={} (expected {}), last_key_len={}",
                            cp.series_idx,
                            selected_series_keys.len(),
                            cp.last_key.len()
                        )));
                    }
                }
            }
            let shadow_rtxn = shadow_env
                .read_txn()
                .map_err(heed_err(|| "failed to open shadow read transaction"))?;
            let shadow_db = open_payload_db(&shadow_env, &shadow_rtxn, snapshot.db_name.as_str())?;
            let shadow_entries =
                db_entry_count(&shadow_rtxn, shadow_db, "failed to stat shadow database")?;
            if shadow_entries != cp.records_out {
                return Err(MigrationError::Validation(format!(
                    "corrupt migration checkpoint records_out mismatch: checkpoint={}, shadow_entries={shadow_entries}",
                    cp.records_out
                )));
            }
        }

        let rows_already_complete = checkpoint
            .as_ref()
            .is_some_and(|cp| cp.phase == CheckpointPhase::RowsComplete);
        if !rows_already_complete {
            self.stream_migration_batches(
                &shadow_env,
                source_db,
                rtxn,
                snapshot,
                plan,
                selected_series_keys,
                resume_mode,
                checkpoint.as_ref(),
                consent_ctx,
                &mut state,
            )?;
        }

        if state.records_in != expected_records {
            return Err(MigrationError::Validation(format!(
                "source record count changed during migration: expected {expected_records}, saw {}",
                state.records_in
            )));
        }
        if !(plan_is_lossy || state.dropped_any) && state.records_out < state.records_in {
            return Err(MigrationError::Validation(format!(
                "non-lossy migration dropped records: records_in={}, records_out={}",
                state.records_in, state.records_out
            )));
        }

        let records_in = state.records_in;
        let records_out = state.records_out;
        let manifest = self.finalize_shadow_manifest(
            shadow_env,
            shadow_guard,
            source_norm,
            snapshot,
            selected_series_keys,
            codec_in_fp,
            codec_out_fp,
            plan_is_lossy,
            state,
        )?;

        Ok(MigrationReport {
            records_in,
            records_out,
            elapsed: started.elapsed(),
            manifest,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn open_or_resume_shadow_env(
        &self,
        resume_mode: ResumeMode,
        expected_sentinel: &str,
        snapshot: &SourceSnapshot,
        selected_series_keys: &[&str],
        codec_in_fp: [u8; 32],
        consent_ctx: LossyConsentContext<'_>,
        lossy_consent_verified: bool,
    ) -> Result<ShadowBuildInit, MigrationError> {
        let is_resuming = prepare_shadow(self.shadow_dir, resume_mode, expected_sentinel)?;
        if !is_resuming {
            check_shadow_disk_headroom(self.shadow_dir, self.source_env)?;
        }

        let (shadow_env, shadow_guard) = open_shadow_env(
            self.shadow_dir,
            self.source_env,
            self.policies.target_map_size,
            snapshot.named_db_count,
        )?;
        let checkpoint = if is_resuming {
            read_checkpoint(&shadow_env)?
        } else {
            None
        };

        // Handle crash between `clear_checkpoint` and removing `.in_progress` idempotently,
        // or wipe and rebuild if the shadow has no checkpoint and isn't a verified complete env.
        if is_resuming && checkpoint.is_none() {
            if let Ok(verified) = verify_migration_artifacts_inner(
                &shadow_env,
                self.codec_out,
                self.manifest_auth,
                true,
            ) && verified.manifest.source_fingerprint == snapshot.source_fingerprint
                && verified.manifest.source_epoch == self.source_epoch
                && verified.manifest.target_epoch == self.target_epoch
                && verified.manifest.database_name == snapshot.db_name
                && verified
                    .manifest
                    .series_keys
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>()
                    == selected_series_keys
                && verified.manifest.codec_in_fingerprint == codec_in_fp
            {
                if verified.manifest.lossy {
                    if !self.policies.allow_lossy {
                        return Err(MigrationError::Validation(
                            "completed shadow migration is lossy; allow_lossy is required"
                                .to_string(),
                        ));
                    }
                    if !lossy_consent_verified {
                        verify_lossy_consent(
                            consent_ctx,
                            &self.policies,
                            self.lossy_consent_verifier,
                        )?;
                    }
                }
                shadow_env.force_sync().map_err(heed_err(
                    || "failed to fsync completed shadow env before removing sentinel",
                ))?;
                remove_file_if_exists(&self.shadow_dir.join(SENTINEL_FILE), "sentinel")?;
                fsync_dir(self.shadow_dir)?;
                close_recovery_env(shadow_env, shadow_guard);
                return Ok(ShadowBuildInit::AlreadyCompleted(verified.manifest));
            }
            close_recovery_env(shadow_env, shadow_guard);
            prepare_shadow(self.shadow_dir, ResumeMode::Fresh, expected_sentinel)?;
            check_shadow_disk_headroom(self.shadow_dir, self.source_env)?;
            let (fresh_shadow_env, fresh_shadow_guard) = open_shadow_env(
                self.shadow_dir,
                self.source_env,
                self.policies.target_map_size,
                snapshot.named_db_count,
            )?;
            return Ok(ShadowBuildInit::Ready {
                shadow_env: fresh_shadow_env,
                shadow_guard: fresh_shadow_guard,
                checkpoint: None,
            });
        }

        Ok(ShadowBuildInit::Ready {
            shadow_env,
            shadow_guard,
            checkpoint,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn stream_migration_batches(
        &self,
        shadow_env: &Env<WithoutTls>,
        source_db: Database<Bytes, Bytes>,
        rtxn: &RoTxn<'_>,
        snapshot: &SourceSnapshot,
        plan: &[MigrationStep],
        selected_series_keys: &[&str],
        resume_mode: ResumeMode,
        checkpoint: Option<&MigrationCheckpoint>,
        consent_ctx: LossyConsentContext<'_>,
        state: &mut BatchBuildState,
    ) -> Result<(), MigrationError> {
        let batch_size = self.policies.batch_size.max(1);
        let mut intermediate_batches: Vec<Vec<MigrationOutputRecord>> =
            (0..plan.len().saturating_sub(1))
                .map(|_| Vec::with_capacity(batch_size))
                .collect();
        let mut final_batch: Vec<MigrationOutputRecord> = Vec::with_capacity(batch_size);

        let mut wtxn = shadow_env
            .write_txn()
            .map_err(heed_err(|| "failed to open shadow write transaction"))?;
        let shadow_db: Database<Bytes, Bytes> = shadow_env
            .create_database(&mut wtxn, Some(snapshot.db_name.as_str()))
            .map_err(heed_err(|| {
                format!("failed to create shadow database {}", snapshot.db_name)
            }))?;
        let audit_db: Database<Bytes, Bytes> = shadow_env
            .create_database(&mut wtxn, Some(AUDIT_DB_NAME))
            .map_err(heed_err(|| "failed to create migration audit database"))?;
        let shadow_db_id =
            alloc_or_get_db_id_in_wtxn(shadow_env, &mut wtxn, snapshot.db_name.as_str())
                .map_err(lmdb_err_to_migration_err)?;
        write_env_schema_meta_for_db(
            shadow_env,
            &mut wtxn,
            snapshot.db_name.as_str(),
            EnvSchemaMeta {
                format_version: 2,
                db_id: shadow_db_id,
                schema_epoch: self.target_epoch,
                min_reader_epoch: self.target_epoch,
            },
        )
        .map_err(lmdb_err_to_migration_err)?;
        let mut batch_series_ids: HashMap<String, u64> = HashMap::new();

        if let Some(cp) = checkpoint
            && cp.series_idx >= selected_series_keys.len() as u64
        {
            return Err(MigrationError::Validation(format!(
                "corrupt migration checkpoint series_idx {} out of bounds (len={})",
                cp.series_idx,
                selected_series_keys.len()
            )));
        }

        for (series_idx, series_key) in selected_series_keys.iter().enumerate() {
            let series_idx_u64 = series_idx as u64;
            validate_series_key(series_key).map_err(lmdb_err_to_migration_err)?;
            if let Some(cp) = checkpoint
                && series_idx_u64 < cp.series_idx
            {
                continue;
            }
            let Some(&source_series_id) = snapshot.s2i.get(*series_key) else {
                if let Some(cp) = checkpoint
                    && series_idx_u64 == cp.series_idx
                {
                    return Err(MigrationError::Validation(format!(
                        "corrupt migration checkpoint points to unmapped series {series_key}"
                    )));
                }
                continue;
            };
            let (min_key, max_key) = series_id_bounds(source_series_id, 0, u64::MAX);
            let start_bound = if let Some(cp) = checkpoint
                && series_idx_u64 == cp.series_idx
            {
                if cp.last_key.len() != 16 {
                    return Err(MigrationError::Validation(format!(
                        "corrupt migration checkpoint last_key length {} (expected 16)",
                        cp.last_key.len()
                    )));
                }
                if cp.last_key.as_slice() < min_key.as_slice()
                    || cp.last_key.as_slice() > max_key.as_slice()
                {
                    return Err(MigrationError::Validation(
                        "corrupt migration checkpoint key outside series bounds".to_string(),
                    ));
                }
                if cp.last_key.as_slice() == max_key.as_slice() {
                    continue;
                }
                Bound::Excluded(cp.last_key.as_slice())
            } else {
                Bound::Included(min_key.as_slice())
            };
            let range = (start_bound, Bound::Included(max_key.as_slice()));
            let iter = source_db.range(rtxn, &range).map_err(heed_err(|| {
                format!("failed to iterate source series {series_key}")
            }))?;

            for row in iter {
                let (key, raw) = row.map_err(heed_err(|| {
                    format!("failed reading source row for series {series_key}")
                }))?;
                let timestamp = decode_sample_key_for_series(key, source_series_id)
                    .map_err(lmdb_err_to_migration_err)?;
                let source_aad = CodecAad {
                    series_key,
                    timestamp,
                    sub_db_name: Some(snapshot.db_name.as_str()),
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
                let (out_range, step_dropped) = apply_plan(
                    MigrationInput {
                        series_key,
                        timestamp,
                        plain: plain.as_slice(),
                    },
                    plan,
                    &mut intermediate_batches,
                    &mut final_batch,
                )?;

                state.records_in = state
                    .records_in
                    .checked_add(1)
                    .ok_or_else(|| MigrationError::Validation("records_in overflow".to_string()))?;

                if step_dropped || out_range.is_empty() {
                    if !self.policies.allow_lossy {
                        return Err(MigrationError::Validation(
                            "migration dropped a record without allow_lossy".to_string(),
                        ));
                    }
                    if !state.lossy_consent_verified {
                        verify_lossy_consent(
                            consent_ctx,
                            &self.policies,
                            self.lossy_consent_verifier,
                        )?;
                        state.lossy_consent_verified = true;
                    }
                    state.dropped_any = true;
                }

                for record in &final_batch[out_range] {
                    validate_series_key(record.series_key.as_str())
                        .map_err(lmdb_err_to_migration_err)?;
                    let target_series_id = match batch_series_ids.get(record.series_key.as_str()) {
                        Some(&id) => id,
                        None => {
                            let id = get_or_create_series_id_raw(
                                shadow_env,
                                &mut wtxn,
                                shadow_db_id,
                                record.series_key.as_str(),
                            )
                            .map_err(lmdb_err_to_migration_err)?;
                            batch_series_ids.insert(record.series_key.clone(), id);
                            id
                        }
                    };
                    if !state
                        .output_series_keys
                        .contains(record.series_key.as_str())
                    {
                        state
                            .manifest_budget
                            .add_output_series_key(record.series_key.as_str())?;
                        state.output_series_keys.insert(record.series_key.clone());
                    }
                    let target_aad = CodecAad {
                        series_key: record.series_key.as_str(),
                        timestamp: record.timestamp,
                        sub_db_name: Some(snapshot.db_name.as_str()),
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
                    let output_key = encode_sample_key(target_series_id, record.timestamp);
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
                    state.records_out = state.records_out.checked_add(1).ok_or_else(|| {
                        MigrationError::Validation("records_out overflow".to_string())
                    })?;
                }

                if state.records_in.is_multiple_of(batch_size as u64) {
                    validate_steps(plan, &intermediate_batches, &final_batch)?;
                    for batch in &mut intermediate_batches {
                        batch.clear();
                    }
                    final_batch.clear();
                    let next_batch_index = state.batch_index.checked_add(1).ok_or_else(|| {
                        MigrationError::Validation("batch index overflow".to_string())
                    })?;
                    if resume_mode == ResumeMode::Resumable {
                        let cp = MigrationCheckpoint {
                            phase: CheckpointPhase::Streaming,
                            records_in: state.records_in,
                            records_out: state.records_out,
                            batch_index: next_batch_index,
                            series_idx: series_idx_u64,
                            last_key: key.to_vec(),
                            output_series_keys: state.output_series_keys.clone(),
                            lossy_consent_verified: state.lossy_consent_verified,
                            dropped_any: state.dropped_any,
                        };
                        write_checkpoint_in_txn(audit_db, &mut wtxn, &cp)?;
                    }
                    wtxn.commit()
                        .map_err(heed_err(|| "failed to commit shadow batch"))?;
                    // Only trust cached series_key -> series_id mappings for the lifetime of a write txn.
                    batch_series_ids.clear();
                    if self.policies.fsync_every_batch {
                        shadow_env
                            .force_sync()
                            .map_err(heed_err(|| "failed to fsync shadow batch"))?;
                    }
                    if let Some(progress) = self.progress {
                        progress.on_event(ProgressEvent::BatchCommitted {
                            batch_index: state.batch_index,
                            records_in: state.records_in,
                            records_out: state.records_out,
                        });
                    }
                    state.batch_index = next_batch_index;
                    wtxn = shadow_env
                        .write_txn()
                        .map_err(heed_err(|| "failed to open next shadow write transaction"))?;
                }
            }
        }

        validate_steps(plan, &intermediate_batches, &final_batch)?;
        if resume_mode == ResumeMode::Resumable {
            let cp = MigrationCheckpoint {
                phase: CheckpointPhase::RowsComplete,
                records_in: state.records_in,
                records_out: state.records_out,
                batch_index: state.batch_index,
                series_idx: selected_series_keys.len() as u64,
                last_key: Vec::new(),
                output_series_keys: state.output_series_keys.clone(),
                lossy_consent_verified: state.lossy_consent_verified,
                dropped_any: state.dropped_any,
            };
            write_checkpoint_in_txn(audit_db, &mut wtxn, &cp)?;
        }
        wtxn.commit()
            .map_err(heed_err(|| "failed to commit final shadow batch"))
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_shadow_manifest(
        &self,
        shadow_env: Env<WithoutTls>,
        shadow_guard: OpenEnvHandle,
        source_norm: &Path,
        snapshot: &SourceSnapshot,
        selected_series_keys: &[&str],
        codec_in_fp: [u8; 32],
        codec_out_fp: [u8; 32],
        plan_is_lossy: bool,
        state: BatchBuildState,
    ) -> Result<MigrationManifest, MigrationError> {
        let mut manifest = MigrationManifest {
            source_epoch: self.source_epoch,
            target_epoch: self.target_epoch,
            source_path: self.source_env.path().to_path_buf(),
            database_name: snapshot.db_name.clone(),
            series_keys: selected_series_keys
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            output_series_keys: state.output_series_keys.into_iter().collect(),
            records_in: state.records_in,
            records_out: state.records_out,
            lossy: plan_is_lossy || state.dropped_any,
            source_fingerprint: snapshot.source_fingerprint,
            codec_in_fingerprint: codec_in_fp,
            codec_out_fingerprint: codec_out_fp,
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(Vec::new()),
        };
        manifest.manifest_hash = manifest_hash(&manifest)?;
        manifest.auth_tag = self
            .manifest_auth
            .sign_manifest(manifest.manifest_hash)
            .map_err(|source| MigrationError::Auth {
                context: "failed to authenticate migration manifest".to_string(),
                source,
            })?;

        write_audit_record(&shadow_env, &manifest)?;
        let (shadow_db_id, series_counts) =
            validate_shadow_payloads(&shadow_env, &manifest, self.codec_out, self.manifest_auth)?;
        if !series_counts.is_empty() {
            let mut wtxn = shadow_env.write_txn().map_err(heed_err(
                || "failed to open write txn for shadow series counts",
            ))?;
            for (series_id, count) in series_counts {
                write_series_count_raw(&shadow_env, &mut wtxn, shadow_db_id, series_id, count)
                    .map_err(lmdb_err_to_migration_err)?;
            }
            wtxn.commit()
                .map_err(heed_err(|| "failed to commit shadow series counts"))?;
        }
        shadow_env
            .force_sync()
            .map_err(heed_err(|| "failed to fsync complete shadow env"))?;

        write_manifest_files_to_shadow(source_norm, self.shadow_dir, &manifest)?;
        clear_checkpoint(&shadow_env)?;
        shadow_env.force_sync().map_err(heed_err(
            || "failed to fsync shadow env after clearing checkpoint",
        ))?;

        remove_file_if_exists(&self.shadow_dir.join(SENTINEL_FILE), "sentinel")?;
        fsync_dir(self.shadow_dir)?;

        close_recovery_env(shadow_env, shadow_guard);
        Ok(manifest)
    }
}

fn emit_finished(progress: Option<&dyn ProgressSink>, report: &MigrationReport) {
    if let Some(sink) = progress {
        let hash_hex = report.manifest.manifest_hash_hex();
        sink.on_event(ProgressEvent::Finished {
            records_in: report.records_in,
            records_out: report.records_out,
            manifest_hash: hash_hex.as_str(),
        });
    }
}

fn sentinel_matches(shadow_dir: &Path, expected: &str) -> Result<bool, MigrationError> {
    let sentinel = shadow_dir.join(SENTINEL_FILE);
    match read_bounded_utf8_file_opt(&sentinel, "migration sentinel", true)? {
        Some(existing) => Ok(existing == expected),
        None => Ok(false),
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

struct RemoveDirGuard(PathBuf);

impl Drop for RemoveDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

enum ShadowBuildInit {
    AlreadyCompleted(MigrationManifest),
    Ready {
        shadow_env: Env<WithoutTls>,
        shadow_guard: OpenEnvHandle,
        checkpoint: Option<MigrationCheckpoint>,
    },
}

struct BatchBuildState {
    records_in: u64,
    records_out: u64,
    batch_index: u64,
    output_series_keys: BTreeSet<String>,
    dropped_any: bool,
    lossy_consent_verified: bool,
    manifest_budget: ManifestSizeBudget,
}

#[derive(Debug, Clone)]
struct ManifestSizeBudget {
    base_bytes: usize,
    output_count: usize,
    output_keys_bytes: usize,
    max_bytes: usize,
}

impl ManifestSizeBudget {
    fn new(
        source_epoch: SchemaEpoch,
        target_epoch: SchemaEpoch,
        source_path: &Path,
        database_name: &str,
        selected_series_keys: &[&str],
        max_bytes: usize,
    ) -> Result<Self, MigrationError> {
        let escaped_source_path_len = escape_path_value(source_path)?.len();
        let escaped_db_name_len = escaped_manifest_len(database_name);
        let selected_keys_bytes = encoded_key_list_len(selected_series_keys);
        // Exact lower bound for all non-`output_series_keys` manifest fields
        // (minimum 1 digit each for `records_in`/`records_out`, `"true"` for
        // `lossy`, 4x 64-char hex digests, empty `auth_tag`, and `"output_series_keys==\n"`).
        const FIXED_TEMPLATE_BYTES: usize = "source_epoch=\n\
             target_epoch=\n\
             source_path=\n\
             database_name=\n\
             series_keys=\n\
             output_series_keys==\n\
             records_in=0\n\
             records_out=0\n\
             lossy=true\n\
             source_fingerprint=\n\
             codec_in_fingerprint=\n\
             codec_out_fingerprint=\n\
             manifest_hash=\n\
             auth_tag=\n"
            .len()
            + 4 * 64;
        let base_bytes = FIXED_TEMPLATE_BYTES
            .saturating_add(decimal_len(source_epoch as usize))
            .saturating_add(decimal_len(target_epoch as usize))
            .saturating_add(escaped_source_path_len)
            .saturating_add(escaped_db_name_len)
            .saturating_add(selected_keys_bytes);
        let budget = Self {
            base_bytes,
            output_count: 0,
            output_keys_bytes: 0,
            max_bytes,
        };
        budget.check()?;
        Ok(budget)
    }

    fn min_manifest_bytes(&self) -> usize {
        self.base_bytes
            .saturating_add(decimal_len(self.output_count))
            .saturating_add(self.output_keys_bytes)
    }

    fn add_output_series_key(&mut self, key: &str) -> Result<(), MigrationError> {
        let key_bytes = escaped_manifest_len(key);
        let sep = usize::from(self.output_count > 0);
        self.output_count = self.output_count.saturating_add(1);
        self.output_keys_bytes = self
            .output_keys_bytes
            .saturating_add(sep)
            .saturating_add(key_bytes);
        self.check()
    }

    fn check(&self) -> Result<(), MigrationError> {
        let min_bytes = self.min_manifest_bytes();
        if min_bytes.saturating_add(MANIFEST_HISTORY_SEP.len()) > self.max_bytes {
            return Err(MigrationError::Validation(format!(
                "migration manifest exceeds maximum control file size ({min_bytes} + {} > {} bytes) across {} distinct output_series_keys",
                MANIFEST_HISTORY_SEP.len(),
                self.max_bytes,
                self.output_count
            )));
        }
        Ok(())
    }
}

fn decimal_len(n: usize) -> usize {
    if n == 0 { 1 } else { (n.ilog10() as usize) + 1 }
}

fn escaped_manifest_len(input: &str) -> usize {
    input.bytes().fold(0_usize, |acc, b| {
        acc.saturating_add(match b {
            b'%' | b',' | b'=' | b'\n' | b'\r' | b'\0' => 3,
            _ => 1,
        })
    })
}

fn encoded_key_list_len(keys: &[&str]) -> usize {
    let mut total = decimal_len(keys.len()).saturating_add(1); // "<count>="
    for (idx, key) in keys.iter().enumerate() {
        if idx > 0 {
            total = total.saturating_add(1);
        }
        total = total.saturating_add(escaped_manifest_len(key));
    }
    total
}

fn compute_expected_records(snapshot: &SourceSnapshot, selected_series_keys: &[&str]) -> u64 {
    selected_series_keys.iter().fold(0_u64, |acc, key| {
        let count = snapshot
            .s2i
            .get(*key)
            .and_then(|id| snapshot.series_counts.get(id))
            .copied()
            .unwrap_or(0);
        acc.saturating_add(count)
    })
}

struct SourceSnapshot {
    db_name: String,
    named_db_count: u32,
    s2i: BTreeMap<String, u64>,
    source_fingerprint: [u8; 32],
    total_records: u64,
    series_counts: BTreeMap<u64, u64>,
}

#[derive(Clone, Copy)]
struct LossyConsentContext<'a> {
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    database_name: &'a str,
    series_keys: &'a [&'a str],
    source_fingerprint: [u8; 32],
    codec_in_fingerprint: [u8; 32],
    codec_out_fingerprint: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum CheckpointPhase {
    Streaming = 1,
    RowsComplete = 2,
}

impl CheckpointPhase {
    fn decode(raw: u8) -> Result<Self, MigrationError> {
        match raw {
            1 => Ok(Self::Streaming),
            2 => Ok(Self::RowsComplete),
            other => Err(MigrationError::Validation(format!(
                "invalid migration checkpoint phase {other}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MigrationCheckpoint {
    phase: CheckpointPhase,
    records_in: u64,
    records_out: u64,
    batch_index: u64,
    series_idx: u64,
    last_key: Vec<u8>,
    output_series_keys: BTreeSet<String>,
    lossy_consent_verified: bool,
    dropped_any: bool,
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
        let mut out = Vec::with_capacity(44 + self.last_key.len());
        out.push(CHECKPOINT_FORMAT_VERSION);
        out.push(self.phase as u8);
        out.push(u8::from(self.lossy_consent_verified));
        out.push(u8::from(self.dropped_any));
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
        let mut cursor = ByteCursor::new(raw, "migration checkpoint");
        let version = cursor.read_u8().map_err(lmdb_err_to_migration_err)?;
        if version != CHECKPOINT_FORMAT_VERSION {
            return Err(MigrationError::Validation(format!(
                "unsupported migration checkpoint format version {version}"
            )));
        }
        let phase = CheckpointPhase::decode(cursor.read_u8().map_err(lmdb_err_to_migration_err)?)?;
        let lossy_consent_verified = cursor.read_bool().map_err(lmdb_err_to_migration_err)?;
        let dropped_any = cursor.read_bool().map_err(lmdb_err_to_migration_err)?;
        let records_in = cursor.read_u64().map_err(lmdb_err_to_migration_err)?;
        let records_out = cursor.read_u64().map_err(lmdb_err_to_migration_err)?;
        let batch_index = cursor.read_u64().map_err(lmdb_err_to_migration_err)?;
        let series_idx = cursor.read_u64().map_err(lmdb_err_to_migration_err)?;
        let last_key_len = cursor.read_u32().map_err(lmdb_err_to_migration_err)? as usize;
        let last_key = cursor
            .read_bytes(last_key_len)
            .map_err(lmdb_err_to_migration_err)?
            .to_vec();
        let out_count = cursor.read_u32().map_err(lmdb_err_to_migration_err)? as usize;
        let mut output_series_keys = BTreeSet::new();
        for _ in 0..out_count {
            let key_len = cursor.read_u32().map_err(lmdb_err_to_migration_err)? as usize;
            let key_bytes = cursor
                .read_bytes(key_len)
                .map_err(lmdb_err_to_migration_err)?;
            let key = std::str::from_utf8(key_bytes).map_err(|err| {
                MigrationError::Validation(format!("checkpoint series_key is not utf8: {err}"))
            })?;
            output_series_keys.insert(key.to_string());
        }
        if !cursor.is_eof() {
            return Err(MigrationError::Validation(
                "checkpoint contains trailing bytes".to_string(),
            ));
        }
        Ok(Self {
            phase,
            records_in,
            records_out,
            batch_index,
            series_idx,
            last_key,
            output_series_keys,
            lossy_consent_verified,
            dropped_any,
        })
    }
}

fn read_checkpoint(env: &Env<WithoutTls>) -> Result<Option<MigrationCheckpoint>, MigrationError> {
    let rtxn = env.read_txn().map_err(heed_err(
        || "failed to open read transaction for migration checkpoint",
    ))?;
    let Some(audit_db): Option<Database<Bytes, Bytes>> = env
        .open_database(&rtxn, Some(AUDIT_DB_NAME))
        .map_err(heed_err(
            || "failed to open migration audit database for checkpoint",
        ))?
    else {
        return Ok(None);
    };
    let Some(raw) = audit_db
        .get(&rtxn, CHECKPOINT_KEY)
        .map_err(heed_err(|| "failed to read migration checkpoint"))?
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
        .map_err(heed_err(|| "failed to write migration checkpoint"))
}

fn verify_lossy_consent(
    ctx: LossyConsentContext<'_>,
    policies: &RunnerPolicies,
    verifier: Option<&dyn LossyConsentVerifier>,
) -> Result<(), MigrationError> {
    if !policies.require_admin_signature_for_lossy {
        return Ok(());
    }
    let Some(verifier) = verifier else {
        return Err(MigrationError::Auth {
            context: "lossy migration requires admin lossy_consent_verifier".to_string(),
            source: AuthError::Message("missing lossy consent verifier".to_string()),
        });
    };
    let Some(tag) = policies.lossy_consent_tag.as_ref() else {
        return Err(MigrationError::Auth {
            context: "lossy migration requires admin lossy_consent_tag".to_string(),
            source: AuthError::Message("missing lossy consent tag".to_string()),
        });
    };
    let consent_hash = compute_lossy_consent_hash(
        ctx.source_epoch,
        ctx.target_epoch,
        ctx.database_name,
        ctx.series_keys,
        ctx.source_fingerprint,
        ctx.codec_in_fingerprint,
        ctx.codec_out_fingerprint,
    );
    verifier
        .verify_lossy_consent(consent_hash, tag)
        .map_err(|source| MigrationError::Auth {
            context: "lossy migration consent signature verification failed".to_string(),
            source,
        })
}

fn apply_plan(
    input: MigrationInput<'_>,
    plan: &[MigrationStep],
    intermediate_batches: &mut [Vec<MigrationOutputRecord>],
    final_batch: &mut Vec<MigrationOutputRecord>,
) -> Result<(Range<usize>, bool), MigrationError> {
    let Some((last_step, init_steps)) = plan.split_last() else {
        let start = final_batch.len();
        final_batch.push(MigrationOutputRecord {
            series_key: input.series_key.to_string(),
            timestamp: input.timestamp,
            plain: input.plain.to_vec(),
        });
        return Ok((start..final_batch.len(), false));
    };

    if init_steps.is_empty() {
        let start = final_batch.len();
        let mut sink = MigrationOutSink::new(final_batch);
        (last_step.migrate)(input, &mut sink)?;
        let dropped = final_batch.len() == start;
        return Ok((start..final_batch.len(), dropped));
    }

    let mut dropped = false;
    let mut current = Vec::new();
    {
        let mut sink = MigrationOutSink::new(&mut current);
        (init_steps[0].migrate)(input, &mut sink)?;
    }
    if current.is_empty() {
        dropped = true;
    }
    intermediate_batches[0].extend(current.iter().cloned());

    for (step, step_batch) in init_steps[1..]
        .iter()
        .zip(intermediate_batches[1..].iter_mut())
    {
        let mut next = Vec::new();
        for record in &current {
            let before = next.len();
            let mut sink = MigrationOutSink::new(&mut next);
            (step.migrate)(
                MigrationInput {
                    series_key: record.series_key.as_str(),
                    timestamp: record.timestamp,
                    plain: record.plain.as_slice(),
                },
                &mut sink,
            )?;
            if next.len() == before {
                dropped = true;
            }
        }
        if !current.is_empty() && next.len() < current.len() {
            dropped = true;
        }
        step_batch.extend(next.iter().cloned());
        current = next;
    }

    let start = final_batch.len();
    for record in &current {
        let before = final_batch.len();
        let mut sink = MigrationOutSink::new(final_batch);
        (last_step.migrate)(
            MigrationInput {
                series_key: record.series_key.as_str(),
                timestamp: record.timestamp,
                plain: record.plain.as_slice(),
            },
            &mut sink,
        )?;
        if final_batch.len() == before {
            dropped = true;
        }
    }
    let emitted = final_batch.len() - start;
    if (!current.is_empty() && emitted < current.len()) || emitted == 0 {
        dropped = true;
    }
    Ok((start..final_batch.len(), dropped))
}

fn validate_steps(
    plan: &[MigrationStep],
    intermediate_batches: &[Vec<MigrationOutputRecord>],
    final_batch: &[MigrationOutputRecord],
) -> Result<(), MigrationError> {
    let Some((last_step, init_steps)) = plan.split_last() else {
        return Ok(());
    };
    for (step, batch) in init_steps.iter().zip(intermediate_batches.iter()) {
        if !batch.is_empty() {
            (step.validate_batch)(batch)?;
        }
    }
    if !final_batch.is_empty() {
        (last_step.validate_batch)(final_batch)?;
    }
    Ok(())
}

fn open_pinned_read_txn(
    env: &Env<WithoutTls>,
) -> Result<(RoTxn<'_, WithoutTls>, usize), MigrationError> {
    for _ in 0..MAX_PINNED_SNAPSHOT_RETRIES {
        let pre_txn_id = env.info().last_txn_id;
        let rtxn = env
            .read_txn()
            .map_err(heed_err(|| "failed to open source read transaction"))?;
        let post_txn_id = env.info().last_txn_id;
        if pre_txn_id == post_txn_id {
            return Ok((rtxn, pre_txn_id));
        }
        drop(rtxn);
    }
    Err(MigrationError::Validation(
        "source environment is under continuous concurrent writes; retry migration when quiescent"
            .to_string(),
    ))
}

fn ensure_source_unmodified(
    env: &Env<WithoutTls>,
    snapshot_txn_id: usize,
) -> Result<(), MigrationError> {
    let current_txn_id = env.info().last_txn_id;
    if current_txn_id != snapshot_txn_id {
        return Err(MigrationError::Validation(format!(
            "concurrent writes detected on source LMDB environment during migration (txn_id advanced from {snapshot_txn_id} to {current_txn_id}); aborting promotion to prevent data loss"
        )));
    }
    Ok(())
}

fn validate_target_map_size(target_map_size: Option<usize>) -> Result<(), MigrationError> {
    if let Some(size) = target_map_size {
        let page_size = host_page_size();
        if size == 0 || !size.is_multiple_of(page_size) {
            return Err(MigrationError::Validation(format!(
                "target_map_size ({size}) must be non-zero and aligned to host page size ({page_size})"
            )));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn nearest_existing_ancestor(path: &Path) -> &Path {
    let mut probe = path;
    while !probe.exists() {
        let Some(parent) = probe.parent() else {
            return Path::new(".");
        };
        if parent.as_os_str().is_empty() {
            return Path::new(".");
        }
        probe = parent;
    }
    if probe.as_os_str().is_empty() {
        Path::new(".")
    } else {
        probe
    }
}

#[cfg(unix)]
fn validate_same_filesystem(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
) -> Result<(), MigrationError> {
    use std::os::unix::fs::MetadataExt;

    let dev_of = |label: &str, path: &Path| -> Result<u64, MigrationError> {
        let ancestor = nearest_existing_ancestor(path);
        fs::metadata(ancestor)
            .map(|meta| meta.dev())
            .map_err(io_err(|| {
                format!("failed to stat {label} ancestor {}", ancestor.display())
            }))
    };

    let source_dev = dev_of("source_dir", source_dir)?;
    let shadow_dev = dev_of("shadow_dir", shadow_dir)?;
    let backup_dev = dev_of("backup_dir", backup_dir)?;
    if source_dev != shadow_dev || source_dev != backup_dev {
        return Err(MigrationError::Validation(format!(
            "migration paths must reside on the same filesystem for atomic rename: source_dir={} (dev={source_dev}), shadow_dir={} (dev={shadow_dev}), backup_dir={} (dev={backup_dev})",
            source_dir.display(),
            shadow_dir.display(),
            backup_dir.display()
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
fn validate_same_filesystem(
    _source_dir: &Path,
    _shadow_dir: &Path,
    _backup_dir: &Path,
) -> Result<(), MigrationError> {
    Ok(())
}

#[cfg(unix)]
fn check_shadow_disk_headroom(
    shadow_dir: &Path,
    source_env: &Env<WithoutTls>,
) -> Result<(), MigrationError> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let info = source_env.info();
    let stat = source_env.stat();
    let active_source_bytes =
        u64::from(stat.page_size).saturating_mul((info.last_page_number as u64).saturating_add(1));

    let probe_path = nearest_existing_ancestor(shadow_dir);
    let c_path = CString::new(probe_path.as_os_str().as_bytes()).map_err(|_| {
        MigrationError::Validation(format!(
            "shadow mount path {} contains an interior NUL byte",
            probe_path.display()
        ))
    })?;
    let mut vfs = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `c_path` is a valid NUL-terminated path and `vfs` is writable storage.
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), vfs.as_mut_ptr()) };
    if rc != 0 {
        return Err(MigrationError::Io {
            context: format!(
                "failed to inspect free disk space for {}",
                probe_path.display()
            ),
            source: std::io::Error::last_os_error(),
        });
    }
    // SAFETY: `statvfs` returned 0 and fully initialized `vfs`.
    let vfs = unsafe { vfs.assume_init() };
    #[allow(clippy::unnecessary_cast)]
    let available = (vfs.f_bavail as u64).saturating_mul(vfs.f_frsize as u64);
    if available < active_source_bytes {
        return Err(MigrationError::Validation(format!(
            "insufficient free disk space for shadow env at {}: available={available} bytes, required>={active_source_bytes} bytes",
            shadow_dir.display()
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_shadow_disk_headroom(
    _shadow_dir: &Path,
    _source_env: &Env<WithoutTls>,
) -> Result<(), MigrationError> {
    Ok(())
}

fn open_payload_db(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    db_name: &str,
) -> Result<Database<Bytes, Bytes>, MigrationError> {
    env.open_database(rtxn, Some(db_name))
        .map_err(heed_err(|| format!("failed to open database {db_name}")))?
        .ok_or_else(|| MigrationError::Validation(format!("database {db_name} not found")))
}

fn db_entry_count(
    rtxn: &RoTxn<'_>,
    db: Database<Bytes, Bytes>,
    context: &str,
) -> Result<u64, MigrationError> {
    let stat = db.stat(rtxn).map_err(heed_err(|| context))?;
    Ok(stat.entries as u64)
}

fn resolve_source_dictionary(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    source_db: Database<Bytes, Bytes>,
    db_name: &str,
    source_meta: Option<EnvSchemaMeta>,
    expected_epoch: Option<SchemaEpoch>,
) -> Result<SeriesDictionary, MigrationError> {
    match source_meta {
        Some(meta) => {
            if let Some(expected) = expected_epoch
                && meta.schema_epoch != expected
            {
                return Err(MigrationError::Validation(format!(
                    "source schema epoch mismatch for db {db_name}: on-disk={}, expected={expected}",
                    meta.schema_epoch
                )));
            }
            load_verified_series_dictionary(env, rtxn, meta.db_id)
                .map_err(lmdb_err_to_migration_err)
        }
        None => {
            let total = db_entry_count(rtxn, source_db, "failed to stat source database")?;
            if total > 0 {
                return Err(MigrationError::Validation(format!(
                    "non-empty source database {db_name} ({total} records) is missing its sm2: schema metadata header; legacy headerless databases are not supported"
                )));
            }
            if let Some(expected) = expected_epoch
                && expected != 0
            {
                return Err(MigrationError::Validation(format!(
                    "empty source database {db_name} without schema metadata header can only migrate from epoch 0, got expected={expected}"
                )));
            }
            Ok((BTreeMap::new(), BTreeMap::new()))
        }
    }
}

/// Discovers the single payload database, validates its schema metadata and dictionary,
/// and computes its canonical BLAKE3 fingerprint and per-series counts in a single pass.
fn inspect_source_snapshot(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    expected_epoch: Option<SchemaEpoch>,
) -> Result<SourceSnapshot, MigrationError> {
    let (db_name, named_db_count) = discover_single_payload_db_with_count(env, rtxn)?;
    let source_db = open_payload_db(env, rtxn, db_name.as_str())?;
    let source_meta = read_env_schema_meta_for_db(env, rtxn, db_name.as_str())
        .map_err(lmdb_err_to_migration_err)?;
    let (s2i, i2s) = resolve_source_dictionary(
        env,
        rtxn,
        source_db,
        db_name.as_str(),
        source_meta,
        expected_epoch,
    )?;

    let stat_entries = db_entry_count(rtxn, source_db, "failed to stat source database")?;
    let mut hasher = blake3::Hasher::new();
    let mut visited = 0_u64;
    let mut series_counts = BTreeMap::new();
    for (series_key, &series_id) in &s2i {
        let (min_key, max_key) = series_id_bounds(series_id, 0, u64::MAX);
        let range = (
            Bound::Included(min_key.as_slice()),
            Bound::Included(max_key.as_slice()),
        );
        let iter = source_db.range(rtxn, &range).map_err(heed_err(|| {
            format!("failed to iterate source fingerprint for series {series_key}")
        }))?;
        let mut series_count = 0_u64;
        for row in iter {
            let (key, value) = row.map_err(heed_err(|| {
                format!("failed reading source fingerprint row for series {series_key}")
            }))?;
            let timestamp =
                decode_sample_key_for_series(key, series_id).map_err(lmdb_err_to_migration_err)?;
            update_len_prefixed(&mut hasher, series_key.as_bytes());
            hasher.update(&timestamp.to_be_bytes());
            update_len_prefixed(&mut hasher, value);
            series_count = series_count
                .checked_add(1)
                .ok_or_else(|| MigrationError::Validation("record count overflow".to_string()))?;
        }
        if series_count > 0 {
            series_counts.insert(series_id, series_count);
            visited = visited.checked_add(series_count).ok_or_else(|| {
                MigrationError::Validation("source fingerprint record count overflow".to_string())
            })?;
        }
    }
    if visited != stat_entries {
        verify_all_keys_in_txn(rtxn, source_db, &i2s)?;
        return Err(MigrationError::Validation(format!(
            "source fingerprint row count mismatch: visited={visited} across dictionary, raw_count={stat_entries}"
        )));
    }
    Ok(SourceSnapshot {
        db_name,
        named_db_count,
        s2i,
        source_fingerprint: *hasher.finalize().as_bytes(),
        total_records: visited,
        series_counts,
    })
}

fn verify_schema_meta_in_txn(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    manifest: &MigrationManifest,
) -> Result<EnvSchemaMeta, MigrationError> {
    let meta = read_env_schema_meta_for_db(env, rtxn, manifest.database_name.as_str())
        .map_err(lmdb_err_to_migration_err)?
        .ok_or_else(|| {
            MigrationError::Validation(format!(
                "database {} is missing its sm2: schema metadata header",
                manifest.database_name
            ))
        })?;
    if meta.format_version != 2 {
        return Err(MigrationError::Validation(format!(
            "unsupported schema metadata format_version {} for db {} (expected 2)",
            meta.format_version, manifest.database_name
        )));
    }
    if meta.db_id == 0 {
        return Err(MigrationError::Validation(format!(
            "invalid schema metadata db_id=0 for db {}",
            manifest.database_name
        )));
    }
    if meta.schema_epoch != manifest.target_epoch {
        return Err(MigrationError::Validation(format!(
            "schema metadata epoch mismatch for db {}: on-disk={}, manifest={}",
            manifest.database_name, meta.schema_epoch, manifest.target_epoch
        )));
    }
    if meta.min_reader_epoch != manifest.target_epoch {
        return Err(MigrationError::Validation(format!(
            "schema metadata min_reader_epoch mismatch for db {}: on-disk={}, manifest={}",
            manifest.database_name, meta.min_reader_epoch, manifest.target_epoch
        )));
    }
    Ok(meta)
}

fn discover_single_payload_db_with_count(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
) -> Result<(String, u32), MigrationError> {
    let names_db: Database<Str, DecodeIgnore> = env
        .open_database(rtxn, None)
        .map_err(heed_err(
            || "failed to open unnamed database for database discovery",
        ))?
        .ok_or_else(|| MigrationError::Validation("unnamed database not found".to_string()))?;

    let mut names = Vec::new();
    let mut named_db_count = 0_u32;
    let iter = names_db
        .iter(rtxn)
        .map_err(heed_err(|| "failed to iterate database names"))?;
    for row in iter {
        let (name, ()) = row.map_err(heed_err(|| "failed reading database name"))?;
        named_db_count = named_db_count.saturating_add(1);
        if name.starts_with(INTERNAL_DB_PREFIX) {
            if name != META_DB_NAME && name != AUDIT_DB_NAME {
                return Err(MigrationError::Validation(format!(
                    "cannot migrate environment containing unsupported internal database {name}; migrating a replicated or extended environment would discard internal state"
                )));
            }
            continue;
        }
        if env
            .open_database::<Bytes, Bytes>(rtxn, Some(name))
            .map_err(heed_err(|| format!("failed to probe database {name}")))?
            .is_some()
        {
            names.push(name.to_string());
        }
    }

    match names.as_slice() {
        [name] => Ok((name.clone(), named_db_count)),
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

fn verify_all_keys_in_txn(
    rtxn: &RoTxn<'_>,
    db: Database<Bytes, Bytes>,
    i2s: &BTreeMap<u64, String>,
) -> Result<(), MigrationError> {
    let iter = db
        .remap_data_type::<DecodeIgnore>()
        .iter(rtxn)
        .map_err(heed_err(|| "failed to verify all keys in database"))?;
    for row in iter {
        let (key, ()) =
            row.map_err(heed_err(|| "failed reading row during full integrity scan"))?;
        let (series_id, _timestamp) = decode_sample_key(key).map_err(lmdb_err_to_migration_err)?;
        if !i2s.contains_key(&series_id) {
            return Err(MigrationError::Validation(format!(
                "orphan sample row references unmapped series_id={series_id} missing from i2s dictionary"
            )));
        }
    }
    Ok(())
}

fn prepare_shadow(
    shadow_dir: &Path,
    resume_mode: ResumeMode,
    expected_sentinel: &str,
) -> Result<bool, MigrationError> {
    let shadow_norm = normalize_path_with_policy(shadow_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    let shadow_dir = shadow_norm.as_path();
    if expected_sentinel.len() as u64 > MAX_CONTROL_FILE_BYTES {
        return Err(MigrationError::Validation(format!(
            "migration sentinel exceeds maximum size ({} > {MAX_CONTROL_FILE_BYTES} bytes)",
            expected_sentinel.len()
        )));
    }
    let sentinel = shadow_dir.join(SENTINEL_FILE);
    if path_exists(shadow_dir, "shadow dir")? {
        if resume_mode == ResumeMode::Resumable && sentinel_matches(shadow_dir, expected_sentinel)?
        {
            return Ok(true);
        }
        fs::remove_dir_all(shadow_dir).map_err(io_err(|| {
            format!("failed to remove existing shadow {}", shadow_dir.display())
        }))?;
    }
    fs::create_dir_all(shadow_dir).map_err(io_err(|| {
        format!("failed to create shadow {}", shadow_dir.display())
    }))?;
    write_atomic(&sentinel, expected_sentinel.as_bytes())?;
    Ok(false)
}

#[cfg(any(windows, test))]
fn strip_windows_verbatim_trailing_dot_and_sep(path: &Path) -> PathBuf {
    let normalized = path.components().as_path();
    let Some(raw) = normalized.to_str() else {
        return normalized.to_path_buf();
    };
    let bytes = raw.as_bytes();
    let root_end_after = |offset: usize, segments: usize| -> Option<usize> {
        let mut pos = offset;
        for _ in 0..segments {
            let seg_len = bytes
                .get(pos..)?
                .iter()
                .position(|&b| matches!(b, b'\\' | b'/'))?;
            if seg_len == 0 {
                return None;
            }
            pos += seg_len + 1;
        }
        Some(pos)
    };
    let min_len = if bytes
        .get(..4)
        .is_some_and(|p| p.eq_ignore_ascii_case(br"\\?\"))
    {
        let rest = &bytes[4..];
        if rest
            .get(..4)
            .is_some_and(|p| p.eq_ignore_ascii_case(br"UNC\"))
        {
            root_end_after(8, 2).unwrap_or(8)
        } else if rest.len() >= 3
            && rest[0].is_ascii_alphabetic()
            && rest[1] == b':'
            && matches!(rest[2], b'\\' | b'/')
        {
            7
        } else {
            root_end_after(4, 1).unwrap_or(4)
        }
    } else if bytes.starts_with(br"\\.\") || bytes.starts_with(br"//./") {
        root_end_after(4, 1).unwrap_or(4)
    } else if bytes.starts_with(br"\\") || bytes.starts_with(br"//") {
        root_end_after(2, 2).unwrap_or(2)
    } else if bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/')
    {
        3
    } else if raw.starts_with(['\\', '/']) {
        1
    } else {
        0
    };
    let mut s = raw;
    loop {
        if let Some(trimmed) = s.strip_suffix(r"\.").or_else(|| s.strip_suffix("/.")) {
            if trimmed.len() >= min_len {
                s = trimmed;
            } else if s.len() > min_len {
                s = &s[..s.len() - 1];
            } else {
                break;
            }
        } else if s.len() > min_len
            && let Some(trimmed) = s.strip_suffix('\\').or_else(|| s.strip_suffix('/'))
        {
            s = trimmed;
        } else {
            break;
        }
    }
    PathBuf::from(s)
}

fn reject_overlap(
    name_a: &str,
    path_a: &Path,
    name_b: &str,
    path_b: &Path,
) -> Result<(), MigrationError> {
    if paths_equal_target(path_a, path_b)
        || path_starts_with_target(path_a, path_b)
        || path_starts_with_target(path_b, path_a)
    {
        return Err(MigrationError::Validation(format!(
            "migration paths must be distinct and non-overlapping: {name_a}={} overlaps {name_b}={}",
            path_a.display(),
            path_b.display()
        )));
    }
    Ok(())
}

fn validate_distinct_non_overlapping_normalized(
    source_norm: &Path,
    shadow_norm: &Path,
    backup_norm: &Path,
) -> Result<(), MigrationError> {
    reject_overlap("source_dir", source_norm, "shadow_dir", shadow_norm)?;
    reject_overlap("source_dir", source_norm, "backup_dir", backup_norm)?;
    reject_overlap("shadow_dir", shadow_norm, "backup_dir", backup_norm)?;
    Ok(())
}

fn validate_distinct_non_overlapping_paths(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
) -> Result<(PathBuf, PathBuf, PathBuf), MigrationError> {
    let source_norm = normalize_path(source_dir)?;
    let shadow_norm = normalize_path_with_policy(shadow_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    let backup_norm = normalize_path_with_policy(backup_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    validate_distinct_non_overlapping_normalized(&source_norm, &shadow_norm, &backup_norm)?;
    Ok((source_norm, shadow_norm, backup_norm))
}

const MAX_SYMLINK_HOPS: usize = 40;

fn is_symlink_loop_error(err: &std::io::Error) -> bool {
    #[cfg(unix)]
    {
        err.raw_os_error() == Some(libc::ELOOP)
    }
    #[cfg(not(unix))]
    {
        let _ = err;
        false
    }
}

enum OwnedPathComponent {
    Prefix(std::ffi::OsString),
    RootDir,
    CurDir,
    ParentDir,
    Normal(std::ffi::OsString),
}

impl OwnedPathComponent {
    fn from_path(path: &Path) -> Vec<Self> {
        path.components()
            .map(|c| match c {
                Component::Prefix(prefix) => Self::Prefix(prefix.as_os_str().to_os_string()),
                Component::RootDir => Self::RootDir,
                Component::CurDir => Self::CurDir,
                Component::ParentDir => Self::ParentDir,
                Component::Normal(s) => Self::Normal(s.to_os_string()),
            })
            .collect()
    }
}

#[derive(Copy, Clone, Eq, PartialEq)]
enum LeafPolicy {
    FollowAllowDangling,
    Follow,
    RejectSymlink,
    RejectSymlinkOrNonDir,
}

fn validate_leaf_meta(
    meta: &fs::Metadata,
    display_path: &Path,
    leaf_policy: LeafPolicy,
) -> Result<(), MigrationError> {
    if meta.file_type().is_symlink()
        && matches!(
            leaf_policy,
            LeafPolicy::RejectSymlink | LeafPolicy::RejectSymlinkOrNonDir
        )
    {
        return Err(MigrationError::Validation(format!(
            "path {} must not be a symlink",
            display_path.display()
        )));
    }
    if !meta.file_type().is_dir() && leaf_policy == LeafPolicy::RejectSymlinkOrNonDir {
        return Err(MigrationError::Validation(format!(
            "path {} must be a directory",
            display_path.display()
        )));
    }
    Ok(())
}

fn normalize_path(path: &Path) -> Result<PathBuf, MigrationError> {
    normalize_path_with_policy(path, LeafPolicy::Follow)
}

fn normalize_path_with_policy(
    path: &Path,
    leaf_policy: LeafPolicy,
) -> Result<PathBuf, MigrationError> {
    use std::collections::VecDeque;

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
    #[cfg(windows)]
    let abs = strip_windows_verbatim_trailing_dot_and_sep(&abs);
    let mut queue: VecDeque<OwnedPathComponent> = OwnedPathComponent::from_path(&abs).into();
    let mut resolved = PathBuf::new();
    let mut hops = 0usize;

    while let Some(component) = queue.pop_front() {
        match component {
            OwnedPathComponent::CurDir => continue,
            OwnedPathComponent::Prefix(prefix) => {
                resolved.push(prefix);
                continue;
            }
            OwnedPathComponent::ParentDir => {
                // Resolve symlinks on the accumulated prefix before popping `..`
                // so `/link/../x` resolves relative to the symlink target.
                resolve_prefix_if_exists(
                    &mut resolved,
                    &mut queue,
                    &mut hops,
                    false,
                    LeafPolicy::Follow,
                )?;
                match fs::metadata(resolved.as_path()) {
                    Ok(meta) if meta.file_type().is_dir() => {}
                    Ok(_) => {
                        return Err(MigrationError::Validation(format!(
                            "parent path component {} must be a directory",
                            resolved.display()
                        )));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        return Err(MigrationError::Validation(format!(
                            "parent path component {} does not exist",
                            resolved.display()
                        )));
                    }
                    Err(source) => {
                        return Err(MigrationError::Io {
                            context: format!("failed to stat parent path {}", resolved.display()),
                            source,
                        });
                    }
                }
                resolved.pop();
                continue;
            }
            OwnedPathComponent::RootDir => {
                resolved.push(std::path::MAIN_SEPARATOR_STR);
            }
            OwnedPathComponent::Normal(part) => {
                resolved.push(part);
            }
        }
        let is_leaf = queue
            .iter()
            .all(|c| matches!(c, OwnedPathComponent::CurDir));
        resolve_prefix_if_exists(&mut resolved, &mut queue, &mut hops, is_leaf, leaf_policy)?;
    }

    if matches!(
        leaf_policy,
        LeafPolicy::RejectSymlink | LeafPolicy::RejectSymlinkOrNonDir
    ) {
        #[cfg(windows)]
        let check_owned = strip_windows_verbatim_trailing_dot_and_sep(&resolved);
        #[cfg(windows)]
        let check_path = check_owned.as_path();
        #[cfg(not(windows))]
        let check_path = resolved.as_path();
        match fs::symlink_metadata(check_path) {
            Ok(meta) => validate_leaf_meta(&meta, path, leaf_policy)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(MigrationError::Io {
                    context: format!("failed to stat path {}", path.display()),
                    source,
                });
            }
        }
    }

    Ok(resolved)
}

fn resolve_prefix_if_exists(
    resolved: &mut PathBuf,
    queue: &mut std::collections::VecDeque<OwnedPathComponent>,
    hops: &mut usize,
    is_leaf: bool,
    leaf_policy: LeafPolicy,
) -> Result<(), MigrationError> {
    #[cfg(windows)]
    let target_owned = strip_windows_verbatim_trailing_dot_and_sep(resolved.as_path());
    #[cfg(windows)]
    let target = target_owned.as_path();
    #[cfg(not(windows))]
    let target = resolved.as_path();
    let meta = match fs::symlink_metadata(target) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(MigrationError::Io {
                context: format!("failed to stat path {}", resolved.display()),
                source,
            });
        }
    };
    if is_leaf {
        validate_leaf_meta(&meta, resolved.as_path(), leaf_policy)?;
    }
    let reject_non_dir_parent =
        !is_leaf && (cfg!(windows) || leaf_policy != LeafPolicy::FollowAllowDangling);
    if !meta.file_type().is_symlink() {
        if reject_non_dir_parent && !meta.file_type().is_dir() {
            return Err(MigrationError::Validation(format!(
                "parent path component {} must be a directory",
                resolved.display()
            )));
        }
        *resolved = fs::canonicalize(target).map_err(|source| MigrationError::Io {
            context: format!("failed to canonicalize path {}", resolved.display()),
            source,
        })?;
        return Ok(());
    }
    match fs::canonicalize(target) {
        Ok(canon) => {
            if reject_non_dir_parent {
                let target_meta = fs::metadata(&canon).map_err(|source| MigrationError::Io {
                    context: format!("failed to stat path {}", canon.display()),
                    source,
                })?;
                if !target_meta.file_type().is_dir() {
                    return Err(MigrationError::Validation(format!(
                        "parent path component {} must be a directory",
                        resolved.display()
                    )));
                }
            }
            *resolved = canon;
            Ok(())
        }
        Err(source) if is_symlink_loop_error(&source) => Err(MigrationError::Validation(format!(
            "symlink cycle detected while resolving path {}",
            resolved.display()
        ))),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            if !(is_leaf && leaf_policy == LeafPolicy::FollowAllowDangling) {
                return Err(MigrationError::Validation(format!(
                    "path {} is a dangling symlink",
                    resolved.display()
                )));
            }
            *hops += 1;
            if *hops > MAX_SYMLINK_HOPS {
                return Err(MigrationError::Validation(format!(
                    "exceeded maximum symlink hops ({MAX_SYMLINK_HOPS}) while resolving path {}",
                    resolved.display()
                )));
            }
            let target = fs::read_link(target).map_err(|link_err| MigrationError::Io {
                context: format!("failed to read symlink target {}", resolved.display()),
                source: link_err,
            })?;
            #[cfg(windows)]
            let target = strip_windows_verbatim_trailing_dot_and_sep(&target);
            if target.is_absolute() {
                resolved.clear();
            } else {
                resolved.pop();
            }
            for comp in OwnedPathComponent::from_path(&target).into_iter().rev() {
                queue.push_front(comp);
            }
            Ok(())
        }
        Err(source) => Err(MigrationError::Io {
            context: format!("failed to canonicalize symlink {}", resolved.display()),
            source,
        }),
    }
}

fn required_journal_path_normalized(canonical_source: &Path) -> Result<PathBuf, MigrationError> {
    migration_cutover_journal_path(canonical_source).ok_or_else(|| {
        MigrationError::Validation(format!(
            "source dir {} must have a final path component",
            canonical_source.display()
        ))
    })
}

fn acquire_migration_lock_normalized(
    canonical_source: &Path,
    exclusive: bool,
) -> Result<File, MigrationError> {
    let lock_path = migration_lock_path(canonical_source).ok_or_else(|| {
        MigrationError::Validation(format!(
            "source dir {} must have a final path component",
            canonical_source.display()
        ))
    })?;
    let file = open_regular_file_rw_create_nofollow(&lock_path, "migration lock")
        .map_err(lmdb_err_to_migration_err)?;
    let lock_res = if exclusive {
        file.try_lock()
    } else {
        file.try_lock_shared()
    };
    match lock_res {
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
    target_map_size: Option<usize>,
    required_named_dbs: u32,
) -> Result<(Env<WithoutTls>, OpenEnvHandle), MigrationError> {
    let map_size = match target_map_size {
        Some(sz) => sz,
        None => source_env.info().map_size.max(64 * 1024),
    };
    let max_readers = source_env.max_readers().max(1);
    let max_user_dbs = DEFAULT_LMDB_MAX_DBS.max(required_named_dbs);
    open_shadow_env_guarded(shadow_dir, map_size, max_user_dbs, max_readers)
        .map_err(lmdb_err_to_migration_err)
}

fn open_recovery_env(dir: &Path) -> Result<(Env<WithoutTls>, OpenEnvHandle), MigrationError> {
    open_recovery_env_guarded(dir, DEFAULT_LMDB_MAX_DBS).map_err(lmdb_err_to_migration_err)
}

fn close_recovery_env(env: Env<WithoutTls>, _guard: OpenEnvHandle) {
    env.prepare_for_closing().wait();
}

fn with_audit_db_write<F>(
    env: &Env<WithoutTls>,
    op_label: &'static str,
    f: F,
) -> Result<(), MigrationError>
where
    F: FnOnce(Database<Bytes, Bytes>, &mut heed::RwTxn<'_>) -> Result<(), MigrationError>,
{
    let mut wtxn = env.write_txn().map_err(heed_err(|| {
        format!("failed to open {op_label} write transaction")
    }))?;
    let audit_db: Database<Bytes, Bytes> = env
        .create_database(&mut wtxn, Some(AUDIT_DB_NAME))
        .map_err(heed_err(|| {
            format!("failed to open migration audit database for {op_label}")
        }))?;
    f(audit_db, &mut wtxn)?;
    wtxn.commit()
        .map_err(heed_err(|| format!("failed to commit {op_label}")))
}

fn write_audit_record(
    env: &Env<WithoutTls>,
    manifest: &MigrationManifest,
) -> Result<(), MigrationError> {
    let hash_hex = manifest.manifest_hash_hex();
    with_audit_db_write(env, "migration audit record", |audit_db, wtxn| {
        audit_db
            .put(wtxn, AUDIT_KEY, hash_hex.as_bytes())
            .map_err(heed_err(|| "failed to write migration audit record"))
    })
}

fn clear_checkpoint(env: &Env<WithoutTls>) -> Result<(), MigrationError> {
    with_audit_db_write(env, "checkpoint removal", |audit_db, wtxn| {
        audit_db
            .delete(wtxn, CHECKPOINT_KEY)
            .map(|_| ())
            .map_err(heed_err(|| "failed to clear migration checkpoint"))
    })
}

fn verify_audit_record_in_txn(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    manifest: &MigrationManifest,
    require_no_checkpoint: bool,
) -> Result<(), MigrationError> {
    let audit_db: Database<Bytes, Bytes> = env
        .open_database(rtxn, Some(AUDIT_DB_NAME))
        .map_err(heed_err(|| "failed to open migration audit database"))?
        .ok_or_else(|| {
            MigrationError::Validation("migration audit database is missing".to_string())
        })?;
    let raw = audit_db
        .get(rtxn, AUDIT_KEY)
        .map_err(heed_err(|| "failed to read migration audit record"))?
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
    if require_no_checkpoint
        && audit_db
            .get(rtxn, CHECKPOINT_KEY)
            .map_err(heed_err(|| "failed to check migration checkpoint absence"))?
            .is_some()
    {
        return Err(MigrationError::Validation(
            "migration checkpoint is still present in verified env".to_string(),
        ));
    }
    Ok(())
}

struct VerifiedEnvIntegrity {
    db_id: u32,
    records_out: u64,
    series_counts: Vec<(u64, u64)>,
}

/// Shared integrity verifier for both shadow validation (before promotion) and
/// post-promotion artifact verification.
fn verify_env_integrity_in_txn(
    env: &Env<WithoutTls>,
    rtxn: &RoTxn<'_>,
    manifest: &MigrationManifest,
    require_no_checkpoint: bool,
    decode_codec: Option<&dyn Codec>,
    label: &str,
    actual_label: &str,
) -> Result<VerifiedEnvIntegrity, MigrationError> {
    verify_audit_record_in_txn(env, rtxn, manifest, require_no_checkpoint)?;
    let meta = verify_schema_meta_in_txn(env, rtxn, manifest)?;
    let (s2i, i2s) = load_verified_series_dictionary(env, rtxn, meta.db_id)
        .map_err(lmdb_err_to_migration_err)?;
    let db = open_payload_db(env, rtxn, manifest.database_name.as_str())?;
    let stat_entries = db_entry_count(rtxn, db, "failed to stat payload database")?;

    let mut records_out = 0_u64;
    let mut series_counts = Vec::with_capacity(manifest.output_series_keys.len());
    let mut seen_output_keys = BTreeSet::new();
    for series_key in &manifest.output_series_keys {
        if !seen_output_keys.insert(series_key.as_str()) {
            return Err(MigrationError::Validation(format!(
                "{label} contains duplicate output_series_key {series_key}"
            )));
        }
        let &series_id = s2i.get(series_key).ok_or_else(|| {
            MigrationError::Validation(format!(
                "{actual_label} output series_key {series_key} missing from s2i dictionary"
            ))
        })?;
        let (min_key, max_key) = series_id_bounds(series_id, 0, u64::MAX);
        let range = (
            Bound::Included(min_key.as_slice()),
            Bound::Included(max_key.as_slice()),
        );
        let mut count = 0_u64;
        let iter = db.range(rtxn, &range).map_err(heed_err(|| {
            if decode_codec.is_some() {
                format!("failed to validate {actual_label} series {series_key}")
            } else {
                format!("failed to count series {series_key}")
            }
        }))?;
        for row in iter {
            let (key, raw) = row.map_err(heed_err(|| {
                if decode_codec.is_some() {
                    format!("failed reading {actual_label} row for series {series_key}")
                } else {
                    format!("failed reading count row for series {series_key}")
                }
            }))?;
            let timestamp =
                decode_sample_key_for_series(key, series_id).map_err(lmdb_err_to_migration_err)?;
            if let Some(codec) = decode_codec {
                codec
                    .decode(
                        raw,
                        CodecAad {
                            series_key: series_key.as_str(),
                            timestamp,
                            sub_db_name: Some(manifest.database_name.as_str()),
                            schema_epoch: manifest.target_epoch,
                        },
                    )
                    .map_err(|source| MigrationError::Codec {
                        context: format!(
                            "{actual_label} validation decode failed for series_key={series_key} ts={timestamp}"
                        ),
                        source,
                    })?;
            }
            count = count.checked_add(1).ok_or_else(|| {
                MigrationError::Validation(format!("{actual_label} series count overflow"))
            })?;
        }
        if count > 0 {
            series_counts.push((series_id, count));
            records_out = records_out
                .checked_add(count)
                .ok_or_else(|| MigrationError::Validation("record count overflow".to_string()))?;
        }
    }

    if stat_entries != records_out {
        verify_all_keys_in_txn(rtxn, db, &i2s)?;
        return Err(MigrationError::Validation(format!(
            "{label} total records_out mismatch: visited={records_out} across output_series_keys, {actual_label}_entries={stat_entries} (manifest={})",
            manifest.records_out
        )));
    }
    if stat_entries != manifest.records_out {
        return Err(MigrationError::Validation(format!(
            "{label} total records_out mismatch: manifest={}, {actual_label}={stat_entries}",
            manifest.records_out
        )));
    }
    if records_out != manifest.records_out {
        return Err(MigrationError::Validation(format!(
            "{label} records_out mismatch: manifest={}, {actual_label}={records_out}",
            manifest.records_out
        )));
    }
    Ok(VerifiedEnvIntegrity {
        db_id: meta.db_id,
        records_out,
        series_counts,
    })
}

fn validate_shadow_payloads(
    env: &Env<WithoutTls>,
    manifest: &MigrationManifest,
    codec_out: &dyn Codec,
    manifest_auth: &dyn ManifestAuthenticator,
) -> Result<(u32, Vec<(u64, u64)>), MigrationError> {
    manifest.verify(codec_out.key_fingerprint(), manifest_auth)?;
    let rtxn = env.read_txn().map_err(heed_err(
        || "failed to open shadow validation read transaction",
    ))?;
    let integrity = verify_env_integrity_in_txn(
        env,
        &rtxn,
        manifest,
        false,
        Some(codec_out),
        "shadow",
        "shadow",
    )?;
    Ok((integrity.db_id, integrity.series_counts))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CutoverJournal {
    source_dir: PathBuf,
    shadow_dir: PathBuf,
    backup_dir: PathBuf,
    prev_dir: Option<PathBuf>,
    manifest_hash: [u8; 32],
}

fn format_cutover_journal(journal: &CutoverJournal) -> Result<String, MigrationError> {
    let prev = match journal.prev_dir.as_ref() {
        Some(p) => escape_path_value(p)?,
        None => String::new(),
    };
    Ok(format!(
        "version={CUTOVER_JOURNAL_VERSION}\nsource_dir={}\nshadow_dir={}\nbackup_dir={}\nprev_dir={prev}\nmanifest_hash={}\n",
        escape_path_value(&journal.source_dir)?,
        escape_path_value(&journal.shadow_dir)?,
        escape_path_value(&journal.backup_dir)?,
        hex_lower(&journal.manifest_hash),
    ))
}

fn parse_cutover_journal(input: &str) -> Result<CutoverJournal, MigrationError> {
    let label = "cutover journal";
    let fields = parse_kv_lines(input, label)?;
    reject_unknown_fields(&fields, KNOWN_JOURNAL_FIELDS, label)?;
    let version = parse_field::<u32>(&fields, "version", label)?;
    if version != CUTOVER_JOURNAL_VERSION {
        return Err(MigrationError::Validation(format!(
            "unsupported cutover journal version {version}"
        )));
    }
    let source_dir = unescape_path_value(required_field(&fields, "source_dir", label)?)?;
    let shadow_dir = unescape_path_value(required_field(&fields, "shadow_dir", label)?)?;
    let backup_dir = unescape_path_value(required_field(&fields, "backup_dir", label)?)?;
    let prev_raw = required_field(&fields, "prev_dir", label)?;
    let prev_dir = if prev_raw.is_empty() {
        None
    } else {
        Some(unescape_path_value(prev_raw)?)
    };
    let manifest_hash = parse_hex_32(required_field(&fields, "manifest_hash", label)?)?;
    Ok(CutoverJournal {
        source_dir,
        shadow_dir,
        backup_dir,
        prev_dir,
        manifest_hash,
    })
}

fn distinct_parent_dirs(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
) -> Result<Vec<PathBuf>, MigrationError> {
    let mut set = BTreeSet::new();
    set.insert(parent_dir_or_dot(source_dir)?.to_path_buf());
    set.insert(parent_dir_or_dot(shadow_dir)?.to_path_buf());
    set.insert(parent_dir_or_dot(backup_dir)?.to_path_buf());
    Ok(set.into_iter().collect())
}

fn fsync_all_dirs(dirs: &[PathBuf]) -> Result<(), MigrationError> {
    for dir in dirs {
        fsync_dir(dir)?;
    }
    Ok(())
}

fn cleanup_prev_and_journal(
    prev_dir: Option<&Path>,
    backup_parent: &Path,
    journal_path: &Path,
    source_parent: &Path,
    distinct_parents: &[PathBuf],
) -> Result<(), MigrationError> {
    fsync_all_dirs(distinct_parents)?;
    if let Some(prev) = prev_dir {
        #[cfg(windows)]
        let prev_owned = strip_windows_verbatim_trailing_dot_and_sep(prev);
        #[cfg(windows)]
        let prev_target = prev_owned.as_path();
        #[cfg(not(windows))]
        let prev_target = prev.components().as_path();
        match fs::symlink_metadata(prev_target) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(MigrationError::Validation(format!(
                    "previous backup dir {} must not be a symlink",
                    prev.display()
                )));
            }
            Ok(meta) if meta.file_type().is_dir() => {
                fs::remove_dir_all(prev).map_err(io_err(|| {
                    format!("failed to remove previous backup {}", prev.display())
                }))?;
                fsync_dir(backup_parent)?;
            }
            Ok(_) => {
                fs::remove_file(prev).map_err(io_err(|| {
                    format!("failed to remove previous backup {}", prev.display())
                }))?;
                fsync_dir(backup_parent)?;
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(MigrationError::Io {
                    context: format!("failed to stat previous backup dir {}", prev.display()),
                    source,
                });
            }
        }
    }
    remove_file_if_exists(journal_path, "cutover journal")?;
    fsync_dir(source_parent)?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PromoteStage {
    /// `backup_dir` was moved to `prev_dir` (when `prev_dir` is `Some`); `source_dir` is untouched.
    BackupStaged,
    /// `source_dir` was moved to `backup_dir` after staging; `shadow_dir` is untouched.
    SourceMovedToBackup,
}

struct PromoteContext<'a> {
    source_dir: &'a Path,
    backup_dir: &'a Path,
    prev_dir: Option<&'a Path>,
    journal_path: &'a Path,
    source_parent: &'a Path,
    distinct_parents: &'a [PathBuf],
}

fn rollback_promote(
    ctx: &PromoteContext<'_>,
    stage: PromoteStage,
    primary_err: MigrationError,
) -> MigrationError {
    let mut notes = Vec::new();
    let mut source_restored = stage != PromoteStage::SourceMovedToBackup;
    if stage == PromoteStage::SourceMovedToBackup {
        if let Err(rb_err) = fs::rename(ctx.backup_dir, ctx.source_dir) {
            notes.push(format!(
                "rollback {} -> {} failed: {rb_err}",
                ctx.backup_dir.display(),
                ctx.source_dir.display()
            ));
        } else {
            source_restored = true;
        }
    }
    if source_restored
        && let Some(prev) = ctx.prev_dir
        && let Err(rb_err) = fs::rename(prev, ctx.backup_dir)
    {
        notes.push(format!(
            "rollback {} -> {} failed: {rb_err}",
            prev.display(),
            ctx.backup_dir.display()
        ));
    }
    // Always fsync all distinct parent dirs whenever a rollback rename ran
    // before removing the cutover journal.
    if (stage == PromoteStage::SourceMovedToBackup || ctx.prev_dir.is_some())
        && let Err(f_err) = fsync_all_dirs(ctx.distinct_parents)
    {
        notes.push(format!("directory fsync during rollback failed: {f_err}"));
    }
    if notes.is_empty() {
        if let Err(j_err) = remove_file_if_exists(ctx.journal_path, "cutover journal") {
            notes.push(format!("journal cleanup failed: {j_err}"));
        } else if let Err(f_err) = fsync_dir(ctx.source_parent) {
            notes.push(format!("source parent fsync failed: {f_err}"));
        }
    }
    if notes.is_empty() {
        primary_err
    } else {
        MigrationError::Validation(format!("{primary_err}; {}", notes.join("; ")))
    }
}

fn atomic_promote(
    source_dir: &Path,
    shadow_dir: &Path,
    backup_dir: &Path,
    manifest_hash: [u8; 32],
) -> Result<(), MigrationError> {
    let source_norm = normalize_path(source_dir)?;
    let shadow_norm = normalize_path_with_policy(shadow_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    let backup_norm = normalize_path_with_policy(backup_dir, LeafPolicy::RejectSymlinkOrNonDir)?;
    validate_distinct_non_overlapping_normalized(&source_norm, &shadow_norm, &backup_norm)?;
    let source_parent = parent_dir_or_dot(&source_norm)?;
    let backup_parent = parent_dir_or_dot(&backup_norm)?;
    let distinct_parents = distinct_parent_dirs(&source_norm, &shadow_norm, &backup_norm)?;
    let journal_path = required_journal_path_normalized(&source_norm)?;

    let backup_prev = if path_exists(&backup_norm, "backup dir")? {
        Some(sibling_staging_path(&backup_norm, "prev")?)
    } else {
        None
    };

    // Write and fsync the cutover journal BEFORE any directory renames so a crash
    // after `backup_dir -> prev_dir` is always recoverable.
    let journal = CutoverJournal {
        source_dir: source_norm.clone(),
        shadow_dir: shadow_norm.clone(),
        backup_dir: backup_norm.clone(),
        prev_dir: backup_prev.clone(),
        manifest_hash,
    };
    let journal_text = format_cutover_journal(&journal)?;
    if let Err(err) = write_atomic(&journal_path, journal_text.as_bytes()) {
        let _ = remove_file_if_exists(&journal_path, "cutover journal");
        let _ = fsync_dir(source_parent);
        return Err(err);
    }

    let ctx = PromoteContext {
        source_dir: &source_norm,
        backup_dir: &backup_norm,
        prev_dir: backup_prev.as_deref(),
        journal_path: &journal_path,
        source_parent,
        distinct_parents: &distinct_parents,
    };

    if let Some(prev_path) = &backup_prev {
        if let Err(source) = fs::rename(&backup_norm, prev_path) {
            let context = format!(
                "failed to stage existing backup {} to {}",
                backup_norm.display(),
                prev_path.display()
            );
            let _ = remove_file_if_exists(&journal_path, "cutover journal");
            let _ = fsync_dir(source_parent);
            return Err(MigrationError::Io { context, source });
        }
        if let Err(err) = fsync_dir(backup_parent) {
            return Err(rollback_promote(&ctx, PromoteStage::BackupStaged, err));
        }
    }

    if let Err(source) = fs::rename(&source_norm, &backup_norm) {
        let context = format!(
            "failed to rename source {} to backup {}",
            source_norm.display(),
            backup_norm.display()
        );
        return Err(rollback_promote(
            &ctx,
            PromoteStage::BackupStaged,
            MigrationError::Io { context, source },
        ));
    }

    if let Err(source) = fs::rename(&shadow_norm, &source_norm) {
        let context = format!(
            "failed to rename shadow {} to source {}",
            shadow_norm.display(),
            source_norm.display()
        );
        return Err(rollback_promote(
            &ctx,
            PromoteStage::SourceMovedToBackup,
            MigrationError::Io { context, source },
        ));
    }

    cleanup_prev_and_journal(
        backup_prev.as_deref(),
        backup_parent,
        &journal_path,
        source_parent,
        &distinct_parents,
    )
}

fn sibling_staging_path(target: &Path, label: &str) -> Result<PathBuf, MigrationError> {
    let file_name = target.file_name().ok_or_else(|| {
        MigrationError::Validation(format!(
            "path {} has no final path component",
            target.display()
        ))
    })?;
    let bounded = bounded_meta_basename(file_name);
    let pid = std::process::id();
    for _ in 0..16 {
        let nonce = STAGING_NONCE.fetch_add(1, Ordering::Relaxed);
        let mut candidate_name = std::ffi::OsString::from(".");
        candidate_name.push(&bounded);
        candidate_name.push(format!(".{label}.{pid}.{nonce}"));
        let candidate = target.with_file_name(candidate_name);
        if !path_exists(&candidate, "staging candidate")? {
            return Ok(candidate);
        }
    }
    Err(MigrationError::Validation(format!(
        "exhausted staging path attempts for {}",
        target.display()
    )))
}

fn create_unique_staging_dir(target: &Path, label: &str) -> Result<PathBuf, MigrationError> {
    let parent = parent_dir_or_dot(target)?;
    fs::create_dir_all(parent).map_err(io_err(|| {
        format!("failed to create staging parent dir {}", parent.display())
    }))?;
    for _ in 0..16 {
        let candidate = sibling_staging_path(target, label)?;
        match fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(MigrationError::Io {
                    context: format!("failed to create staging dir {}", candidate.display()),
                    source,
                });
            }
        }
    }
    Err(MigrationError::Validation(format!(
        "exhausted staging directory creation attempts for {}",
        target.display()
    )))
}

fn write_manifest_files_to_shadow(
    source_dir: &Path,
    shadow_dir: &Path,
    manifest: &MigrationManifest,
) -> Result<(), MigrationError> {
    let body = manifest_text(manifest)?;
    write_manifest_bytes_to_shadow(
        source_dir,
        shadow_dir,
        body.as_bytes(),
        MAX_CONTROL_FILE_BYTES as usize,
    )
}

fn write_manifest_bytes_to_shadow(
    source_dir: &Path,
    shadow_dir: &Path,
    body: &[u8],
    max_bytes: usize,
) -> Result<(), MigrationError> {
    if body.len() > max_bytes || body.len().saturating_add(MANIFEST_HISTORY_SEP.len()) > max_bytes {
        return Err(MigrationError::Validation(format!(
            "migration manifest exceeds maximum control file size ({} + {} > {max_bytes} bytes)",
            body.len(),
            MANIFEST_HISTORY_SEP.len()
        )));
    }
    write_atomic(&shadow_dir.join(MANIFEST_FILE), body)?;

    let source_history_path = source_dir.join(MANIFEST_HISTORY_FILE);
    let existing_history = read_bounded_manifest_history(&source_history_path)?;
    let max_kept = max_bytes - body.len() - MANIFEST_HISTORY_SEP.len();
    let start = trim_history_tail_offset(&existing_history, max_kept);
    let kept = &existing_history[start..];
    let mut history_bytes =
        Vec::with_capacity(kept.len() + body.len() + MANIFEST_HISTORY_SEP.len());
    history_bytes.extend_from_slice(kept);
    history_bytes.extend_from_slice(body);
    history_bytes.extend_from_slice(MANIFEST_HISTORY_SEP);
    write_atomic(&shadow_dir.join(MANIFEST_HISTORY_FILE), &history_bytes)
}

fn open_bounded_regular_file(
    path: &Path,
    label: &str,
    allow_missing: bool,
) -> Result<Option<(File, u64)>, MigrationError> {
    open_regular_file_nofollow(path, label, allow_missing).map_err(lmdb_err_to_migration_err)
}

fn read_bounded_manifest_history(path: &Path) -> Result<Vec<u8>, MigrationError> {
    use std::io::{Seek, SeekFrom};

    let Some((mut file, len)) = open_bounded_regular_file(path, "existing manifest history", true)?
    else {
        return Ok(Vec::new());
    };
    if len <= MAX_CONTROL_FILE_BYTES {
        let mut buf = Vec::with_capacity(len as usize);
        file.take(MAX_CONTROL_FILE_BYTES.saturating_add(1))
            .read_to_end(&mut buf)
            .map_err(io_err(|| {
                format!(
                    "failed to read existing manifest history {}",
                    path.display()
                )
            }))?;
        return if buf.len() as u64 <= MAX_CONTROL_FILE_BYTES {
            Ok(buf)
        } else {
            Ok(trim_history_tail(&buf))
        };
    }
    let retain = (MAX_CONTROL_FILE_BYTES / 2) as usize;
    let start = len.saturating_sub(retain as u64);
    file.seek(SeekFrom::Start(start)).map_err(io_err(|| {
        format!(
            "failed to seek existing manifest history {}",
            path.display()
        )
    }))?;
    let mut buf = Vec::with_capacity(retain);
    file.take(retain as u64)
        .read_to_end(&mut buf)
        .map_err(io_err(|| {
            format!("failed to read tail of manifest history {}", path.display())
        }))?;
    Ok(trim_history_tail(&buf))
}

fn trim_history_tail_offset(buf: &[u8], max_kept: usize) -> usize {
    let mut start = 0usize;
    while buf.len() - start > max_kept {
        if let Some(rel) = buf[start..]
            .windows(MANIFEST_HISTORY_SEP.len())
            .position(|w| w == MANIFEST_HISTORY_SEP)
        {
            start += rel + MANIFEST_HISTORY_SEP.len();
        } else {
            return buf.len();
        }
    }
    start
}

fn trim_history_tail(buf: &[u8]) -> Vec<u8> {
    let start = trim_history_tail_offset(buf, buf.len().saturating_sub(1));
    buf[start..].to_vec()
}

fn manifest_hash(manifest: &MigrationManifest) -> Result<[u8; 32], MigrationError> {
    let text = manifest_text_with(manifest, &[0; 32], &[])?;
    Ok(*blake3::hash(text.as_bytes()).as_bytes())
}

fn manifest_text(manifest: &MigrationManifest) -> Result<String, MigrationError> {
    manifest_text_with(manifest, &manifest.manifest_hash, &manifest.auth_tag.0)
}

fn manifest_text_with(
    manifest: &MigrationManifest,
    hash_bytes: &[u8; 32],
    auth_tag: &[u8],
) -> Result<String, MigrationError> {
    Ok(format!(
        "source_epoch={}\ntarget_epoch={}\nsource_path={}\ndatabase_name={}\nseries_keys={}\noutput_series_keys={}\nrecords_in={}\nrecords_out={}\nlossy={}\nsource_fingerprint={}\ncodec_in_fingerprint={}\ncodec_out_fingerprint={}\nmanifest_hash={}\nauth_tag={}\n",
        manifest.source_epoch,
        manifest.target_epoch,
        escape_path_value(&manifest.source_path)?,
        escape_manifest_value(&manifest.database_name),
        encode_key_list(&manifest.series_keys),
        encode_key_list(&manifest.output_series_keys),
        manifest.records_in,
        manifest.records_out,
        manifest.lossy,
        hex_lower(&manifest.source_fingerprint),
        hex_lower(&manifest.codec_in_fingerprint),
        hex_lower(&manifest.codec_out_fingerprint),
        hex_lower(hash_bytes),
        hex_lower(auth_tag),
    ))
}

fn reject_unknown_fields(
    fields: &BTreeMap<&str, &str>,
    allowed: &[&str],
    label: &str,
) -> Result<(), MigrationError> {
    for key in fields.keys() {
        if !allowed.contains(key) {
            return Err(MigrationError::Validation(format!(
                "unknown {label} field {key}"
            )));
        }
    }
    Ok(())
}

fn parse_kv_lines<'a>(
    input: &'a str,
    label: &str,
) -> Result<BTreeMap<&'a str, &'a str>, MigrationError> {
    let mut fields = BTreeMap::new();
    for line in input.lines() {
        if line.is_empty() {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .ok_or_else(|| MigrationError::Validation(format!("malformed {label} line: {line}")))?;
        if fields.insert(key, value).is_some() {
            return Err(MigrationError::Validation(format!(
                "duplicate {label} field {key}"
            )));
        }
    }
    Ok(fields)
}

fn parse_manifest(input: &str) -> Result<MigrationManifest, MigrationError> {
    let label = "migration manifest";
    let fields = parse_kv_lines(input, label)?;
    reject_unknown_fields(&fields, KNOWN_MANIFEST_FIELDS, label)?;
    let series_keys = decode_key_list(required_field(&fields, "series_keys", label)?)?;
    let output_series_keys =
        decode_key_list(required_field(&fields, "output_series_keys", label)?)?;
    Ok(MigrationManifest {
        source_epoch: parse_field::<u32>(&fields, "source_epoch", label)?,
        target_epoch: parse_field::<u32>(&fields, "target_epoch", label)?,
        source_path: unescape_path_value(required_field(&fields, "source_path", label)?)?,
        database_name: unescape_manifest_value(required_field(&fields, "database_name", label)?)?,
        series_keys,
        output_series_keys,
        records_in: parse_field::<u64>(&fields, "records_in", label)?,
        records_out: parse_field::<u64>(&fields, "records_out", label)?,
        lossy: parse_bool_field(&fields, "lossy", label)?,
        source_fingerprint: parse_hex_32(required_field(&fields, "source_fingerprint", label)?)?,
        codec_in_fingerprint: parse_hex_32(required_field(
            &fields,
            "codec_in_fingerprint",
            label,
        )?)?,
        codec_out_fingerprint: parse_hex_32(required_field(
            &fields,
            "codec_out_fingerprint",
            label,
        )?)?,
        manifest_hash: parse_hex_32(required_field(&fields, "manifest_hash", label)?)?,
        auth_tag: ManifestAuthTag(parse_hex(required_field(&fields, "auth_tag", label)?)?),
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
    String::from_utf8(out).unwrap_or_else(|_| unreachable!("escaped manifest value is valid utf8"))
}

#[cfg(unix)]
fn escape_path_value(path: &Path) -> Result<String, MigrationError> {
    use std::fmt::Write as _;
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    let mut out = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        out.push_str(&escape_manifest_value(chunk.valid()));
        for &b in chunk.invalid() {
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    Ok(out)
}

#[cfg(not(unix))]
fn escape_path_value(path: &Path) -> Result<String, MigrationError> {
    let s = path.to_str().ok_or_else(|| {
        MigrationError::Validation(format!(
            "path {} is not valid utf8 on this platform",
            path.display()
        ))
    })?;
    Ok(escape_manifest_value(s))
}

fn unescape_bytes_raw(input: &str) -> Result<Vec<u8>, MigrationError> {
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
            let hi = hex_nibble(bytes[idx + 1]).map_err(|_| {
                MigrationError::Validation(
                    "invalid hex percent-escape in migration manifest".to_string(),
                )
            })?;
            let lo = hex_nibble(bytes[idx + 2]).map_err(|_| {
                MigrationError::Validation(
                    "invalid hex percent-escape in migration manifest".to_string(),
                )
            })?;
            out.push((hi << 4) | lo);
            idx += 3;
        } else {
            out.push(bytes[idx]);
            idx += 1;
        }
    }
    Ok(out)
}

fn unescape_manifest_value(input: &str) -> Result<String, MigrationError> {
    String::from_utf8(unescape_bytes_raw(input)?).map_err(|err| {
        MigrationError::Validation(format!(
            "unescaped migration manifest value is not valid utf8: {err}"
        ))
    })
}

#[cfg(unix)]
fn unescape_path_value(raw: &str) -> Result<PathBuf, MigrationError> {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    Ok(PathBuf::from(OsString::from_vec(unescape_bytes_raw(raw)?)))
}

#[cfg(not(unix))]
fn unescape_path_value(raw: &str) -> Result<PathBuf, MigrationError> {
    Ok(PathBuf::from(unescape_manifest_value(raw)?))
}

fn encode_key_list<S: AsRef<str>>(keys: &[S]) -> String {
    let mut out = format!("{}=", keys.len());
    for (idx, key) in keys.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&escape_manifest_value(key.as_ref()));
    }
    out
}

fn decode_key_list(raw: &str) -> Result<Vec<String>, MigrationError> {
    let Some((count_str, rest)) = raw.split_once('=') else {
        return Err(MigrationError::Validation(
            "manifest key list missing required <count>= prefix".to_string(),
        ));
    };
    if count_str.is_empty() || !count_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(MigrationError::Validation(format!(
            "invalid manifest key list count: {count_str}"
        )));
    }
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
    if rest.is_empty() {
        return Err(MigrationError::Validation(format!(
            "manifest key list count mismatch: declared {count}, found 0"
        )));
    }
    let cap = count
        .min(rest.len() / 2 + 1)
        .min(MAX_INITIAL_KEY_LIST_CAPACITY);
    let mut out = Vec::with_capacity(cap);
    for item in rest.split(',') {
        out.push(unescape_manifest_value(item)?);
    }
    if out.len() != count {
        return Err(MigrationError::Validation(format!(
            "manifest key list count mismatch: declared {count}, found {}",
            out.len()
        )));
    }
    Ok(out)
}

fn required_field<'a>(
    fields: &'a BTreeMap<&str, &str>,
    field: &str,
    label: &str,
) -> Result<&'a str, MigrationError> {
    fields
        .get(field)
        .copied()
        .ok_or_else(|| MigrationError::Validation(format!("{label} missing field {field}")))
}

fn parse_field<T>(
    fields: &BTreeMap<&str, &str>,
    field: &str,
    label: &str,
) -> Result<T, MigrationError>
where
    T: FromStr,
    T::Err: std::fmt::Display,
{
    required_field(fields, field, label)?
        .parse::<T>()
        .map_err(|err| MigrationError::Validation(format!("invalid {label} {field}: {err}")))
}

fn parse_bool_field(
    fields: &BTreeMap<&str, &str>,
    field: &str,
    label: &str,
) -> Result<bool, MigrationError> {
    match required_field(fields, field, label)? {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(MigrationError::Validation(format!(
            "invalid {label} {field}: expected true or false, got {other}"
        ))),
    }
}

fn hex_nibble(byte: u8) -> Result<u8, MigrationError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(MigrationError::Validation(format!(
            "invalid hex byte 0x{byte:02x}"
        ))),
    }
}

fn parse_hex_32(raw: &str) -> Result<[u8; 32], MigrationError> {
    let bytes = parse_hex(raw)?;
    bytes.try_into().map_err(|vec: Vec<u8>| {
        MigrationError::Validation(format!(
            "expected 32-byte hex field, got {} hex chars",
            vec.len() * 2
        ))
    })
}

fn parse_hex(raw: &str) -> Result<Vec<u8>, MigrationError> {
    let bytes = raw.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(MigrationError::Validation(format!(
            "expected even-length hex field, got {} bytes",
            bytes.len()
        )));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for idx in 0..bytes.len() / 2 {
        let offset = idx * 2;
        let hi = hex_nibble(bytes[offset])
            .map_err(|_| MigrationError::Validation(format!("invalid hex field at byte {idx}")))?;
        let lo = hex_nibble(bytes[offset + 1])
            .map_err(|_| MigrationError::Validation(format!("invalid hex field at byte {idx}")))?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn canonical_series_keys<'a>(series_keys: &'a [&'a str]) -> Vec<&'a str> {
    series_keys
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

fn plan_digest(plan: &[MigrationStep]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(PLAN_DIGEST_DOMAIN);
    hasher.update(&(plan.len() as u64).to_be_bytes());
    for step in plan {
        hasher.update(&step.from.to_le_bytes());
        hasher.update(&step.to.to_le_bytes());
        hasher.update(&[u8::from(step.lossy)]);
        update_len_prefixed(&mut hasher, step.type_name.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

fn path_exists(path: &Path, label: &str) -> Result<bool, MigrationError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(MigrationError::Io {
            context: format!("failed to stat {label} {}", path.display()),
            source,
        }),
    }
}

fn parent_dir_or_dot(path: &Path) -> Result<&Path, MigrationError> {
    crate::parent_dir_or_dot(path).map_err(lmdb_err_to_migration_err)
}

fn read_bounded_utf8_file(path: &Path, label: &str) -> Result<String, MigrationError> {
    read_bounded_utf8_file_opt(path, label, false)
        .map(|opt| opt.unwrap_or_else(|| unreachable!("allow_missing=false always returns Some")))
}

fn read_bounded_utf8_file_opt(
    path: &Path,
    label: &str,
    allow_missing: bool,
) -> Result<Option<String>, MigrationError> {
    let Some((file, len)) = open_bounded_regular_file(path, label, allow_missing)? else {
        return Ok(None);
    };
    if len > MAX_CONTROL_FILE_BYTES {
        return Err(MigrationError::Validation(format!(
            "{label} {} exceeds maximum size ({len} > {MAX_CONTROL_FILE_BYTES} bytes)",
            path.display()
        )));
    }
    let mut out = String::with_capacity(len as usize);
    file.take(MAX_CONTROL_FILE_BYTES.saturating_add(1))
        .read_to_string(&mut out)
        .map_err(io_err(|| {
            format!("failed to read {label} {}", path.display())
        }))?;
    if out.len() as u64 > MAX_CONTROL_FILE_BYTES {
        return Err(MigrationError::Validation(format!(
            "{label} {} exceeds maximum size (>{MAX_CONTROL_FILE_BYTES} bytes)",
            path.display()
        )));
    }
    Ok(Some(out))
}

fn remove_file_if_exists(path: &Path, label: &str) -> Result<(), MigrationError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(MigrationError::Io {
            context: format!("failed to remove {label} {}", path.display()),
            source,
        }),
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> Result<(), MigrationError> {
    write_file_atomically(path, "migration artifact", |tmp_path, file| {
        file.write_all(bytes).map_err(|source| LmdbError::Io {
            context: format!("failed to write temp file {}", tmp_path.display()),
            source,
        })
    })
    .map_err(lmdb_err_to_migration_err)
}

fn fsync_dir(path: &Path) -> Result<(), MigrationError> {
    fsync_dir_io(path).map_err(io_err(|| format!("failed to fsync dir {}", path.display())))
}

#[allow(clippy::too_many_arguments)]
fn sentinel_contents(
    source_epoch: SchemaEpoch,
    target_epoch: SchemaEpoch,
    database_name: &str,
    source_fingerprint: [u8; 32],
    codec_in_fingerprint: [u8; 32],
    codec_out_fingerprint: [u8; 32],
    series_keys: &[&str],
    allow_lossy: bool,
    plan_digest: [u8; 32],
) -> String {
    format!(
        "version={SENTINEL_VERSION}\nsource_epoch={source_epoch}\ntarget_epoch={target_epoch}\ndatabase_name={}\nsource_fingerprint={}\ncodec_in_fingerprint={}\ncodec_out_fingerprint={}\nseries_keys={}\nallow_lossy={allow_lossy}\nplan_digest={}\n",
        escape_manifest_value(database_name),
        hex_lower(&source_fingerprint),
        hex_lower(&codec_in_fingerprint),
        hex_lower(&codec_out_fingerprint),
        encode_key_list(series_keys),
        hex_lower(&plan_digest),
    )
}

fn heed_err<F, S>(context: F) -> impl FnOnce(heed::Error) -> MigrationError
where
    F: FnOnce() -> S,
    S: Into<String>,
{
    move |source| MigrationError::Heed {
        context: context().into(),
        source,
    }
}

fn io_err<F, S>(context: F) -> impl FnOnce(std::io::Error) -> MigrationError
where
    F: FnOnce() -> S,
    S: Into<String>,
{
    move |source| MigrationError::Io {
        context: context().into(),
        source,
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn non_utf8_unix_paths_roundtrip_losslessly_in_journal_and_manifest() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let source_dir = PathBuf::from(OsStr::from_bytes(b"/mnt/d\xffta/live-\xfe%1,a=b"));
        let shadow_dir = PathBuf::from(OsStr::from_bytes(b"/mnt/d\xffta/sh\xc0dow"));
        let backup_dir = PathBuf::from(OsStr::from_bytes(b"/mnt/d\xffta/b\x80ckup"));
        let prev_dir = PathBuf::from(OsStr::from_bytes(b"/mnt/d\xffta/.b\x80ckup.prev.1.1"));

        let journal = CutoverJournal {
            source_dir: source_dir.clone(),
            shadow_dir: shadow_dir.clone(),
            backup_dir: backup_dir.clone(),
            prev_dir: Some(prev_dir.clone()),
            manifest_hash: [0xAB; 32],
        };
        let encoded_journal = format_cutover_journal(&journal).expect("format journal");
        let decoded_journal = parse_cutover_journal(&encoded_journal).expect("parse journal");
        assert_eq!(decoded_journal, journal);

        let mut manifest = MigrationManifest {
            source_epoch: 1,
            target_epoch: 2,
            source_path: source_dir.clone(),
            database_name: "ts".to_string(),
            series_keys: vec!["s1".to_string()],
            output_series_keys: vec!["s1".to_string()],
            records_in: 1,
            records_out: 1,
            lossy: false,
            source_fingerprint: [1; 32],
            codec_in_fingerprint: [2; 32],
            codec_out_fingerprint: [3; 32],
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(vec![9, 8, 7]),
        };
        manifest.manifest_hash = manifest_hash(&manifest).expect("hash manifest");
        let encoded_manifest = manifest_text(&manifest).expect("format manifest");
        let decoded_manifest = parse_manifest(&encoded_manifest).expect("parse manifest");
        assert_eq!(decoded_manifest, manifest);
        assert_eq!(decoded_manifest.source_path, source_dir);

        // UTF-8 paths serialize bit-for-bit identically to `escape_manifest_value`.
        let utf8_path = Path::new("/mnt/café/live%1,2=3");
        assert_eq!(
            escape_path_value(utf8_path).expect("escape utf8"),
            escape_manifest_value("/mnt/café/live%1,2=3")
        );

        // Mixed UTF-8 non-ASCII char followed by delimiter and invalid byte.
        let mixed = Path::new(OsStr::from_bytes(b"/mnt/caf\xc3\xa9%foo\xff"));
        let escaped = escape_path_value(mixed).expect("escape mixed");
        assert_eq!(escaped, "/mnt/café%25foo%FF");
        assert_eq!(
            unescape_path_value(&escaped).expect("unescape mixed"),
            mixed
        );

        // Non-UTF-8 sibling staging path works via OsString concatenation.
        let staged = sibling_staging_path(&source_dir, "prev").expect("staging path");
        assert!(staged.parent() == source_dir.parent());
    }

    #[test]
    fn atomic_promote_rolls_back_cross_parent_prev_backup_when_source_rename_fails() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-promote-rb-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let src_parent = root.join("src_parent");
        let bak_parent = root.join("bak_parent");
        let shd_parent = root.join("shd_parent");
        fs::create_dir_all(&src_parent).expect("create src_parent");
        fs::create_dir_all(&bak_parent).expect("create bak_parent");
        fs::create_dir_all(&shd_parent).expect("create shd_parent");

        // Missing source_dir guarantees `fs::rename(source_dir, backup_dir)` fails
        // AFTER `backup_dir -> prev_dir` has already succeeded in `bak_parent`.
        let source_dir = src_parent.join("missing_live");
        let shadow_dir = shd_parent.join("shadow");
        let backup_dir = bak_parent.join("backup");
        fs::create_dir_all(&shadow_dir).expect("create shadow");
        fs::create_dir_all(&backup_dir).expect("create existing backup");
        fs::write(backup_dir.join("marker"), b"keep-me").expect("write marker");

        let err = atomic_promote(&source_dir, &shadow_dir, &backup_dir, [0x42; 32])
            .expect_err("missing source must fail rename and roll back");
        assert!(matches!(err, MigrationError::Io { .. }), "{err:?}");
        assert_eq!(
            fs::read(backup_dir.join("marker")).expect("previous backup restored"),
            b"keep-me"
        );
        let journal = required_journal_path_normalized(
            &normalize_path(&source_dir).expect("normalize source"),
        )
        .expect("journal path");
        assert!(
            fs::symlink_metadata(&journal).is_err(),
            "cutover journal must be removed after clean rollback"
        );
    }

    #[test]
    fn bounded_manifest_history_trims_oversized_file_and_rejects_non_file() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-history-bound-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        fs::create_dir_all(&root).expect("create root");

        // Directory is rejected as non-regular file.
        let dir_path = root.join("dir_history");
        fs::create_dir(&dir_path).expect("create dir");
        assert!(read_bounded_manifest_history(&dir_path).is_err());

        // Oversized history is trimmed to a `\n---\n` boundary.
        let huge_path = root.join(MANIFEST_HISTORY_FILE);
        let mut f = File::create(&huge_path).expect("create huge history");
        let filler = vec![b'x'; 1024 * 1024];
        for _ in 0..17 {
            f.write_all(&filler).expect("write filler");
        }
        f.write_all(b"\n---\nfinal-entry\n---\n")
            .expect("write tail");
        f.sync_all().expect("sync huge history");
        drop(f);

        let trimmed = read_bounded_manifest_history(&huge_path).expect("read trimmed");
        assert_eq!(trimmed, b"final-entry\n---\n");
    }

    #[test]
    fn write_manifest_files_to_shadow_loops_trim_to_enforce_max_control_file_bytes() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-history-loop-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let source_dir = root.join("live");
        let shadow_dir = root.join("shadow");
        fs::create_dir_all(&source_dir).expect("create source");
        fs::create_dir_all(&shadow_dir).expect("create shadow");

        // Seed history just below MAX_CONTROL_FILE_BYTES starting with a tiny 10-byte entry
        // so a single trim would leave history + new manifest > MAX_CONTROL_FILE_BYTES.
        let mut seeded = b"tiny-head\n---\n".to_vec();
        let block = vec![b'a'; 1024 * 1024];
        for _ in 0..15 {
            seeded.extend_from_slice(&block);
            seeded.extend_from_slice(b"\n---\n");
        }
        let pad_len = (MAX_CONTROL_FILE_BYTES as usize) - seeded.len() - 16;
        seeded.extend(std::iter::repeat_n(b'b', pad_len));
        seeded.extend_from_slice(b"\n---\n");
        assert!(seeded.len() <= MAX_CONTROL_FILE_BYTES as usize);
        fs::write(source_dir.join(MANIFEST_HISTORY_FILE), &seeded).expect("seed history");

        let mut manifest = MigrationManifest {
            source_epoch: 1,
            target_epoch: 2,
            source_path: source_dir.clone(),
            database_name: "ts".to_string(),
            series_keys: vec!["series-alpha".to_string(), "series-beta".to_string()],
            output_series_keys: vec!["series-alpha".to_string(), "series-beta".to_string()],
            records_in: 10,
            records_out: 10,
            lossy: false,
            source_fingerprint: [1; 32],
            codec_in_fingerprint: [2; 32],
            codec_out_fingerprint: [3; 32],
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(vec![0xAA; 64]),
        };
        manifest.manifest_hash = manifest_hash(&manifest).expect("hash");

        write_manifest_files_to_shadow(&source_dir, &shadow_dir, &manifest)
            .expect("write manifest + bounded history");
        let written_len = fs::metadata(shadow_dir.join(MANIFEST_HISTORY_FILE))
            .expect("stat written history")
            .len();
        assert!(
            written_len <= MAX_CONTROL_FILE_BYTES,
            "history length {written_len} exceeded MAX_CONTROL_FILE_BYTES ({MAX_CONTROL_FILE_BYTES})"
        );
    }

    #[test]
    fn read_bounded_utf8_file_rejects_directory_and_symlink() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-regular-file-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        fs::create_dir_all(&root).expect("create root");

        let dir_target = root.join("as_dir");
        fs::create_dir(&dir_target).expect("create dir");
        assert!(matches!(
            read_bounded_utf8_file(&dir_target, "manifest"),
            Err(MigrationError::Validation(_))
        ));

        #[cfg(unix)]
        {
            let real_file = root.join("real.txt");
            let link_file = root.join("link.txt");
            fs::write(&real_file, b"hello").expect("write real");
            std::os::unix::fs::symlink(&real_file, &link_file).expect("create symlink");
            assert!(matches!(
                read_bounded_utf8_file(&link_file, "manifest"),
                Err(MigrationError::Validation(_))
            ));
        }
    }

    #[test]
    fn sentinel_matches_rejects_symlink_and_oversized_file() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-sentinel-bound-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        fs::create_dir_all(&root).expect("create root");

        // Oversized sentinel must be rejected instead of read into memory.
        let oversized_dir = root.join("oversized");
        fs::create_dir(&oversized_dir).expect("create oversized");
        let huge = vec![b's'; (MAX_CONTROL_FILE_BYTES as usize) + 1];
        fs::write(oversized_dir.join(SENTINEL_FILE), &huge).expect("write huge sentinel");
        assert!(matches!(
            sentinel_matches(&oversized_dir, "expected"),
            Err(MigrationError::Validation(_))
        ));

        #[cfg(unix)]
        {
            let target = root.join("real_sentinel");
            fs::write(&target, b"expected").expect("write target");
            let sym_dir = root.join("sym_shadow");
            fs::create_dir(&sym_dir).expect("create sym_shadow");
            std::os::unix::fs::symlink(&target, sym_dir.join(SENTINEL_FILE))
                .expect("symlink sentinel");
            assert!(matches!(
                sentinel_matches(&sym_dir, "expected"),
                Err(MigrationError::Validation(_))
            ));

            let fifo_dir = root.join("fifo_shadow");
            fs::create_dir(&fifo_dir).expect("create fifo_shadow");
            let fifo_path = fifo_dir.join(SENTINEL_FILE);
            let c_path =
                std::ffi::CString::new(fifo_path.as_os_str().as_encoded_bytes()).expect("cstr");
            let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
            assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
            assert!(matches!(
                sentinel_matches(&fifo_dir, "expected"),
                Err(MigrationError::Validation(_))
            ));
        }
    }

    #[cfg(unix)]
    #[test]
    fn prepare_shadow_resumable_rejects_leaf_symlink() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-prep-sym-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let real_shadow = root.join("real_shadow");
        let shadow_link = root.join("shadow_link");
        fs::create_dir_all(&real_shadow).expect("create real_shadow");
        fs::write(real_shadow.join(SENTINEL_FILE), b"sentinel-ok").expect("write sentinel");
        std::os::unix::fs::symlink(&real_shadow, &shadow_link).expect("symlink shadow");

        let err = prepare_shadow(&shadow_link, ResumeMode::Resumable, "sentinel-ok")
            .expect_err("resumable prepare_shadow must reject symlink shadow_dir");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
    }

    #[test]
    fn write_manifest_files_to_shadow_rejects_oversized_manifest_before_writing() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-oversized-manifest-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let source_dir = root.join("live");
        let shadow_dir = root.join("shadow");
        fs::create_dir_all(&source_dir).expect("create source");
        fs::create_dir_all(&shadow_dir).expect("create shadow");

        let huge_series = "k".repeat((MAX_CONTROL_FILE_BYTES as usize) + 64);
        let mut manifest = MigrationManifest {
            source_epoch: 1,
            target_epoch: 2,
            source_path: source_dir.clone(),
            database_name: "ts".to_string(),
            series_keys: vec![huge_series.clone()],
            output_series_keys: vec![huge_series],
            records_in: 1,
            records_out: 1,
            lossy: false,
            source_fingerprint: [1; 32],
            codec_in_fingerprint: [2; 32],
            codec_out_fingerprint: [3; 32],
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(vec![0xAA; 8]),
        };
        manifest.manifest_hash = manifest_hash(&manifest).expect("hash");

        let err = write_manifest_files_to_shadow(&source_dir, &shadow_dir, &manifest)
            .expect_err("oversized manifest must be rejected before writing");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
        assert!(
            !shadow_dir.join(MANIFEST_FILE).exists(),
            "oversized manifest must not be written to shadow dir"
        );
        assert!(
            !shadow_dir.join(MANIFEST_HISTORY_FILE).exists(),
            "oversized manifest history must not be written to shadow dir"
        );
    }

    #[test]
    fn prepare_shadow_rejects_oversized_sentinel_before_writing() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-oversized-sentinel-write-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let shadow_dir = root.join("shadow");
        let huge_sentinel = "s".repeat((MAX_CONTROL_FILE_BYTES as usize) + 1);

        let err = prepare_shadow(&shadow_dir, ResumeMode::Fresh, &huge_sentinel)
            .expect_err("oversized sentinel must be rejected before writing");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
        assert!(
            !shadow_dir.join(SENTINEL_FILE).exists(),
            "oversized sentinel must not be written to shadow dir"
        );
    }

    #[test]
    fn write_manifest_bytes_to_shadow_rejects_body_plus_sep_exceeding_limit() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-manifest-sep-bound-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let source_dir = root.join("live");
        let shadow_dir = root.join("shadow");
        fs::create_dir_all(&source_dir).expect("create source");
        fs::create_dir_all(&shadow_dir).expect("create shadow");

        // body fits in 32 bytes alone, but body + "\n---\n" (35 bytes) exceeds limit.
        let body = vec![b'm'; 30];
        let err = write_manifest_bytes_to_shadow(&source_dir, &shadow_dir, &body, 32)
            .expect_err("body + separator exceeding limit must fail before writing");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
        assert!(!shadow_dir.join(MANIFEST_FILE).exists());
        assert!(!shadow_dir.join(MANIFEST_HISTORY_FILE).exists());

        // Single-pass offset trim keeps the newest complete entries within budget.
        let hist = b"e1\n---\ne2222\n---\ne3\n---\n";
        assert_eq!(trim_history_tail_offset(hist, 24), 0);
        assert_eq!(trim_history_tail_offset(hist, 17), 7);
        assert_eq!(trim_history_tail_offset(hist, 7), 17);
        assert_eq!(trim_history_tail_offset(hist, 6), hist.len());
    }

    #[test]
    fn strip_windows_verbatim_trailing_dot_and_sep_handles_roots_and_utf8() {
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\C:\dir\link\.")),
            Path::new(r"\\?\C:\dir\link")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\C:\dir\link\.\")),
            Path::new(r"\\?\C:\dir\link")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\C:\.")),
            Path::new(r"\\?\C:\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\C:\dir\日本語\.")),
            Path::new(r"\\?\C:\dir\日本語")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(
                r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\"
            )),
            Path::new(r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(
                r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\."
            )),
            Path::new(r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(
                r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\dir\."
            )),
            Path::new(r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\dir")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(
                r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\dir\"
            )),
            Path::new(r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\dir")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\UNC\srv\share\link\.")),
            Path::new(r"\\?\UNC\srv\share\link")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\UNC\srv\share\link\")),
            Path::new(r"\\?\UNC\srv\share\link")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\UNC\srv\share\")),
            Path::new(r"\\?\UNC\srv\share\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\?\UNC\srv\share\.")),
            Path::new(r"\\?\UNC\srv\share\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\srv\share\")),
            Path::new(r"\\srv\share\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\srv\share\.")),
            Path::new(r"\\srv\share\")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\srv\share\link\.")),
            Path::new(r"\\srv\share\link")
        );
        assert_eq!(
            strip_windows_verbatim_trailing_dot_and_sep(Path::new(r"\\srv\share\link\")),
            Path::new(r"\\srv\share\link")
        );
    }

    #[cfg(unix)]
    #[test]
    fn atomic_promote_rejects_symlink_shadow_and_backup_and_normalizes_journal() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-promote-sym-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        let real_source = root.join("real_source");
        let source_link = root.join("source_link");
        let real_shadow = root.join("real_shadow");
        let shadow_link = root.join("shadow_link");
        let real_backup = root.join("real_backup");
        let backup_link = root.join("backup_link");
        fs::create_dir_all(&real_source).expect("create real_source");
        fs::create_dir_all(&real_shadow).expect("create real_shadow");
        fs::create_dir_all(&real_backup).expect("create real_backup");
        std::os::unix::fs::symlink(&real_source, &source_link).expect("symlink source");
        std::os::unix::fs::symlink(&real_shadow, &shadow_link).expect("symlink shadow");
        std::os::unix::fs::symlink(&real_backup, &backup_link).expect("symlink backup");

        let err = atomic_promote(&real_source, &shadow_link, &real_backup, [0x11; 32])
            .expect_err("symlink shadow_dir must be rejected");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");

        let err = atomic_promote(&real_source, &real_shadow, &backup_link, [0x11; 32])
            .expect_err("symlink backup_dir must be rejected");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");

        // Promoting via symlinked source_dir must promote the canonical target directory,
        // leaving source_link intact as a symlink pointing at the promoted data.
        fs::write(real_source.join("generation"), b"old").expect("write old");
        fs::write(real_shadow.join("generation"), b"new").expect("write new");
        let non_existent_backup = root.join("backup_new");
        atomic_promote(&source_link, &real_shadow, &non_existent_backup, [0x22; 32])
            .expect("promote via symlinked source");
        assert!(
            fs::symlink_metadata(&source_link)
                .expect("stat source_link")
                .file_type()
                .is_symlink(),
            "source_link must remain a symlink rather than being replaced"
        );
        assert_eq!(
            fs::read(real_source.join("generation")).expect("read promoted real_source"),
            b"new",
            "canonical target directory must receive promoted shadow"
        );
        assert_eq!(
            fs::read(non_existent_backup.join("generation")).expect("read backup"),
            b"old"
        );

        // Promoting with unnormalized `./` segments and a symlinked source directory
        // still promotes the canonical target directory cleanly.
        let fresh_shadow = root.join("fresh_shd");
        let existing_backup = root.join("bak_rel");
        fs::create_dir_all(&fresh_shadow).expect("create fresh_shd");
        fs::create_dir_all(&existing_backup).expect("create bak_rel");
        fs::write(fresh_shadow.join("v"), b"v2").expect("write v2");
        let unnorm_source = root.join("source_link").join(".");
        let unnorm_shadow = fresh_shadow.join(".");
        let unnorm_backup = existing_backup.join(".");
        atomic_promote(&unnorm_source, &unnorm_shadow, &unnorm_backup, [0x55; 32])
            .expect("promote with unnormalized paths");
        assert!(
            fs::symlink_metadata(&source_link)
                .expect("stat source_link")
                .file_type()
                .is_symlink(),
            "source_link must remain a symlink after promotion with trailing dot"
        );
        assert_eq!(fs::read(real_source.join("v")).expect("read v"), b"v2");
    }

    #[test]
    fn verify_env_integrity_in_txn_rejects_duplicate_output_series_keys() {
        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-dup-out-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        fs::create_dir_all(&root).expect("create root");

        let env: Env<WithoutTls> = unsafe {
            heed::EnvOpenOptions::new()
                .read_txn_without_tls()
                .map_size(1024 * 1024)
                .max_dbs(DEFAULT_LMDB_MAX_DBS)
                .open(&root)
                .expect("open env")
        };
        let mut wtxn = env.write_txn().expect("write txn");
        let _db: Database<Bytes, Bytes> = env
            .create_database(&mut wtxn, Some("ts"))
            .expect("create payload db");
        let db_id = alloc_or_get_db_id_in_wtxn(&env, &mut wtxn, "ts").expect("db_id");
        write_env_schema_meta_for_db(
            &env,
            &mut wtxn,
            "ts",
            EnvSchemaMeta {
                format_version: 2,
                db_id,
                schema_epoch: 2,
                min_reader_epoch: 2,
            },
        )
        .expect("write schema meta");
        let _ = get_or_create_series_id_raw(&env, &mut wtxn, db_id, "dup").expect("series id");
        wtxn.commit().expect("commit setup");

        let mut manifest = MigrationManifest {
            source_epoch: 1,
            target_epoch: 2,
            source_path: root.clone(),
            database_name: "ts".to_string(),
            series_keys: vec!["dup".to_string()],
            output_series_keys: vec!["dup".to_string(), "dup".to_string()],
            records_in: 0,
            records_out: 0,
            lossy: false,
            source_fingerprint: [1; 32],
            codec_in_fingerprint: [2; 32],
            codec_out_fingerprint: [3; 32],
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(vec![0xAA; 8]),
        };
        manifest.manifest_hash = manifest_hash(&manifest).expect("hash");
        write_audit_record(&env, &manifest).expect("write audit");

        let rtxn = env.read_txn().expect("read txn");
        let err = match verify_env_integrity_in_txn(
            &env, &rtxn, &manifest, true, None, "manifest", "shadow",
        ) {
            Err(err) => err,
            Ok(_) => panic!("duplicate output_series_keys must be rejected"),
        };
        assert!(
            matches!(err, MigrationError::Validation(ref msg) if msg.contains("duplicate")),
            "expected duplicate validation error, got {err:?}"
        );
    }

    #[test]
    fn manifest_size_budget_matches_lower_bound_and_fails_fast() {
        let source_path = Path::new("/tmp/live");
        let selected = ["alpha", "beta%1,2=3"];
        let mut budget = ManifestSizeBudget::new(1, 2, source_path, "ts", &selected, 1024)
            .expect("initial budget fits");
        budget
            .add_output_series_key("out-a")
            .expect("first output key fits");
        budget
            .add_output_series_key("out-b,x=y")
            .expect("second output key fits");

        let manifest = MigrationManifest {
            source_epoch: 1,
            target_epoch: 2,
            source_path: source_path.to_path_buf(),
            database_name: "ts".to_string(),
            series_keys: selected.iter().map(|s| (*s).to_string()).collect(),
            output_series_keys: vec!["out-a".to_string(), "out-b,x=y".to_string()],
            records_in: 0,
            records_out: 0,
            lossy: true,
            source_fingerprint: [0; 32],
            codec_in_fingerprint: [0; 32],
            codec_out_fingerprint: [0; 32],
            manifest_hash: [0; 32],
            auth_tag: ManifestAuthTag(Vec::new()),
        };
        let actual_len = manifest_text(&manifest).expect("manifest text").len();
        assert_eq!(
            budget.min_manifest_bytes(),
            actual_len,
            "ManifestSizeBudget lower bound must match minimal serialized manifest exactly"
        );

        let err = budget
            .add_output_series_key(&"k".repeat(700))
            .expect_err("exceeding max_bytes must fail fast");
        assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");

        // Initial budget rejects oversized selected_series_keys upfront.
        let huge = "s".repeat(1024);
        let init_err = ManifestSizeBudget::new(1, 2, source_path, "ts", &[huge.as_str()], 512)
            .expect_err("oversized selected series_keys must fail upfront");
        assert!(
            matches!(init_err, MigrationError::Validation(_)),
            "{init_err:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn migration_lock_enforces_0600_and_rejects_fifo_and_symlinks() {
        use std::os::unix::fs::PermissionsExt;

        let root = std::env::temp_dir().join(format!(
            "shared-lmdb-lock-hardening-{}-{}",
            std::process::id(),
            STAGING_NONCE.fetch_add(1, Ordering::Relaxed)
        ));
        let _guard = RemoveDirGuard(root.clone());
        fs::create_dir_all(&root).expect("create root");

        // Fresh lockfile must be created with mode 0o600 (no group/other bits).
        let fresh_src = root.join("fresh_src");
        fs::create_dir(&fresh_src).expect("create fresh_src");
        let lock_file = acquire_migration_lock_normalized(&fresh_src, true).expect("acquire lock");
        let lock_path = migration_lock_path(&fresh_src).expect("lock path");
        let mode = fs::symlink_metadata(&lock_path)
            .expect("stat lock")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "lockfile mode must be 0o600, got {mode:04o}");
        drop(lock_file);

        // FIFO at lock path must fail immediately without blocking.
        let fifo_src = root.join("fifo_src");
        fs::create_dir(&fifo_src).expect("create fifo_src");
        let fifo_lock = migration_lock_path(&fifo_src).expect("fifo lock path");
        let c_fifo =
            std::ffi::CString::new(fifo_lock.as_os_str().as_encoded_bytes()).expect("cstr");
        let rc = unsafe { libc::mkfifo(c_fifo.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());
        for exclusive in [true, false] {
            let err = acquire_migration_lock_normalized(&fifo_src, exclusive)
                .expect_err("FIFO lockfile must be rejected");
            assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
        }

        // Live symlink at lock path must fail closed.
        let live_sym_src = root.join("live_sym_src");
        fs::create_dir(&live_sym_src).expect("create live_sym_src");
        let target_file = root.join("target_lock");
        fs::write(&target_file, b"").expect("write target");
        let live_sym_lock = migration_lock_path(&live_sym_src).expect("live sym lock path");
        std::os::unix::fs::symlink(&target_file, &live_sym_lock).expect("symlink live");
        for exclusive in [true, false] {
            let err = acquire_migration_lock_normalized(&live_sym_src, exclusive)
                .expect_err("live symlink lockfile must be rejected");
            assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
        }

        // Dangling symlink at lock path must fail closed without creating target.
        let dangling_src = root.join("dangling_src");
        fs::create_dir(&dangling_src).expect("create dangling_src");
        let nonexistent_target = root.join("must_not_be_created");
        let dangling_lock = migration_lock_path(&dangling_src).expect("dangling lock path");
        std::os::unix::fs::symlink(&nonexistent_target, &dangling_lock).expect("symlink dangling");
        for exclusive in [true, false] {
            let err = acquire_migration_lock_normalized(&dangling_src, exclusive)
                .expect_err("dangling symlink lockfile must be rejected");
            assert!(matches!(err, MigrationError::Validation(_)), "{err:?}");
            assert!(
                !nonexistent_target.exists(),
                "dangling symlink target must never be created"
            );
        }
    }
}
