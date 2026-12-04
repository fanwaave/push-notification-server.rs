//! Insert-once terminal evidence on a trusted, private local Unix filesystem.
//! Not a dispatch claim, distributed lock, or provider-authentication mechanism.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::contracts::PushJob;
use crate::receipt::{DeliveryReceipt, DeliveryReceiptKey, ReceiptError, ReceiptRecordResult};
use crate::validation::validate_push_job;

const MAX_RECORD: u64 = 4096;
static STAGING_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("receipt storage requires a private, stable directory")]
    InvalidDirectory,
    #[error("job failed admission")]
    InvalidJob,
    #[error("stored record is malformed, oversized, or not a regular file")]
    InvalidRecord,
    #[error("receipt storage I/O failed")]
    Io(#[from] io::Error),
    #[error("receipt validation failed")]
    Receipt(#[from] ReceiptError),
    #[error("receipt serialization failed")]
    Encoding(#[from] serde_json::Error),
}

/// A one-shot initial-dispatch reservation, not a retry authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialClaim {
    Acquired,
    PreviouslyClaimed,
    TerminalRecorded,
}

/// Operator-provisioned epoch must change when the broker stream is recreated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcePublicationScope {
    pub epoch: String,
    pub stream: String,
    pub sequence: u64,
    pub payload_sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationKind {
    Result,
    DeadLetter,
}

/// Structurally validated evidence from a trusted publisher, not authentication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublicationRecord {
    pub source: SourcePublicationScope,
    pub kind: PublicationKind,
    pub output_stream: String,
    pub output_sequence: u64,
    pub output_sha256: String,
}

fn bounded_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn digest_shape(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
}

impl SourcePublicationScope {
    fn validate(&self) -> Result<(), StoreError> {
        if bounded_name(&self.epoch)
            && bounded_name(&self.stream)
            && self.sequence > 0
            && digest_shape(&self.payload_sha256)
        {
            Ok(())
        } else {
            Err(StoreError::InvalidRecord)
        }
    }
}

impl PublicationRecord {
    fn validate(&self, scope: &SourcePublicationScope) -> Result<(), StoreError> {
        scope.validate()?;
        if &self.source == scope
            && bounded_name(&self.output_stream)
            && self.output_sequence > 0
            && digest_shape(&self.output_sha256)
        {
            Ok(())
        } else {
            Err(StoreError::InvalidRecord)
        }
    }
}

/// A caller-supplied observation, NOT authenticated proof or retry authority.
/// The evidence bytes are retained by the trusted reconciliation operator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoEffectObservation {
    pub attempt: u64,
    pub payload_sha256: String,
    pub authority: String,
    pub evidence_sha256: String,
}

impl NoEffectObservation {
    fn validate(&self) -> Result<(), StoreError> {
        if self.attempt == 1
            && digest_shape(&self.payload_sha256)
            && bounded_name(&self.authority)
            && digest_shape(&self.evidence_sha256)
        {
            Ok(())
        } else {
            Err(StoreError::InvalidRecord)
        }
    }
}

/// Offline arbitration only. Neither variant grants a provider invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RetryFenceChoice {
    ReviewReservation,
    TerminalVeto,
}

/// First immutable decision for an exact bound initial attempt. A review
/// reservation records intent, not authenticated authority or a dispatch grant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryFenceRecord {
    pub payload_sha256: String,
    pub choice: RetryFenceChoice,
    pub evidence_sha256: String,
}

impl RetryFenceRecord {
    fn validate(&self, digest: &str) -> Result<(), StoreError> {
        if self.payload_sha256 == digest
            && digest_shape(digest)
            && digest_shape(&self.evidence_sha256)
        {
            Ok(())
        } else {
            Err(StoreError::InvalidRecord)
        }
    }
}

const CLAIM_BYTES: &[u8] = b"initial-dispatch:v1\n";

fn bound_claim_bytes(payload_sha256: &str) -> Result<Vec<u8>, StoreError> {
    if !digest_shape(payload_sha256) {
        return Err(StoreError::InvalidRecord);
    }
    Ok(format!("initial-dispatch:v2:{payload_sha256}\n").into_bytes())
}

/// The administrator must provision and retain this directory on a local
/// filesystem supporting atomic hard links and file/directory fsync.
/// Its parent path must not be replaceable by an untrusted principal.
#[derive(Debug)]
pub struct LocalReceiptStore {
    root: PathBuf,
    directory: File,
}

impl LocalReceiptStore {
    pub fn open(root: &Path) -> Result<Self, StoreError> {
        let metadata = fs::symlink_metadata(root)?;
        if !metadata.is_dir() || metadata.permissions().mode() & 0o077 != 0 {
            return Err(StoreError::InvalidDirectory);
        }
        let root = fs::canonicalize(root)?;
        let directory = File::open(&root)?;
        directory.sync_all()?;
        Ok(Self { root, directory })
    }

    fn path_for(&self, job: &PushJob) -> Result<PathBuf, StoreError> {
        validate_push_job(job).map_err(|_| StoreError::InvalidJob)?;
        Ok(self.root.join(DeliveryReceiptKey::for_job(job).as_str()))
    }

    pub fn get(&self, job: &PushJob) -> Result<Option<DeliveryReceipt>, StoreError> {
        let path = self.path_for(job)?;
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !meta.is_file() || meta.len() > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let file = File::open(path)?;
        let mut bytes = Vec::new();
        file.take(MAX_RECORD + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let receipt: DeliveryReceipt = serde_json::from_slice(&bytes)?;
        receipt.validate_for_job(job)?;
        // A competing writer may have linked the record but not yet synced
        // the directory. Never return a successful durable lookup before sync.
        self.directory.sync_all()?;
        Ok(Some(receipt))
    }

    pub fn record(
        &self,
        job: &PushJob,
        receipt: &DeliveryReceipt,
    ) -> Result<ReceiptRecordResult, StoreError> {
        let path = self.path_for(job)?;
        receipt.validate_for_job(job)?;
        let bytes = serde_json::to_vec(receipt)?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        if let Some(existing) = self.get(job)? {
            return compare_receipts(&existing, receipt);
        }

        let (staging, mut file) = self.create_staging()?;
        // HOT-PATH (imperative by design): filesystem publication must follow
        // write -> file sync -> exclusive link -> directory sync in this order.
        let published = (|| {
            file.write_all(&bytes)?;
            file.sync_all()?;
            match fs::hard_link(&staging, &path) {
                Ok(()) => {
                    self.directory.sync_all()?;
                    Ok(ReceiptRecordResult::Recorded)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let existing = self.get(job)?.ok_or(StoreError::InvalidRecord)?;
                    compare_receipts(&existing, receipt)
                }
                Err(e) => Err(e.into()),
            }
        })();
        drop(file);
        // An interrupted writer may leave a staging file, never authoritative.
        // If cleanup fails, report failure; retry can recover the final record.
        fs::remove_file(staging)?;
        self.directory.sync_all()?;
        published
    }

    /// Reserve the first dispatch for this scoped key at most once.
    ///
    /// Only Acquired may authorize initial dispatch, and only under a caller
    /// protocol that uses this store for every initial dispatch. A failed or
    /// interrupted reservation is ambiguous; never delete it to retry. This
    /// does not authorize another attempt after a retryable provider outcome.
    /// Existing receipts deny new claims; independent receipt insertion must
    /// be coordinated by the caller (not a multi-record atomic transaction).
    pub fn claim_initial(&self, job: &PushJob) -> Result<InitialClaim, StoreError> {
        self.claim_with_bytes(job, CLAIM_BYTES, false)
    }

    /// Exact wire-payload binding for protected dispatch. Legacy claims are
    /// never upgraded or treated as bound recovery authority.
    pub fn claim_initial_bound(
        &self,
        job: &PushJob,
        payload_sha256: &str,
    ) -> Result<InitialClaim, StoreError> {
        let bytes = bound_claim_bytes(payload_sha256)?;
        self.claim_with_bytes(job, &bytes, true)
    }

    /// Recover only when the original durable claim matches the wire payload.
    pub fn recover_bound_receipt(
        &self,
        job: &PushJob,
        payload_sha256: &str,
    ) -> Result<Option<DeliveryReceipt>, StoreError> {
        let bytes = bound_claim_bytes(payload_sha256)?;
        if !self.read_claim(&self.claim_path(job)?, &bytes)? {
            return Ok(None);
        }
        self.get(job)
    }

    fn claim_path(&self, job: &PushJob) -> Result<PathBuf, StoreError> {
        let receipt_path = self.path_for(job)?;
        let key = receipt_path.file_name().ok_or(StoreError::InvalidRecord)?;
        Ok(self.root.join(format!(".claim-{}", key.to_string_lossy())))
    }

    fn claim_with_bytes(
        &self,
        job: &PushJob,
        bytes: &[u8],
        require_binding: bool,
    ) -> Result<InitialClaim, StoreError> {
        let path = self.claim_path(job)?;
        if self.get(job)?.is_some() {
            if require_binding && !self.read_claim(&path, bytes)? {
                return Err(StoreError::InvalidRecord);
            }
            return Ok(InitialClaim::TerminalRecorded);
        }
        if self.read_claim(&path, bytes)? {
            return Ok(InitialClaim::PreviouslyClaimed);
        }
        let (staging, mut file) = self.create_staging()?;
        // HOT-PATH (imperative by design): sync the reservation before
        // publishing it; only the successful exclusive link wins admission.
        let claimed = (|| {
            file.write_all(bytes)?;
            file.sync_all()?;
            match fs::hard_link(&staging, &path) {
                Ok(()) => {
                    self.directory.sync_all()?;
                    Ok(InitialClaim::Acquired)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    if !self.read_claim(&path, bytes)? {
                        return Err(StoreError::InvalidRecord);
                    }
                    Ok(InitialClaim::PreviouslyClaimed)
                }
                Err(e) => Err(e.into()),
            }
        })();
        drop(file);
        fs::remove_file(staging)?;
        self.directory.sync_all()?;
        let result = claimed?;
        if self.get(job)?.is_some() {
            return Ok(InitialClaim::TerminalRecorded);
        }
        Ok(result)
    }

    fn read_claim(&self, path: &Path, expected: &[u8]) -> Result<bool, StoreError> {
        let meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if !meta.is_file() || meta.len() != expected.len() as u64 {
            return Err(StoreError::InvalidRecord);
        }
        let mut bytes = Vec::new();
        File::open(path)?
            .take(expected.len() as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes != expected {
            return Err(StoreError::InvalidRecord);
        }
        self.directory.sync_all()?;
        Ok(true)
    }

    /// Evidence-only journal for a reviewed first attempt. No method here
    /// grants another dispatch. A terminal receipt supersedes this observation.
    fn observation_path(&self, job: &PushJob, digest: &str) -> Result<PathBuf, StoreError> {
        let bytes = bound_claim_bytes(digest)?;
        if !self.read_claim(&self.claim_path(job)?, &bytes)? || self.get(job)?.is_some() {
            return Err(StoreError::InvalidRecord);
        }
        let key = DeliveryReceiptKey::for_job(job);
        Ok(self.root.join(format!(".no-effect-{}", key.as_str())))
    }

    pub fn no_effect_observation(
        &self,
        job: &PushJob,
        digest: &str,
    ) -> Result<Option<NoEffectObservation>, StoreError> {
        let path = self.observation_path(job, digest)?;
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !meta.is_file() || meta.len() > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let mut bytes = Vec::new();
        File::open(path)?
            .take(MAX_RECORD + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let observation: NoEffectObservation = serde_json::from_slice(&bytes)?;
        observation.validate()?;
        if observation.payload_sha256 != digest {
            return Err(StoreError::InvalidRecord);
        }
        self.directory.sync_all()?;
        if self.get(job)?.is_some() {
            return Err(StoreError::InvalidRecord);
        }
        Ok(Some(observation))
    }

    /// Append one immutable observation for the exact bound first attempt.
    /// A trusted caller must authenticate the actual authority and evidence;
    /// these structural fields do not prove that dispatch occurred or had no effect.
    pub fn record_no_effect_observation(
        &self,
        job: &PushJob,
        observation: &NoEffectObservation,
    ) -> Result<ReceiptRecordResult, StoreError> {
        observation.validate()?;
        let digest = &observation.payload_sha256;
        let path = self.observation_path(job, digest)?;
        if let Some(existing) = self.no_effect_observation(job, digest)? {
            return compare_observation(&existing, observation);
        }
        let bytes = serde_json::to_vec(observation)?;
        let (staging, mut file) = self.create_staging()?;
        // HOT-PATH (imperative by design): exclusive synced publication.
        let published = (|| {
            file.write_all(&bytes)?;
            file.sync_all()?;
            match fs::hard_link(&staging, &path) {
                Ok(()) => {
                    self.directory.sync_all()?;
                    Ok(ReceiptRecordResult::Recorded)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let existing = self
                        .no_effect_observation(job, digest)?
                        .ok_or(StoreError::InvalidRecord)?;
                    compare_observation(&existing, observation)
                }
                Err(e) => Err(e.into()),
            }
        })();
        drop(file);
        fs::remove_file(staging)?;
        self.directory.sync_all()?;
        if self.get(job)?.is_some() {
            return Err(StoreError::InvalidRecord);
        }
        published
    }

    fn retry_fence_path(&self, job: &PushJob, digest: &str) -> Result<PathBuf, StoreError> {
        let bytes = bound_claim_bytes(digest)?;
        if !self.read_claim(&self.claim_path(job)?, &bytes)? {
            return Err(StoreError::InvalidRecord);
        }
        let key = DeliveryReceiptKey::for_job(job);
        Ok(self.root.join(format!(".retry-fence-{}", key.as_str())))
    }

    /// Historical arbitration record; callers must not interpret it as live
    /// authority. In particular, an independent terminal receipt may coexist.
    pub fn retry_fence(
        &self,
        job: &PushJob,
        digest: &str,
    ) -> Result<Option<RetryFenceRecord>, StoreError> {
        let path = self.retry_fence_path(job, digest)?;
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !meta.is_file() || meta.len() > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let mut bytes = Vec::new();
        File::open(path)?
            .take(MAX_RECORD + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let record: RetryFenceRecord = serde_json::from_slice(&bytes)?;
        record.validate(digest)?;
        self.directory.sync_all()?;
        Ok(Some(record))
    }

    /// Atomically select one offline arbitration decision. Both choices
    /// contend for the same path. A review must match the entire recorded
    /// observation, including its authority field. This API grants no retry;
    /// terminal receipts are still separate files and must not be ignored.
    pub fn record_retry_fence(
        &self,
        job: &PushJob,
        record: &RetryFenceRecord,
    ) -> Result<ReceiptRecordResult, StoreError> {
        let digest = &record.payload_sha256;
        record.validate(digest)?;
        let path = self.retry_fence_path(job, digest)?;
        if record.choice == RetryFenceChoice::ReviewReservation {
            let observation = self
                .no_effect_observation(job, digest)?
                .ok_or(StoreError::InvalidRecord)?;
            let evidence = hex::encode(Sha256::digest(serde_json::to_vec(&observation)?));
            if evidence != record.evidence_sha256 {
                return Err(StoreError::InvalidRecord);
            }
        }
        if let Some(existing) = self.retry_fence(job, digest)? {
            return compare_retry_fence(&existing, record);
        }
        let bytes = serde_json::to_vec(record)?;
        let (staging, mut file) = self.create_staging()?;
        // HOT-PATH (imperative by design): only one durable exclusive link
        // can select the immutable arbitration slot.
        let published = (|| {
            file.write_all(&bytes)?;
            file.sync_all()?;
            match fs::hard_link(&staging, &path) {
                Ok(()) => {
                    self.directory.sync_all()?;
                    Ok(ReceiptRecordResult::Recorded)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let existing = self
                        .retry_fence(job, digest)?
                        .ok_or(StoreError::InvalidRecord)?;
                    compare_retry_fence(&existing, record)
                }
                Err(e) => Err(e.into()),
            }
        })();
        drop(file);
        fs::remove_file(staging)?;
        self.directory.sync_all()?;
        published
    }

    fn publication_path(
        &self,
        scope: &SourcePublicationScope,
        kind: PublicationKind,
    ) -> Result<PathBuf, StoreError> {
        scope.validate()?;
        // Exclude payload digest from the filename: reuse of an epoch/stream/
        // sequence with different bytes must conflict, not create new authority.
        let key = serde_json::to_vec(&(&scope.epoch, &scope.stream, scope.sequence, kind))?;
        let digest = hex::encode(Sha256::digest(key));
        Ok(self.root.join(format!(".publication-{digest}")))
    }

    pub fn publication(
        &self,
        scope: &SourcePublicationScope,
        kind: PublicationKind,
    ) -> Result<Option<PublicationRecord>, StoreError> {
        let path = self.publication_path(scope, kind)?;
        let metadata = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if !metadata.is_file() || metadata.len() > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let mut bytes = Vec::new();
        File::open(path)?
            .take(MAX_RECORD + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        let record: PublicationRecord = serde_json::from_slice(&bytes)?;
        record.validate(scope)?;
        if record.kind != kind {
            return Err(StoreError::InvalidRecord);
        }
        self.directory.sync_all()?;
        Ok(Some(record))
    }

    /// Verify the exact expected output, using evidence from a trusted publisher.
    /// The digest must be computed over the exact intended wire bytes by the caller.
    /// This does not authorize settlement or prove the broker still retains data.
    pub fn verified_publication(
        &self,
        scope: &SourcePublicationScope,
        kind: PublicationKind,
        expected_stream: &str,
        expected_sha256: &str,
    ) -> Result<Option<PublicationRecord>, StoreError> {
        if !bounded_name(expected_stream) || !digest_shape(expected_sha256) {
            return Err(StoreError::InvalidRecord);
        }
        match self.publication(scope, kind)? {
            Some(record)
                if record.output_stream != expected_stream
                    || record.output_sha256 != expected_sha256 =>
            {
                Err(StoreError::InvalidRecord)
            }
            evidence => Ok(evidence),
        }
    }

    /// Persist a trusted publisher's confirmed output evidence. This does not
    /// itself grant Ack/Term; callers must verify expected route and bytes.
    pub fn record_publication(
        &self,
        scope: &SourcePublicationScope,
        record: &PublicationRecord,
    ) -> Result<ReceiptRecordResult, StoreError> {
        record.validate(scope)?;
        let path = self.publication_path(scope, record.kind)?;
        let bytes = serde_json::to_vec(record)?;
        if bytes.len() as u64 > MAX_RECORD {
            return Err(StoreError::InvalidRecord);
        }
        if let Some(existing) = self.publication(scope, record.kind)? {
            return compare_publication(&existing, record);
        }
        let (staging, mut file) = self.create_staging()?;
        // HOT-PATH (imperative by design): exclusive durable publication.
        let published = (|| {
            file.write_all(&bytes)?;
            file.sync_all()?;
            match fs::hard_link(&staging, &path) {
                Ok(()) => {
                    self.directory.sync_all()?;
                    Ok(ReceiptRecordResult::Recorded)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let existing = self
                        .publication(scope, record.kind)?
                        .ok_or(StoreError::InvalidRecord)?;
                    compare_publication(&existing, record)
                }
                Err(e) => Err(e.into()),
            }
        })();
        drop(file);
        fs::remove_file(staging)?;
        self.directory.sync_all()?;
        published
    }

    fn create_staging(&self) -> Result<(PathBuf, File), StoreError> {
        for _ in 0..128 {
            let sequence = STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = self
                .root
                .join(format!(".stage-{}-{sequence}", std::process::id()));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(file) => return Ok((path, file)),
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Err(io::Error::new(io::ErrorKind::AlreadyExists, "staging exhausted").into())
    }
}

fn compare_retry_fence(
    existing: &RetryFenceRecord,
    incoming: &RetryFenceRecord,
) -> Result<ReceiptRecordResult, StoreError> {
    if existing == incoming {
        Ok(ReceiptRecordResult::AlreadyRecorded)
    } else {
        Err(StoreError::InvalidRecord)
    }
}

fn compare_observation(
    existing: &NoEffectObservation,
    incoming: &NoEffectObservation,
) -> Result<ReceiptRecordResult, StoreError> {
    if existing == incoming {
        Ok(ReceiptRecordResult::AlreadyRecorded)
    } else {
        Err(StoreError::InvalidRecord)
    }
}

fn compare_publication(
    existing: &PublicationRecord,
    incoming: &PublicationRecord,
) -> Result<ReceiptRecordResult, StoreError> {
    if existing == incoming {
        Ok(ReceiptRecordResult::AlreadyRecorded)
    } else {
        Err(StoreError::InvalidRecord)
    }
}

fn compare_receipts(
    existing: &DeliveryReceipt,
    incoming: &DeliveryReceipt,
) -> Result<ReceiptRecordResult, StoreError> {
    if existing == incoming {
        Ok(ReceiptRecordResult::AlreadyRecorded)
    } else {
        Err(ReceiptError::ConflictingTerminalReceipt {
            receipt_key: incoming.receipt_key.clone(),
        }
        .into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::receipt::{DeliveryReceiptReason, DeliveryTerminalState};
    use std::os::unix::fs::DirBuilderExt;
    use std::sync::Barrier;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "receipt-test-{}-{}",
                std::process::id(),
                STAGING_SEQUENCE.fetch_add(1, Ordering::Relaxed)
            ));
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn fixture() -> (PushJob, DeliveryReceipt) {
        let job: PushJob = serde_json::from_str(
            r#"{"job_id":"job-1","tenant_id":"tenant-1","application_id":"app-1",
            "idempotency_key":"event-1","provider":"fcm",
            "target":{"type":"fcm","token":"synthetic-device-token"},
            "notification":{"title":"fixture"}}"#,
        )
        .unwrap();
        let receipt = DeliveryReceipt::terminal(
            &job,
            DeliveryTerminalState::Delivered,
            DeliveryReceiptReason::ProviderConfirmed,
            1,
            None,
        )
        .unwrap();
        (job, receipt)
    }

    // Separate OS processes, not just two handles in the same process.
    // Child process environment is isolated; never mutate global test env.
    #[test]
    fn bound_claim_survives_distinct_processes() {
        const PHASE: &str = "FANWAAVE_TEST_BOUND_CLAIM_PHASE";
        const ROOT: &str = "FANWAAVE_TEST_BOUND_CLAIM_ROOT";
        const TEST: &str = "receipt_store::tests::bound_claim_survives_distinct_processes";
        let (job, receipt) = fixture();
        let digest = "a".repeat(64);
        if let Some(phase) = std::env::var_os(PHASE) {
            let root = PathBuf::from(std::env::var_os(ROOT).expect("child test directory"));
            let store = LocalReceiptStore::open(&root).unwrap();
            match phase.to_str() {
                Some("write") => {
                    assert_eq!(
                        store.claim_initial_bound(&job, &digest).unwrap(),
                        InitialClaim::Acquired
                    );
                    assert_eq!(
                        store.record(&job, &receipt).unwrap(),
                        ReceiptRecordResult::Recorded
                    );
                }
                Some("read") => {
                    assert_eq!(
                        store.claim_initial_bound(&job, &digest).unwrap(),
                        InitialClaim::TerminalRecorded
                    );
                    assert_eq!(
                        store.recover_bound_receipt(&job, &digest).unwrap(),
                        Some(receipt)
                    );
                    assert!(store.claim_initial_bound(&job, &"b".repeat(64)).is_err());
                }
                _ => panic!("invalid child phase"),
            }
            println!("BOUND_CLAIM_CHILD_{phase:?}_PASS");
            return;
        }

        let dir = TestDir::new();
        let executable = std::env::current_exe().unwrap();
        for phase in ["write", "read"] {
            let output = std::process::Command::new(&executable)
                .args(["--exact", TEST, "--nocapture"])
                .env(PHASE, phase)
                .env(ROOT, &dir.0)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{phase}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(stdout.contains("1 passed"), "{stdout}");
            assert!(
                stdout.contains(&format!("BOUND_CLAIM_CHILD_{phase:?}_PASS")),
                "{stdout}"
            );
        }
    }

    #[test]
    fn killed_process_never_regrants_a_bound_claim() {
        const PHASE: &str = "FANWAAVE_TEST_KILLED_CLAIM_PHASE";
        const ROOT: &str = "FANWAAVE_TEST_KILLED_CLAIM_ROOT";
        const TEST: &str = "receipt_store::tests::killed_process_never_regrants_a_bound_claim";
        let (job, receipt) = fixture();
        let digest = "a".repeat(64);
        if let Some(phase) = std::env::var_os(PHASE) {
            let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
            let store = LocalReceiptStore::open(&root).unwrap();
            assert_eq!(
                store.claim_initial_bound(&job, &digest).unwrap(),
                InitialClaim::Acquired
            );
            if phase == "terminal" {
                store.record(&job, &receipt).unwrap();
            } else {
                assert_eq!(phase, "claim");
            }
            // This marker is test synchronization only, never journal evidence.
            fs::write(root.join("test-ready"), b"ready").unwrap();
            loop {
                std::thread::park();
            }
        }
        for phase in ["claim", "terminal"] {
            let dir = TestDir::new();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", TEST, "--nocapture"])
                .env(PHASE, phase)
                .env(ROOT, &dir.0)
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let ready = loop {
                if dir.0.join("test-ready").is_file() {
                    break true;
                }
                if std::time::Instant::now() >= deadline || child.try_wait().unwrap().is_some() {
                    break false;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            };
            // Kill even on timeout so a failed regression cannot leak a child.
            let killed = child.kill();
            let status = child.wait().unwrap();
            assert!(ready, "child failed to reach {phase}");
            killed.unwrap();
            use std::os::unix::process::ExitStatusExt;
            assert!(status.signal().is_some(), "child did not die by signal");
            let store = LocalReceiptStore::open(&dir.0).unwrap();
            let expected = if phase == "terminal" {
                InitialClaim::TerminalRecorded
            } else {
                InitialClaim::PreviouslyClaimed
            };
            assert_eq!(store.claim_initial_bound(&job, &digest).unwrap(), expected);
            assert_eq!(
                store.recover_bound_receipt(&job, &digest).unwrap(),
                (phase == "terminal").then(|| receipt.clone())
            );
            assert!(store.claim_initial_bound(&job, &"b".repeat(64)).is_err());
        }
    }

    #[test]
    fn no_effect_observation_is_bound_immutable_and_not_retry_authority() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let observation = NoEffectObservation {
            attempt: 1,
            payload_sha256: "a".repeat(64),
            authority: "reviewer-1".into(),
            evidence_sha256: "b".repeat(64),
        };
        let digest = &observation.payload_sha256;
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert!(
            store
                .record_no_effect_observation(&job, &observation)
                .is_err()
        );
        store.claim_initial_bound(&job, digest).unwrap();
        assert!(store.no_effect_observation(&job, digest).unwrap().is_none());
        assert_eq!(
            store
                .record_no_effect_observation(&job, &observation)
                .unwrap(),
            ReceiptRecordResult::Recorded
        );
        drop(store);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.no_effect_observation(&job, digest).unwrap(),
            Some(observation.clone())
        );
        assert_eq!(
            store
                .record_no_effect_observation(&job, &observation)
                .unwrap(),
            ReceiptRecordResult::AlreadyRecorded
        );
        for invalid in [
            NoEffectObservation {
                attempt: 2,
                ..observation.clone()
            },
            NoEffectObservation {
                payload_sha256: "c".repeat(64),
                ..observation.clone()
            },
            NoEffectObservation {
                authority: "other-reviewer".into(),
                ..observation.clone()
            },
            NoEffectObservation {
                evidence_sha256: "invalid".into(),
                ..observation.clone()
            },
        ] {
            assert!(store.record_no_effect_observation(&job, &invalid).is_err());
        }
        assert_eq!(
            store.claim_initial_bound(&job, digest).unwrap(),
            InitialClaim::PreviouslyClaimed
        );
        assert!(store.recover_bound_receipt(&job, digest).unwrap().is_none());
        store.record(&job, &receipt).unwrap();
        assert!(store.no_effect_observation(&job, digest).is_err());
        assert!(
            store
                .record_no_effect_observation(&job, &observation)
                .is_err()
        );
    }

    #[test]
    fn competing_processes_cannot_replace_observation() {
        const ROLE: &str = "FANWAAVE_TEST_OBSERVATION_ROLE";
        const ROOT: &str = "FANWAAVE_TEST_OBSERVATION_ROOT";
        const TEST: &str = "receipt_store::tests::competing_processes_cannot_replace_observation";
        let (job, receipt) = fixture();
        let digest = "a".repeat(64);
        if let Some(role) = std::env::var_os(ROLE) {
            let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
            let store = LocalReceiptStore::open(&root).unwrap();
            let authority = role.to_str().unwrap();
            let observation = NoEffectObservation {
                attempt: 1,
                payload_sha256: digest,
                authority: authority.into(),
                evidence_sha256: "b".repeat(64),
            };
            let outcome = store.record_no_effect_observation(&job, &observation);
            match outcome {
                Ok(ReceiptRecordResult::Recorded) => println!("OBSERVATION_WIN:{authority}"),
                Err(StoreError::InvalidRecord) => println!("OBSERVATION_CONFLICT:{authority}"),
                other => panic!("unexpected observation result: {other:?}"),
            }
            return;
        }

        let dir = TestDir::new();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::Acquired
        );
        let exe = std::env::current_exe().unwrap();
        let spawn = |role: &str| {
            std::process::Command::new(&exe)
                .args(["--exact", TEST, "--nocapture"])
                .env(ROLE, role)
                .env(ROOT, &dir.0)
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        };
        let first = spawn("reviewer-a");
        let second = spawn("reviewer-b");
        let outputs = [
            first.wait_with_output().unwrap(),
            second.wait_with_output().unwrap(),
        ];
        let lines = outputs.map(|output| {
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8(output.stdout).unwrap();
            assert!(stdout.contains("1 passed"), "{stdout}");
            stdout
        });
        assert_eq!(
            lines
                .iter()
                .filter(|s| s.contains("OBSERVATION_WIN:"))
                .count(),
            1
        );
        assert_eq!(
            lines
                .iter()
                .filter(|s| s.contains("OBSERVATION_CONFLICT:"))
                .count(),
            1
        );
        let stored = store.no_effect_observation(&job, &digest).unwrap().unwrap();
        assert!(
            lines
                .iter()
                .any(|s| s.contains(&format!("OBSERVATION_WIN:{}", stored.authority)))
        );
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::PreviouslyClaimed
        );
        store.record(&job, &receipt).unwrap();
        assert!(store.no_effect_observation(&job, &digest).is_err());
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::TerminalRecorded
        );
    }

    #[test]
    fn retry_fence_arbitrates_one_immutable_decision_without_granting_dispatch() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let digest = "a".repeat(64);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        let observation = NoEffectObservation {
            attempt: 1,
            payload_sha256: digest.clone(),
            authority: "reviewer".into(),
            evidence_sha256: "b".repeat(64),
        };
        let review = RetryFenceRecord {
            payload_sha256: digest.clone(),
            choice: RetryFenceChoice::ReviewReservation,
            evidence_sha256: hex::encode(Sha256::digest(serde_json::to_vec(&observation).unwrap())),
        };
        let veto = RetryFenceRecord {
            payload_sha256: digest.clone(),
            choice: RetryFenceChoice::TerminalVeto,
            evidence_sha256: "c".repeat(64),
        };
        assert!(store.record_retry_fence(&job, &veto).is_err());
        store.claim_initial_bound(&job, &digest).unwrap();
        assert!(store.record_retry_fence(&job, &review).is_err());
        store
            .record_no_effect_observation(&job, &observation)
            .unwrap();
        let wrong = RetryFenceRecord {
            evidence_sha256: "d".repeat(64),
            ..review.clone()
        };
        assert!(store.record_retry_fence(&job, &wrong).is_err());
        let barrier = Barrier::new(2);
        let outcomes = std::thread::scope(|scope| {
            let a = scope.spawn(|| {
                barrier.wait();
                store.record_retry_fence(&job, &review)
            });
            let b = scope.spawn(|| {
                barrier.wait();
                store.record_retry_fence(&job, &veto)
            });
            [a.join().unwrap(), b.join().unwrap()]
        });
        let winner = match &outcomes {
            [
                Ok(ReceiptRecordResult::Recorded),
                Err(StoreError::InvalidRecord),
            ] => review,
            [
                Err(StoreError::InvalidRecord),
                Ok(ReceiptRecordResult::Recorded),
            ] => veto,
            other => panic!("unexpected arbitration: {other:?}"),
        };
        drop(store);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.retry_fence(&job, &digest).unwrap(),
            Some(winner.clone())
        );
        assert_eq!(
            store.record_retry_fence(&job, &winner).unwrap(),
            ReceiptRecordResult::AlreadyRecorded
        );
        assert!(store.retry_fence(&job, &"e".repeat(64)).is_err());
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::PreviouslyClaimed
        );
        store.record(&job, &receipt).unwrap();
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::TerminalRecorded
        );
        assert_eq!(store.retry_fence(&job, &digest).unwrap(), Some(winner));
    }

    fn publication_fixture() -> PublicationRecord {
        PublicationRecord {
            source: SourcePublicationScope {
                epoch: "epoch-1".into(),
                stream: "PUSH_JOBS".into(),
                sequence: 7,
                payload_sha256: "a".repeat(64),
            },
            kind: PublicationKind::Result,
            output_stream: "PUSH_RESULTS".into(),
            output_sequence: 9,
            output_sha256: "b".repeat(64),
        }
    }

    #[test]
    fn publication_evidence_survives_reopen_and_binds_payload_and_kind() {
        let dir = TestDir::new();
        let record = publication_fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.record_publication(&record.source, &record).unwrap(),
            ReceiptRecordResult::Recorded
        );
        drop(store);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.publication(&record.source, record.kind).unwrap(),
            Some(record.clone())
        );
        assert_eq!(
            store.record_publication(&record.source, &record).unwrap(),
            ReceiptRecordResult::AlreadyRecorded
        );
        let altered = SourcePublicationScope {
            payload_sha256: "c".repeat(64),
            ..record.source.clone()
        };
        assert!(store.publication(&altered, record.kind).is_err());
        assert!(store.record_publication(&altered, &record).is_err());
        assert!(
            store
                .publication(&record.source, PublicationKind::DeadLetter)
                .unwrap()
                .is_none()
        );
        let next_epoch = SourcePublicationScope {
            epoch: "epoch-2".into(),
            ..record.source.clone()
        };
        assert!(
            store
                .publication(&next_epoch, record.kind)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn verified_publication_exhaustive_binding_matrix() {
        let dir = TestDir::new();
        let record = publication_fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        store.record_publication(&record.source, &record).unwrap();
        // Exhaust the product of correct/incorrect epoch, source stream,
        // sequence, payload digest, publication kind, output stream and digest.
        for mask in 0..128 {
            let scope = SourcePublicationScope {
                epoch: if mask & 1 == 0 {
                    record.source.epoch.clone()
                } else {
                    "epoch-2".into()
                },
                stream: if mask & 2 == 0 {
                    record.source.stream.clone()
                } else {
                    "OTHER".into()
                },
                sequence: record.source.sequence + u64::from(mask & 4 != 0),
                payload_sha256: if mask & 8 == 0 {
                    record.source.payload_sha256.clone()
                } else {
                    "c".repeat(64)
                },
            };
            let kind = if mask & 16 == 0 {
                record.kind
            } else {
                PublicationKind::DeadLetter
            };
            let stream = if mask & 32 == 0 {
                record.output_stream.as_str()
            } else {
                "OTHER_OUTPUT"
            };
            let digest = if mask & 64 == 0 {
                record.output_sha256.clone()
            } else {
                "d".repeat(64)
            };
            let admitted = store
                .verified_publication(&scope, kind, stream, &digest)
                .is_ok_and(|evidence| evidence.is_some());
            assert_eq!(admitted, mask == 0, "binding mask {mask}");
        }
    }

    #[test]
    fn publication_evidence_rejects_conflict_and_invalid_fields() {
        let dir = TestDir::new();
        let record = publication_fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        store.record_publication(&record.source, &record).unwrap();
        for altered in [
            PublicationRecord {
                output_sequence: 0,
                ..record.clone()
            },
            PublicationRecord {
                output_sequence: 10,
                ..record.clone()
            },
            PublicationRecord {
                output_stream: "../other".into(),
                ..record.clone()
            },
            PublicationRecord {
                output_sha256: "invalid".into(),
                ..record.clone()
            },
        ] {
            assert!(store.record_publication(&record.source, &altered).is_err());
        }
        assert_eq!(
            store.publication(&record.source, record.kind).unwrap(),
            Some(record)
        );
    }

    #[test]
    fn persists_across_reopen_and_never_overwrites() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert!(store.get(&job).unwrap().is_none());
        assert_eq!(
            store.record(&job, &receipt).unwrap(),
            ReceiptRecordResult::Recorded
        );
        drop(store);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(store.get(&job).unwrap(), Some(receipt.clone()));
        assert_eq!(
            store.record(&job, &receipt).unwrap(),
            ReceiptRecordResult::AlreadyRecorded
        );
        let conflict = DeliveryReceipt {
            attempts: 2,
            ..receipt.clone()
        };
        assert!(matches!(
            store.record(&job, &conflict),
            Err(StoreError::Receipt(
                ReceiptError::ConflictingTerminalReceipt { .. }
            ))
        ));
        assert_eq!(store.get(&job).unwrap(), Some(receipt));
    }

    #[test]
    fn competing_writers_have_one_winner() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            let run = || {
                let store = LocalReceiptStore::open(&dir.0).unwrap();
                barrier.wait();
                store.record(&job, &receipt).unwrap()
            };
            let a = scope.spawn(run);
            let b = scope.spawn(run);
            let results = [a.join().unwrap(), b.join().unwrap()];
            assert_eq!(
                results
                    .iter()
                    .filter(|&&r| r == ReceiptRecordResult::Recorded)
                    .count(),
                1
            );
            assert_eq!(
                results
                    .iter()
                    .filter(|&&r| r == ReceiptRecordResult::AlreadyRecorded)
                    .count(),
                1
            );
        });
    }

    #[test]
    fn interrupted_staging_and_corrupt_final_fail_closed() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        fs::write(dir.0.join(".stage-interrupted"), b"{").unwrap();
        assert!(store.get(&job).unwrap().is_none());
        let final_path = store.path_for(&job).unwrap();
        fs::write(&final_path, b"{").unwrap();
        assert!(store.get(&job).is_err());
        assert!(store.record(&job, &receipt).is_err());
        assert_eq!(fs::read(final_path).unwrap(), b"{");
    }

    #[test]
    fn bound_claim_recovery_denies_changed_payload_and_legacy_evidence() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        let digest = "a".repeat(64);
        let changed = "b".repeat(64);
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::Acquired
        );
        assert!(
            store
                .recover_bound_receipt(&job, &digest)
                .unwrap()
                .is_none()
        );
        assert!(store.claim_initial_bound(&job, &changed).is_err());
        store.record(&job, &receipt).unwrap();
        drop(store);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.claim_initial_bound(&job, &digest).unwrap(),
            InitialClaim::TerminalRecorded
        );
        assert_eq!(
            store.recover_bound_receipt(&job, &digest).unwrap(),
            Some(receipt)
        );
        assert!(store.recover_bound_receipt(&job, &changed).is_err());
        assert!(store.claim_initial_bound(&job, &changed).is_err());
        let other = PushJob {
            tenant_id: "legacy".into(),
            ..job
        };
        assert_eq!(store.claim_initial(&other).unwrap(), InitialClaim::Acquired);
        assert!(store.recover_bound_receipt(&other, &digest).is_err());
        assert!(store.claim_initial_bound(&other, &digest).is_err());
    }

    #[test]
    fn initial_claim_is_one_shot_across_reopen_and_isolated_by_scope() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(store.claim_initial(&job).unwrap(), InitialClaim::Acquired);
        drop(store);
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        assert_eq!(
            store.claim_initial(&job).unwrap(),
            InitialClaim::PreviouslyClaimed
        );
        let other = PushJob {
            tenant_id: "tenant-2".to_owned(),
            ..job.clone()
        };
        assert_eq!(store.claim_initial(&other).unwrap(), InitialClaim::Acquired);
        store.record(&job, &receipt).unwrap();
        assert_eq!(
            store.claim_initial(&job).unwrap(),
            InitialClaim::TerminalRecorded
        );
    }

    #[test]
    fn competing_initial_claims_grant_exactly_one_admission() {
        let dir = TestDir::new();
        let (job, _) = fixture();
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            let run = || {
                let store = LocalReceiptStore::open(&dir.0).unwrap();
                barrier.wait();
                store.claim_initial(&job).unwrap()
            };
            let a = scope.spawn(run);
            let b = scope.spawn(run);
            let results = [a.join().unwrap(), b.join().unwrap()];
            assert_eq!(
                results
                    .iter()
                    .filter(|&&r| r == InitialClaim::Acquired)
                    .count(),
                1
            );
            assert_eq!(
                results
                    .iter()
                    .filter(|&&r| r == InitialClaim::PreviouslyClaimed)
                    .count(),
                1
            );
        });
    }

    #[test]
    fn corrupt_claim_is_not_replaced_or_reissued() {
        let dir = TestDir::new();
        let (job, _) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        let path = dir
            .0
            .join(format!(".claim-{}", DeliveryReceiptKey::for_job(&job)));
        fs::write(&path, b"partial").unwrap();
        assert!(matches!(
            store.claim_initial(&job),
            Err(StoreError::InvalidRecord)
        ));
        assert_eq!(fs::read(path).unwrap(), b"partial");
    }

    #[test]
    fn receipt_without_claim_denies_initial_dispatch() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        store.record(&job, &receipt).unwrap();
        assert_eq!(
            store.claim_initial(&job).unwrap(),
            InitialClaim::TerminalRecorded
        );
    }

    #[test]
    fn refuses_symlink_record_and_nonprivate_directory() {
        let dir = TestDir::new();
        let (job, receipt) = fixture();
        let store = LocalReceiptStore::open(&dir.0).unwrap();
        let outside = dir.0.join("unrelated");
        fs::write(&outside, b"untouched").unwrap();
        std::os::unix::fs::symlink(&outside, store.path_for(&job).unwrap()).unwrap();
        assert!(store.get(&job).is_err());
        assert!(store.record(&job, &receipt).is_err());
        assert_eq!(fs::read(outside).unwrap(), b"untouched");
        fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            LocalReceiptStore::open(&dir.0),
            Err(StoreError::InvalidDirectory)
        ));
    }
}
