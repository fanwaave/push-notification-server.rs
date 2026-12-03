//! Insert-once terminal evidence on a trusted, private local Unix filesystem.
//! Not a dispatch claim, distributed lock, or provider-authentication mechanism.
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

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

const CLAIM_BYTES: &[u8] = b"initial-dispatch:v1\n";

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
        let receipt_path = self.path_for(job)?;
        let key = receipt_path.file_name().ok_or(StoreError::InvalidRecord)?;
        let path = self.root.join(format!(".claim-{}", key.to_string_lossy()));
        if self.get(job)?.is_some() {
            return Ok(InitialClaim::TerminalRecorded);
        }
        if self.read_claim(&path)? {
            return Ok(InitialClaim::PreviouslyClaimed);
        }
        let (staging, mut file) = self.create_staging()?;
        // HOT-PATH (imperative by design): sync the reservation before
        // publishing it; only the successful exclusive link wins admission.
        let claimed = (|| {
            file.write_all(CLAIM_BYTES)?;
            file.sync_all()?;
            match fs::hard_link(&staging, &path) {
                Ok(()) => {
                    self.directory.sync_all()?;
                    Ok(InitialClaim::Acquired)
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    if !self.read_claim(&path)? {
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

    fn read_claim(&self, path: &Path) -> Result<bool, StoreError> {
        let meta = match fs::symlink_metadata(path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if !meta.is_file() || meta.len() != CLAIM_BYTES.len() as u64 {
            return Err(StoreError::InvalidRecord);
        }
        let mut bytes = Vec::new();
        File::open(path)?
            .take(CLAIM_BYTES.len() as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes != CLAIM_BYTES {
            return Err(StoreError::InvalidRecord);
        }
        self.directory.sync_all()?;
        Ok(true)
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
