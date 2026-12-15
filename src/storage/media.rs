//! Owned media reservations, publication, upload leases and retention.

use super::{
    DeliveryRoutePolicy, EventPart, IncidentId, PreflightError, Storage, StorageError,
    StoragePreflight, StorageRole, database_name, preflight::require_private_directory,
};
use crate::{
    config::{HOSTED_VIDEO_LIMIT_BYTES, MAX_ARCHIVE_WORKERS, Settings},
    delivery::{DeliveryNotice, DeliverySignal, SourceKind},
    orchestrator::{ActorId, DesiredState, RouteId},
    transfer::{Cancellation, Workspace},
};
use rusqlite::{Connection, OptionalExtension, Row};
use std::{
    collections::{BTreeMap, HashMap},
    ffi::CString,
    fmt, fs,
    fs::{File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Take, Write},
    mem::MaybeUninit,
    os::{
        fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd},
        unix::{
            ffi::OsStrExt,
            fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

mod retention;
pub use retention::ExpiryNotice;
use retention::{CleanupCursors, LAST_MEDIA, Sweep};
mod checkpoints;
pub(crate) use checkpoints::{DeliverySelection, PendingSource};
mod owned_preview;
pub use owned_preview::{OwnedPreviewInput, OwnedPreviewRequest, PreviewCustody};
mod producer;
pub use producer::MediaProducer;
use producer::PreviewReservation;
mod recording_grants;
#[cfg(test)]
pub(crate) use recording_grants::FAIL_FENCE_READ;
#[cfg(test)]
pub(crate) use recording_grants::tests::rollover_full_middle_journal_does_not_stop_later_publication;
pub(crate) use recording_grants::{
    ArchiveParent, FileVersion, Handoff, HandoffInputs, HandoffVerification, OutputDigest,
    ValidatedOutput,
};
pub use recording_grants::{
    JournalWriter, RecordingAllocation, RecordingCheckpoint, RecordingGrant, RecordingLimits,
    RecordingStart, RecordingState, TransferReservation, TransferWriter,
};
mod scheduler;
pub(crate) use scheduler::{AdmissionPass, FileCandidate, Maintenance};
mod startup;
pub(crate) use startup::StartupAdmission;
pub use startup::{StartupProgress, StartupReplay};

const BATCH: i64 = 32;
const MAX_RECOVERY_FAILURES: usize = 32;
const MAX_SPOOL_WRITERS: i64 = 128;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaError {
    State(StorageError),
    File,
    Unavailable,
    Cancelled,
    Pressure,
}

impl fmt::Display for MediaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::State(error) => error.fmt(f),
            Self::File => f.write_str("owned media filesystem operation failed"),
            Self::Unavailable => f.write_str("media operation is unavailable"),
            Self::Cancelled => f.write_str("media operation was cancelled"),
            Self::Pressure => f.write_str("media storage capacity is exhausted"),
        }
    }
}

impl std::error::Error for MediaError {}

impl From<StorageError> for MediaError {
    fn from(error: StorageError) -> Self {
        Self::State(error)
    }
}

impl From<PreflightError> for MediaError {
    fn from(error: PreflightError) -> Self {
        Self::State(error.into())
    }
}

impl From<rusqlite::Error> for MediaError {
    fn from(error: rusqlite::Error) -> Self {
        Self::State(error.into())
    }
}

impl From<io::Error> for MediaError {
    fn from(error: io::Error) -> Self {
        match error.raw_os_error() {
            Some(libc::ENOSPC | libc::EDQUOT) => Self::Pressure,
            _ => Self::File,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MediaId(i64);
impl MediaId {
    pub(crate) fn revision(self) -> u64 {
        self.0 as u64
    }

    pub(crate) fn previous(self) -> Option<Self> {
        (self.0 > 1).then(|| Self(self.0 - 1))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MediaJobId(i64);

impl MediaJobId {
    pub(crate) fn number(self) -> i64 {
        self.0
    }
}

impl fmt::Display for MediaJobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryFailure {
    pub media: MediaId,
    pub error: MediaError,
    pub transition: RecoveryTransition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryTransition {
    Publication,
    Retirement,
    PreviewDeletion,
    PreviewVerification,
    Recording,
    ArchivePreviewCleanup,
}

/// The recorder's assessment after storage has replayed accepted publications.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreviewRecovery {
    Recoverable,
    Unrecoverable,
}

/// Reservation-scoped handles. A failed growth leaves previous handles valid.
pub struct WriteGrant {
    pub source: MediaWriter,
    pub output: Option<MediaWriter>,
}

/// An owned file with a fixed byte ceiling. Writes cannot create holes.
/// Rewriting blocks, including a partial tail, requires fresh headroom.
pub struct MediaWriter {
    file: Arc<File>,
    limit: u64,
    key: (MediaId, WriterFile),
    space: Arc<Mutex<WriteSpace>>,
    budget: WriterBudget,
    exclusive: bool,
    protected_prefix: u64,
    invalidate_output: bool,
    handoff_claim: Option<SourceClaim>,
    #[cfg(test)]
    max_write: usize,
    preview_transfer_blocks: Option<u128>,
    _held: Arc<()>,
    _owner: Arc<StoreOwner>,
}

impl MediaWriter {
    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// Shorten an owned output without creating holes or changing its cursor.
    pub fn truncate(&mut self, length: u64) -> io::Result<()> {
        if !self.exclusive || self.key.1 != WriterFile::Output || self.handoff_claim.is_some() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let mut space = self.space.lock().map_err(|_| io::ErrorKind::Other)?;
        let metadata = self.file.metadata()?;
        if metadata.nlink() != 1 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        if length > metadata.len().min(self.limit) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        if length == metadata.len() {
            return Ok(());
        }
        invalidate_output(&mut self.invalidate_output, &space.failure_db, self.key.0)?;
        let tracked = space.files.get_mut(&self.key).ok_or(io::ErrorKind::Other)?;
        tracked.placed = 0;
        tracked.dirty = true;
        self.file.set_len(length)
    }

    pub fn sync_all(&self) -> io::Result<()> {
        self.sync_all_checked(&|| false)
    }

    pub(crate) fn sync_all_checked(&self, cancelled: &impl Fn() -> bool) -> io::Result<()> {
        let mut space = self.space.lock().map_err(|_| io::ErrorKind::Other)?;
        if let Some(claim) = &self.handoff_claim {
            return space.handoff_sync_checked(self.key, &self.file, claim, cancelled);
        }
        space.sync_writer(self.key, &self.file)
    }
}

impl Read for MediaWriter {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.file).read(buf)
    }
}

impl Seek for MediaWriter {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        (&*self.file).seek(position)
    }
}

impl MediaWriter {
    fn write_bounded(&mut self, buf: &[u8], limit: u64) -> io::Result<usize> {
        self.write_bounded_checked(buf, limit, &|| false)
    }

    pub(crate) fn write_checked(
        &mut self,
        buf: &[u8],
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<usize> {
        self.write_bounded_checked(buf, self.limit, cancelled)
    }

    fn write_bounded_checked(
        &mut self,
        buf: &[u8],
        limit: u64,
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<usize> {
        let check = || producer::check_cancelled(cancelled).map_err(io::Error::other);
        check()?;
        if buf.is_empty() {
            return Ok(0);
        }
        let mut space = self.space.lock().map_err(|_| io::ErrorKind::Other)?;
        let mut file = &*self.file;
        check()?;
        let position = file.stream_position()?;
        if buf.len() as u64 > limit.saturating_sub(position) {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        if position < self.protected_prefix {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let metadata = self.file.metadata()?;
        check()?;
        if self.exclusive && metadata.nlink() != 1 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let length = metadata.len();
        if position > length {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let unit = self.budget.unit;
        // Appending into a partial block can also replace a COW extent.
        if position < rounded(length, unit) {
            if let Some(claim) = &self.handoff_claim
                && space
                    .files
                    .get(&self.key)
                    .is_some_and(|tracked| tracked.dirty)
            {
                space.handoff_sync_checked(self.key, &self.file, claim, cancelled)?;
                check()?;
            }
            space.settle_checked(Some(self.key.0), cancelled)?;
            let needed = if position == length || self.key.1 != WriterFile::Source || self.exclusive
            {
                let end = position + buf.len() as u64;
                let replaced = rounded(end.min(length), unit) - position / unit * unit;
                // The transient block covers one replacement. Any additional
                // replacements require fresh space beyond all other grants.
                let extra = replaced.saturating_sub(unit);
                let idle_transfers = if extra == 0 {
                    0
                } else {
                    space.idle_transfer_blocks(unit)
                };
                space.reserved - space.placed() + u128::from(extra) + idle_transfers
            } else {
                space.reserved - space.owned_placed()
            };
            let capture = space.capture_headroom(unit).map_err(io::Error::other)?;
            let fits = if let Some(transfer_blocks) = self.preview_transfer_blocks
                && position == length
                && space.transfer_slots & !1 != 0
            {
                let placed = space
                    .files
                    .get(&self.key)
                    .ok_or(io::ErrorKind::Other)?
                    .placed;
                let needed = grant_blocks(self.limit, 0, 0, unit) - u128::from(placed);
                space.fits_preview_capture(&self.budget, needed + capture, transfer_blocks)
            } else {
                space.fits(&self.budget, needed + capture)
            }
            .map_err(io::Error::other)?;
            if !fits {
                return Err(io::Error::from_raw_os_error(libc::ENOSPC));
            }
        } else if space
            .files
            .get(&self.key)
            .is_some_and(|tracked| tracked.failed)
        {
            space.settle_checked(Some(self.key.0), cancelled)?;
        }
        check()?;
        invalidate_output(&mut self.invalidate_output, &space.failure_db, self.key.0)?;
        space
            .files
            .get_mut(&self.key)
            .ok_or(io::ErrorKind::Other)?
            .dirty = true;
        #[cfg(test)]
        let buf = &buf[..buf.len().min(self.max_write)];
        if let Some(claim) = &self.handoff_claim {
            return space.handoff_write(self.key, &self.file, claim, buf, cancelled);
        }
        file.write(buf)
    }
}

impl Write for MediaWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_bounded(buf, self.limit)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.file).flush()
    }
}
/// A single upload attempt. Drop it after the bounded send terminates.
pub struct UploadLease {
    file: Option<Take<File>>,
    recorder_archive: Option<FileVersion>,
    byte_len: u64,
    job: MediaJobId,
    deadline: Instant,
    held: Option<Arc<AtomicBool>>,
    owner: Arc<StoreOwner>,
    delivery_signal: Weak<DeliverySignal>,
}

impl Drop for UploadLease {
    fn drop(&mut self) {
        drop(self.file.take());
        drop(self.held.take());
        if let Some(signal) = self.delivery_signal.upgrade() {
            signal.wake();
        }
    }
}

impl UploadLease {
    pub fn byte_len(&self) -> u64 {
        self.byte_len
    }

    pub(crate) fn file(&self) -> Option<&File> {
        self.file.as_ref().map(Take::get_ref)
    }

    pub(crate) fn recorder_archive(&self) -> Option<FileVersion> {
        self.recorder_archive
    }

    pub(crate) fn recorder_archive_current(&self) -> bool {
        self.recorder_archive
            .zip(self.file())
            .is_some_and(|(version, file)| FileVersion::read(file).is_ok_and(|now| now == version))
    }

    pub(crate) fn identity(&self) -> Weak<AtomicBool> {
        Arc::downgrade(self.held.as_ref().expect("live lease"))
    }

    pub(crate) fn set_receipt_pending(&self, pending: bool) {
        self.held
            .as_ref()
            .expect("live lease")
            .store(pending, Ordering::Release);
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }
}

impl Read for UploadLease {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if Instant::now() >= self.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let file = self.file.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        let read = file.read(buf)?;
        if read == 0 && !buf.is_empty() && file.limit() != 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(read)
    }
}

impl Seek for UploadLease {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        if Instant::now() >= self.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let file = self.file.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        let offset = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(delta) => (self.byte_len - file.limit()).checked_add_signed(delta),
            SeekFrom::End(delta) => self.byte_len.checked_add_signed(delta),
        }
        .filter(|&offset| offset <= self.byte_len)
        .ok_or(io::ErrorKind::InvalidInput)?;
        file.get_mut().seek(SeekFrom::Start(offset))?;
        file.set_limit(self.byte_len - offset);
        Ok(offset)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Volume {
    Archive,
    Spool,
}

struct Budget {
    path: PathBuf,
    directory: Arc<File>,
    key: (u64, u64),
    pool: Pool,
    unit: u64,
    cap: Option<u64>,
}

#[derive(Clone)]
struct WriterBudget {
    directory: Arc<File>,
    pool: usize,
    unit: u64,
    floor: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum WriterFile {
    Source,
    Output,
    Journal,
}

impl WriterFile {
    const ALL: [Self; 3] = [Self::Source, Self::Output, Self::Journal];

    fn code(self) -> i64 {
        match self {
            Self::Source => 1,
            Self::Output => 2,
            Self::Journal => 3,
        }
    }
}

struct TrackedFile {
    file: Arc<File>,
    unit: u64,
    ceiling: u64,
    placed: u64,
    dirty: bool,
    owned: bool,
    handoff: bool,
    failed: bool,
    failure: Option<WritebackFailure>,
    #[cfg(test)]
    fail_sync: bool,
}

struct WritebackFailure {
    kind: io::ErrorKind,
    os_code: Option<i32>,
    pending: bool,
    persisted: bool,
}

impl WritebackFailure {
    fn error(&self) -> io::Error {
        self.os_code
            .map_or_else(|| self.kind.into(), io::Error::from_raw_os_error)
    }
}

impl TrackedFile {
    fn record_failure(&mut self, error: &io::Error, pending: bool) {
        self.placed = 0;
        self.dirty = true;
        self.failed = true;
        self.failure.get_or_insert(WritebackFailure {
            kind: error.kind(),
            os_code: error.raw_os_error(),
            pending,
            persisted: false,
        });
    }

    fn persist_failure(&mut self, db: &Connection, id: MediaId) -> io::Result<()> {
        if let Some(failure) = &mut self.failure
            && !failure.persisted
        {
            persist_writeback_failure(db, id)?;
            failure.persisted = true;
        }
        Ok(())
    }

    fn check_sync(&self) -> io::Result<()> {
        #[cfg(test)]
        if self.fail_sync {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        Ok(())
    }

    fn observe_placed(&self) -> io::Result<u64> {
        self.check_sync()?;
        self.file.sync_data()?;
        self.placed_blocks()
    }

    fn placed_blocks(&self) -> io::Result<u64> {
        observed_blocks(&self.file, self.unit, self.ceiling)
    }
}

fn observed_blocks(file: &File, unit: u64, ceiling: u64) -> io::Result<u64> {
    let metadata = file.metadata()?;
    let blocks = metadata.blocks().saturating_mul(512) / unit;
    Ok((blocks * unit)
        .min(rounded(metadata.len(), unit))
        .min(ceiling))
}

struct WriteSpace {
    failure_db: Connection,
    reserved: u128,
    transfer_blocks: HashMap<(u64, u64), u64>,
    files: HashMap<(MediaId, WriterFile), TrackedFile>,
    transfer_slots: u16,
    shared_transfer: Option<TransferBudget>,
    preview_capture: u64,
    // Unspent headroom backed by a hosted archive admission. Publication of
    // a preview does not replenish it. A new archive can fund another window.
    protected_capture: u128,
    capture_epoch: u64,
    anonymous_transfer_bytes: u64,
    transfer_placed: HashMap<u32, Arc<AtomicU64>>,
    transfer_directories: HashMap<u32, (u128, u128)>,
    pending_spool_growth: HashMap<MediaId, u64>,
    pending_owned_preview: Option<(IncidentId, u64, u64, PreviewReservation)>,
    live_preview_placed: HashMap<IncidentId, u64>,
    #[cfg(test)]
    available_override: Option<u64>,
    #[cfg(test)]
    fail_workspace_open: bool,
    #[cfg(test)]
    publication_sync_blocker: Option<Connection>,
    _owner: Arc<StoreOwner>,
    #[cfg(test)]
    fail_next_handoff_sync: Option<(WriterFile, i32)>,
    #[cfg(test)]
    fail_stop_fences: usize,
}

impl WriteSpace {
    fn new(failure_db: Connection, owner: &Arc<StoreOwner>, preview_capture: u64) -> Self {
        Self {
            failure_db,
            #[cfg(test)]
            fail_next_handoff_sync: None,
            #[cfg(test)]
            fail_stop_fences: 0,
            reserved: 0,
            transfer_blocks: HashMap::new(),
            transfer_slots: 0,
            shared_transfer: None,
            preview_capture,
            protected_capture: 0,
            capture_epoch: 0,
            anonymous_transfer_bytes: 0,
            transfer_placed: HashMap::new(),
            transfer_directories: HashMap::new(),
            pending_spool_growth: HashMap::new(),
            pending_owned_preview: None,
            live_preview_placed: HashMap::new(),
            files: HashMap::new(),
            #[cfg(test)]
            available_override: None,
            #[cfg(test)]
            fail_workspace_open: false,
            #[cfg(test)]
            publication_sync_blocker: None,
            _owner: Arc::clone(owner),
        }
    }

    fn track(
        &mut self,
        key: (MediaId, WriterFile),
        file: &Arc<File>,
        unit: u64,
        limit: u64,
        owned: bool,
    ) {
        let ceiling = rounded(limit, unit);
        self.files
            .entry(key)
            .or_insert_with(|| TrackedFile {
                file: Arc::clone(file),
                unit,
                ceiling,
                placed: 0,
                dirty: true,
                owned,
                handoff: false,
                failed: false,
                failure: None,
                #[cfg(test)]
                fail_sync: false,
            })
            .ceiling = ceiling;
    }

    fn settle(&mut self, current: Option<MediaId>) -> io::Result<()> {
        self.settle_checked(current, &|| false)
    }

    fn settle_checked(
        &mut self,
        current: Option<MediaId>,
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<()> {
        let check = || producer::check_cancelled(cancelled).map_err(io::Error::other);
        check()?;
        if let Some(id) = current {
            self.report_pending_failure(id)?;
        }
        let mut failure = None;
        for (&(media, _), tracked) in &mut self.files {
            if tracked.handoff {
                continue;
            }
            check()?;
            tracked.persist_failure(&self.failure_db, media)?;
            if !tracked.dirty || (tracked.failed && Some(media) != current) {
                continue;
            }
            let guarded = tracked.failure.is_none();
            if guarded && !begin_writeback_check(&self.failure_db, media)? {
                tracked.placed = 0;
                if Some(media) == current {
                    failure.get_or_insert_with(writeback_unverified);
                }
                continue;
            }
            tracked.placed = 0;
            match tracked.observe_placed() {
                Ok(placed) => {
                    if guarded {
                        finish_writeback_check(&self.failure_db, media)?;
                    }
                    if guarded || !tracked.owned {
                        tracked.placed = placed;
                    }
                    tracked.dirty = false;
                    tracked.failed = false;
                }
                Err(error) => {
                    tracked.record_failure(&error, Some(media) != current);
                    tracked.persist_failure(&self.failure_db, media)?;
                    if Some(media) == current {
                        failure.get_or_insert(error);
                    }
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    fn sync_writer(&mut self, key: (MediaId, WriterFile), file: &File) -> io::Result<()> {
        self.report_pending_failure(key.0)?;
        let tracked = self.files.get_mut(&key).ok_or(io::ErrorKind::Other)?;
        tracked.persist_failure(&self.failure_db, key.0)?;
        let guarded = tracked.failure.is_none();
        if guarded && !begin_writeback_check(&self.failure_db, key.0)? {
            return Err(writeback_unverified());
        }
        if let Err(error) = tracked.check_sync().and_then(|()| file.sync_all()) {
            tracked.record_failure(&error, false);
            tracked.persist_failure(&self.failure_db, key.0)?;
            return Err(error);
        }
        if guarded {
            finish_writeback_check(&self.failure_db, key.0)?;
        }
        Ok(())
    }

    fn report_pending_failure(&mut self, id: MediaId) -> io::Result<()> {
        for key in WriterFile::ALL.map(|kind| (id, kind)) {
            if let Some(tracked) = self.files.get_mut(&key) {
                tracked.persist_failure(&self.failure_db, id)?;
                if let Some(failure) = &mut tracked.failure
                    && failure.pending
                {
                    failure.pending = false;
                    return Err(failure.error());
                }
            }
        }
        Ok(())
    }

    fn sync_staging(&mut self, id: MediaId, files: &[(WriterFile, &File)]) -> io::Result<()> {
        self.sync_staging_checked(id, files, &|| false)
    }

    fn sync_staging_checked(
        &mut self,
        id: MediaId,
        files: &[(WriterFile, &File)],
        cancelled: &impl Fn() -> bool,
    ) -> io::Result<()> {
        // A later successful sync does not establish that the earlier failed
        // writeback reached disk. Keep the staging ineligible for publication.
        let keys = WriterFile::ALL.map(|kind| (id, kind));
        for key in keys {
            if let Some(tracked) = self.files.get_mut(&key) {
                tracked.persist_failure(&self.failure_db, id)?;
                if let Some(failure) = &tracked.failure {
                    return Err(failure.error());
                }
            }
        }
        if cancelled() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        if !begin_writeback_check(&self.failure_db, id)? {
            return Err(writeback_unverified());
        }
        let mut observed = [0; WriterFile::ALL.len()];
        for (key, placed) in keys.into_iter().zip(&mut observed) {
            if cancelled() {
                finish_writeback_check(&self.failure_db, id)?;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if let Some(tracked) = self.files.get_mut(&key) {
                tracked.placed = 0;
                let result = tracked.check_sync().and_then(|()| tracked.file.sync_all());
                let result = result.and_then(|()| {
                    if tracked.owned {
                        tracked.placed_blocks()
                    } else {
                        Ok(0)
                    }
                });
                match result {
                    Ok(blocks) => *placed = blocks,
                    Err(error) => {
                        tracked.record_failure(&error, false);
                        tracked.persist_failure(&self.failure_db, id)?;
                        return Err(error);
                    }
                }
            }
        }
        for &(kind, file) in files {
            if cancelled() {
                finish_writeback_check(&self.failure_db, id)?;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.files.contains_key(&(id, kind)) {
                continue;
            }
            #[cfg(test)]
            let result = if let Some(blocker) = &self.publication_sync_blocker {
                blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
                Err(writeback_unverified())
            } else {
                file.sync_all()
            };
            #[cfg(not(test))]
            let result = file.sync_all();
            if let Err(error) = result {
                persist_writeback_failure(&self.failure_db, id)?;
                return Err(error);
            }
        }
        finish_writeback_check(&self.failure_db, id)?;
        for (key, placed) in keys.into_iter().zip(observed) {
            if let Some(tracked) = self.files.get_mut(&key) {
                tracked.dirty = false;
                tracked.placed = placed;
            }
        }
        Ok(())
    }

    fn spool_usage(&self, protect_capture: bool) -> Result<(u128, u64), MediaError> {
        // Read durable use and every provisional writer in one snapshot.
        // A writer may have committed while file setup ran outside this lock.
        let snapshot = self.failure_db.unchecked_transaction()?;
        let usage = self.spool_usage_in(&snapshot, protect_capture)?;
        snapshot.commit()?;
        Ok(usage)
    }

    fn spool_usage_in(
        &self,
        snapshot: &Connection,
        protect_capture: bool,
    ) -> Result<(u128, u64), MediaError> {
        let (used, mut captured): (u64, u64) = snapshot.query_row(
            "SELECT bytes, CASE WHEN ? THEN (
                SELECT coalesce(sum(source_bytes), 0) FROM media
                WHERE automatic_preview = 1 AND phase = 'writing'
             ) + (
                SELECT coalesce(sum(r.source_limit), 0)
                FROM live_preview_reservations s JOIN owned_preview_requests r USING (incident)
                WHERE s.producer_bytes > 0
             ) + (
                SELECT coalesce(sum(source_credit), 0) FROM live_preview_handoffs WHERE funded = 1
             ) ELSE 0 END FROM media_usage WHERE spool = 1",
            [protect_capture],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let mut used = u128::from(used) + u128::from(self.anonymous_transfer_bytes);
        let mut pending = snapshot
            .prepare_cached("SELECT source_bytes, automatic_preview FROM media WHERE id = ?")?;
        for (&id, &target) in &self.pending_spool_growth {
            let (saved, preview): (u64, bool) =
                pending.query_row([id.0], |row| Ok((row.get(0)?, row.get(1)?)))?;
            let growth = target.saturating_sub(saved);
            used += u128::from(growth);
            if protect_capture && preview {
                captured = captured.saturating_add(growth);
            }
        }
        drop(pending);
        if let Some((incident, bytes, source, kind)) = self.pending_owned_preview {
            let committed: bool =
                snapshot.query_row(kind.committed_sql(), [incident.0], |row| row.get(0))?;
            if !committed {
                used += u128::from(bytes);
                if protect_capture {
                    captured = captured.saturating_add(source);
                }
            }
        }
        Ok((used, captured))
    }

    fn capture_headroom(&self, unit: u64) -> Result<u128, MediaError> {
        if self.transfer_slots & !1 == 0 {
            return Ok(0);
        }
        let (_, captured) = self.spool_usage(true)?;
        Ok(grant_blocks(self.preview_capture, 0, 0, unit)
            - grant_blocks(captured.min(self.preview_capture), 0, 0, unit))
    }

    fn transfer_placed(&self) -> u128 {
        self.transfer_blocks.values().copied().map(u128::from).sum()
    }

    fn preview_placed(&self) -> u128 {
        self.live_preview_placed
            .values()
            .copied()
            .map(u128::from)
            .sum()
    }

    fn owned_placed(&self) -> u128 {
        self.files
            .values()
            .filter(|file| file.owned && file.failure.is_none())
            .map(|file| u128::from(file.placed))
            .sum::<u128>()
            + self.transfer_placed()
            + self.preview_placed()
    }

    fn placed(&self) -> u128 {
        self.files
            .values()
            .map(|tracked| u128::from(tracked.placed))
            .sum::<u128>()
            + self.transfer_placed()
            + self.preview_placed()
    }

    fn idle_transfer_blocks(&self, unit: u64) -> u128 {
        self.shared_transfer.map_or(0, |transfer| {
            transfer.blocks(unit) * (transfer.slots() - charged_transfer_slots(self.transfer_slots))
        })
    }

    fn fits(&self, budget: &WriterBudget, needed: u128) -> Result<bool, MediaError> {
        // Owners publish observed allocations before we sample free space.
        // They clear the credit under this mutex before closing a candidate.
        let placed: u128 = self
            .transfer_placed
            .values()
            .map(|placed| u128::from(placed.load(Ordering::Acquire)))
            .sum();
        Ok(u128::from(self.available(budget)?)
            >= u128::from(budget.floor) + needed - placed - self.placed_transfer_directories())
    }

    fn available(&self, budget: &WriterBudget) -> Result<u64, MediaError> {
        #[cfg(test)]
        if let Some(available) = self.available_override {
            return Ok(available);
        }
        Ok(available_space(&budget.directory)?.0)
    }

    fn fits_preview_capture(
        &self,
        budget: &WriterBudget,
        needed: u128,
        transfer_blocks: u128,
    ) -> Result<bool, MediaError> {
        let idle_transfer = if self.transfer_slots & 1 == 0 {
            transfer_blocks
        } else {
            0
        };
        Ok(
            u128::from(self.available(budget)?)
                >= u128::from(budget.floor) + needed + idle_transfer,
        )
    }

    fn placed_transfer_directories(&self) -> u128 {
        let slots: u128 = self
            .transfer_directories
            .values()
            .map(|&(slot, _)| slot)
            .sum();
        let root = self
            .transfer_directories
            .values()
            .map(|&(_, root)| root)
            .max()
            .unwrap_or(0);
        slots + root
    }
}

/// Automatic preparation uses independently admitted archive and preview slots.
#[derive(Clone, Copy)]
pub enum TransferLane {
    Preview,
    Archive,
}

impl TransferLane {
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Preview => 0,
            Self::Archive => 1,
        }
    }
}

// Bit zero is the preview slot. Its budget is charged whenever an archive
// is admitted, including while the preview slot is idle.
fn charged_transfer_slots(occupied: u16) -> u128 {
    u128::from(occupied.count_ones() + u32::from(occupied != 0 && occupied & 1 == 0))
}

/// Shares MediaStorage's durable spool accounting and filesystem pool.
#[derive(Clone)]
pub struct TransferSpool {
    space: TransferSpace,
    budget: WriterBudget,
    transfer: TransferBudget,
    owner: Weak<StoreOwner>,
}

#[derive(Clone)]
enum TransferSpace {
    Standalone(Arc<Mutex<WriteSpace>>),
    Checked(Weak<Mutex<WriteSpace>>),
}

impl TransferSpace {
    fn upgrade(&self) -> Option<Arc<Mutex<WriteSpace>>> {
        match self {
            Self::Standalone(space) => Some(Arc::clone(space)),
            Self::Checked(space) => space.upgrade(),
        }
    }

    #[cfg(test)]
    fn standalone(&self) -> &Mutex<WriteSpace> {
        match self {
            Self::Standalone(space) => space,
            Self::Checked(_) => panic!("expected standalone transfer space"),
        }
    }
}

#[derive(Clone, Copy)]
struct TransferBudget {
    cap: u64,
    live_preview_minimum: u64,
    payload: u64,
    preview_capture: u64,
    archive_workers: u32,
}

#[derive(Default)]
struct CaptureHeadroom {
    remaining: u128,
    consumed: u128,
}

impl TransferBudget {
    fn blocks(self, unit: u64) -> u128 {
        // One candidate at a time, plus its private directory and the
        // workspace parent's directory allocation.
        grant_blocks(self.payload, 0, 0, unit) + 2 * u128::from(unit)
    }

    fn slots(self) -> u128 {
        u128::from(self.archive_workers + 1)
    }

    /// Check the logical cap and account for incoming preview growth.
    fn admit_spool(
        self,
        space: &WriteSpace,
        slots: u16,
        spool_growth: u64,
        preview_growth: Option<u64>,
        unit: u64,
    ) -> Result<CaptureHeadroom, MediaError> {
        // A preview transfer consumes the reserved slot. It can proceed
        // after publication moves capture bytes into durable usage.
        let protect_capture = slots & !1 != 0 && preview_growth.is_some();
        self.admit_spool_with_usage(
            space,
            slots,
            spool_growth,
            preview_growth,
            unit,
            space.spool_usage(protect_capture)?,
        )
    }

    fn admit_spool_with_usage(
        self,
        space: &WriteSpace,
        slots: u16,
        spool_growth: u64,
        preview_growth: Option<u64>,
        unit: u64,
        (used, captured): (u128, u64),
    ) -> Result<CaptureHeadroom, MediaError> {
        let protect_capture = slots & !1 != 0 && preview_growth.is_some();
        let captured = captured.min(self.preview_capture);
        let captured_after = captured
            .saturating_add(preview_growth.unwrap_or_default())
            .min(self.preview_capture);
        let capture = if protect_capture {
            self.preview_capture - captured_after
        } else {
            0
        };
        // A fresh grant must leave space for every configured lane. A
        // transfer uses its live slot and preserves the preview allowance.
        let charged = if spool_growth != 0 && space.shared_transfer.is_some() {
            self.slots()
        } else {
            charged_transfer_slots(slots)
        };
        let transfers = u128::from(self.payload) * charged;
        let total = used + u128::from(spool_growth) + transfers + u128::from(capture);
        if total > u128::from(self.cap) {
            return Err(MediaError::Pressure);
        }
        if protect_capture {
            let before = grant_blocks(captured, 0, 0, unit);
            let after = grant_blocks(captured_after, 0, 0, unit);
            Ok(CaptureHeadroom {
                remaining: grant_blocks(self.preview_capture, 0, 0, unit) - after,
                consumed: after - before,
            })
        } else {
            Ok(CaptureHeadroom::default())
        }
    }
}

impl TransferSpool {
    pub(crate) fn is_ready(&self) -> bool {
        self.owner
            .upgrade()
            .is_some_and(|owner| self.admitted(&owner))
    }

    fn admitted(&self, owner: &StoreOwner) -> bool {
        owner.workspaces_recovered.load(Ordering::Acquire)
            && (matches!(self.space, TransferSpace::Standalone(_))
                || owner.admission.delivery_ready())
    }

    pub(crate) fn shares_owner(&self, store: &MediaStorage) -> bool {
        self.owner
            .upgrade()
            .is_some_and(|owner| Arc::ptr_eq(&owner, &store.owner))
    }

    pub(crate) fn protect_shared_workspace(&self) -> Result<(), MediaError> {
        self.space
            .upgrade()
            .ok_or(MediaError::Unavailable)?
            .lock()
            .map_err(|_| MediaError::File)?
            .shared_transfer = Some(self.transfer);
        Ok(())
    }

    pub(crate) fn reserve_shared(
        &self,
        lane: TransferLane,
        expires_at: Instant,
    ) -> Result<TransferReservation, MediaError> {
        self.reserve(lane, expires_at, Cancellation::default())
            .map(TransferReservation::hosted)
    }

    pub(crate) fn payload_budget(&self) -> u64 {
        self.transfer.payload
    }

    #[cfg(test)]
    pub(crate) fn reserved_filesystem_bytes(&self) -> u128 {
        self.space.standalone().lock().unwrap().reserved
    }

    #[cfg(test)]
    pub(crate) fn fail_next_workspace_open(&self) {
        self.space
            .upgrade()
            .unwrap()
            .lock()
            .unwrap()
            .fail_workspace_open = true;
    }

    #[cfg(test)]
    pub(crate) fn workspace_filesystem_boundary(&self) -> (u64, u64) {
        (
            self.budget.floor + self.transfer.blocks(self.budget.unit) as u64,
            self.budget.unit,
        )
    }

    #[cfg(test)]
    pub(crate) fn is_workspace_protected(&self) -> bool {
        self.space
            .upgrade()
            .unwrap()
            .lock()
            .unwrap()
            .shared_transfer
            .is_some()
    }

    #[cfg(test)]
    pub(crate) fn set_workspace_available(&self, bytes: u64) {
        self.space
            .upgrade()
            .unwrap()
            .lock()
            .unwrap()
            .available_override = Some(bytes);
    }

    /// Reserve the full output budget before creating the private workspace.
    pub fn reserve(
        &self,
        lane: TransferLane,
        expires_at: Instant,
        cancellation: Cancellation,
    ) -> Result<Workspace, MediaError> {
        self.reserve_with(lane, expires_at, cancellation, |path| {
            #[cfg(test)]
            if std::mem::take(
                &mut self
                    .space
                    .upgrade()
                    .unwrap()
                    .lock()
                    .unwrap()
                    .fail_workspace_open,
            ) {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            open_workspace_directory(path)
        })
    }

    fn reserve_with(
        &self,
        lane: TransferLane,
        expires_at: Instant,
        cancellation: Cancellation,
        open_slot: impl FnOnce(&Path) -> io::Result<File>,
    ) -> Result<Workspace, MediaError> {
        let mut charge = self.admit(lane)?;
        let root_path = descriptor_path(&self.budget.directory).join("transfer-workspaces");
        create_workspace_directory(&root_path)?;
        let root = open_workspace_directory(&root_path)?;
        let path = workspace_path(&root, charge.slot);
        fs::DirBuilder::new().mode(0o700).create(&path)?;
        charge.directory = Some((root, path.clone()));
        let directory = open_slot(&path)?;
        let placed = |file: &File| -> io::Result<u128> {
            Ok(u128::from(
                (file.metadata()?.blocks().saturating_mul(512)).min(self.budget.unit),
            ))
        };
        let root = &charge.directory.as_ref().unwrap().0;
        let allocated = (placed(&directory)?, placed(root)?);
        charge
            .space
            .lock()
            .map_err(|_| MediaError::File)?
            .transfer_directories
            .insert(charge.slot, allocated);
        Ok(Workspace::reserved(
            directory,
            self.transfer.payload,
            expires_at,
            cancellation,
            charge,
        ))
    }

    fn admit(&self, lane: TransferLane) -> Result<TransferCharge, MediaError> {
        let owner = self.owner.upgrade().ok_or(MediaError::Unavailable)?;
        if !self.admitted(&owner) {
            return Err(MediaError::Unavailable);
        }
        let shared = self.space.upgrade().ok_or(MediaError::Unavailable)?;
        let mut space = shared.lock().map_err(|_| MediaError::File)?;
        let mut slots = match lane {
            TransferLane::Preview => 0..=0,
            TransferLane::Archive => 1..=self.transfer.archive_workers,
        };
        let slot = slots
            .find(|slot| space.transfer_slots & (1 << slot) == 0)
            .ok_or(MediaError::Pressure)?;
        let occupied = space.transfer_slots | (1 << slot);
        let capture_growth = matches!(lane, TransferLane::Archive).then_some(0);
        let protection =
            self.transfer
                .admit_spool(&space, occupied, 0, capture_growth, self.budget.unit)?;
        let blocks = self.transfer.blocks(self.budget.unit);
        let extra = blocks
            * (charged_transfer_slots(occupied) - charged_transfer_slots(space.transfer_slots));
        let fits = if extra == 0 {
            // The pool charged this preview budget at archive admission.
            // Claim it without rechecking other grants against current free
            // space. Those grants may have allocated blocks since admission.
            u128::from(space.available(&self.budget)?) >= u128::from(self.budget.floor) + blocks
        } else {
            space.fits(
                &self.budget,
                space.reserved - space.owned_placed() + extra + protection.remaining,
            )?
        };
        if !fits {
            return Err(MediaError::Pressure);
        }
        // This is the admission point. Once charged, a workspace retains
        // custody through allocation, use and cleanup even during shutdown.
        if !self.admitted(&owner) {
            return Err(MediaError::Unavailable);
        }
        space.transfer_slots = occupied;
        space.reserved += extra;
        if matches!(lane, TransferLane::Archive) {
            space.protected_capture = protection.remaining;
        }
        Ok(TransferCharge {
            slot,
            blocks,
            payload: self.transfer.payload,
            unit: self.budget.unit,
            space: Arc::clone(&shared),
            directory: None,
            _owner: owner,
        })
    }
}

pub(crate) struct TransferCharge {
    slot: u32,
    blocks: u128,
    payload: u64,
    unit: u64,
    space: Arc<Mutex<WriteSpace>>,
    directory: Option<(File, PathBuf)>,
    _owner: Arc<StoreOwner>,
}

impl TransferCharge {
    pub(crate) fn track(&self) -> io::Result<TransferPlacement> {
        let mut space = self.space.lock().map_err(|_| io::ErrorKind::Other)?;
        if space.transfer_placed.contains_key(&self.slot) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let placed = Arc::new(AtomicU64::new(0));
        space.transfer_placed.insert(self.slot, Arc::clone(&placed));
        Ok(TransferPlacement {
            slot: self.slot,
            space: Arc::clone(&self.space),
            placed,
            limit: self.payload,
            unit: self.unit,
        })
    }
}

pub(crate) struct TransferPlacement {
    slot: u32,
    space: Arc<Mutex<WriteSpace>>,
    placed: Arc<AtomicU64>,
    limit: u64,
    unit: u64,
}

impl TransferPlacement {
    pub(crate) fn observe(&self, metadata: &fs::Metadata) {
        let placed = metadata
            .blocks()
            .saturating_mul(512)
            .min(rounded(metadata.len().min(self.limit), self.unit));
        self.placed.store(placed, Ordering::Release);
    }
}

impl Drop for TransferPlacement {
    fn drop(&mut self) {
        if let Ok(mut space) = self.space.lock() {
            space.transfer_placed.remove(&self.slot);
        }
    }
}

impl Drop for TransferCharge {
    fn drop(&mut self) {
        if let Ok(mut space) = self.space.lock() {
            space.transfer_directories.remove(&self.slot);
        }
        if let Some((_root, path)) = self.directory.take()
            && remove_workspace_directory(&path).is_err()
        {
            // Keep the slot charged. Only storage startup may recover it.
            return;
        }
        if let Ok(mut space) = self.space.lock() {
            let remaining = space.transfer_slots & !(1 << self.slot);
            space.reserved -= self.blocks
                * (charged_transfer_slots(space.transfer_slots)
                    - charged_transfer_slots(remaining));
            if space.transfer_slots & !1 != 0 && remaining & !1 == 0 {
                space.protected_capture = 0;
                space.capture_epoch += 1;
            }
            space.transfer_slots = remaining;
        }
    }
}

fn workspace_path(root: &File, slot: u32) -> PathBuf {
    descriptor_path(root).join(format!("slot-{slot}"))
}

fn create_workspace_directory(path: &Path) -> io::Result<()> {
    match fs::DirBuilder::new().mode(0o700).create(path) {
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        result => result,
    }
}

fn open_workspace_directory(path: &Path) -> io::Result<File> {
    let dir = open_directory(path)?;
    let metadata = dir.metadata()?;
    // SAFETY: geteuid has no arguments.
    if metadata.uid() != unsafe { libc::geteuid() } || metadata.mode() & 0o077 != 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(dir)
}

fn remove_workspace_directory(path: &Path) -> io::Result<()> {
    match fs::remove_dir(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn recover_transfer_workspaces(spool: &File) -> Result<(), MediaError> {
    let root = match open_workspace_directory(&descriptor_path(spool).join("transfer-workspaces")) {
        Ok(root) => root,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    for slot in 0..=MAX_ARCHIVE_WORKERS {
        let path = workspace_path(&root, slot);
        match open_workspace_directory(&path) {
            Ok(directory) => {
                // A media subprocess inherits the slot lock with its
                // temporary candidate descriptor and may outlive its parent.
                // SAFETY: directory is a live descriptor for this slot.
                if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0
                {
                    let error = io::Error::last_os_error();
                    return Err(if error.kind() == io::ErrorKind::WouldBlock {
                        StorageError::Busy.into()
                    } else {
                        error.into()
                    });
                }
                remove_workspace_directory(&path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn writeback_unverified() -> io::Error {
    io::Error::from_raw_os_error(libc::EIO)
}

fn update_writeback(db: &Connection, id: MediaId, sql: &str) -> io::Result<usize> {
    db.execute(sql, [id.0])
        .map_err(StorageError::from)
        .map_err(io::Error::other)
}

fn invalidate_output(required: &mut bool, db: &Connection, id: MediaId) -> io::Result<()> {
    if *required {
        let changed = update_writeback(
            db,
            id,
            "UPDATE media SET output_dirty = 1 WHERE id = ? AND phase = 'writing'",
        )?;
        if changed != 1 {
            return Err(writeback_unverified());
        }
        *required = false;
    }
    Ok(())
}

fn begin_writeback_check(db: &Connection, id: MediaId) -> io::Result<bool> {
    // A sync can consume a one-shot kernel error. Commit the guard first so
    // even an interrupted check or a failed error update leaves publication blocked.
    Ok(update_writeback(
        db,
        id,
        "UPDATE media SET writeback_pending = 1
         WHERE id = ? AND phase = 'writing' AND writeback_failed = 0 AND writeback_pending = 0",
    )? == 1)
}

fn finish_writeback_check(db: &Connection, id: MediaId) -> io::Result<()> {
    update_writeback(
        db,
        id,
        "UPDATE media SET writeback_pending = 0 WHERE id = ? AND phase = 'writing'",
    )?;
    Ok(())
}

fn persist_writeback_failure(db: &Connection, id: MediaId) -> io::Result<()> {
    update_writeback(
        db,
        id,
        "UPDATE media SET writeback_failed = 1, writeback_pending = 0 WHERE id = ? AND phase = 'writing'",
    )?;
    Ok(())
}

struct Media {
    id: MediaId,
    part: Option<i64>,
    spool_incident: Option<i64>,
    closed_ms: Option<i64>,
    source_bytes: u64,
    output_bytes: u64,
    source: Option<Vec<u8>>,
    output: Option<Vec<u8>>,
    journal: Option<Vec<u8>>,
    journal_fragment_bytes: u64,
    journal_terminal_bytes: u64,
    replay_source_bytes: Option<u64>,
    replay_journal_bytes: Option<u64>,
    output_dirty: bool,
    writeback_failed: bool,
    writeback_pending: bool,
    automatic_preview: bool,
    handoff: bool,
    output_generation: Option<u64>,
    replacement_attempt: u8,
    validated_bytes: Option<u64>,
    owned_preview: bool,
    preview_overhead: u64,
    preview_source_attempt: u8,
    preview_journal_attempt: u8,
    preview_final: Option<Vec<u8>>,
    preview_digest: Option<Vec<u8>>,
    pin_archive: bool,
    archive_pinned: bool,
    preview_final_attempt: u8,
    pinned_source: Option<u64>,
}

impl Media {
    fn row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: MediaId(row.get(0)?),
            part: row.get(1)?,
            source_bytes: row.get(2)?,
            output_bytes: row.get(3)?,
            source: row.get(4)?,
            output: row.get(5)?,
            writeback_failed: row.get(6)?,
            writeback_pending: row.get(7)?,
            spool_incident: row.get(8)?,
            closed_ms: row.get(9)?,
            automatic_preview: row.get(10)?,
            journal: row.get(11)?,
            journal_fragment_bytes: row.get(12)?,
            journal_terminal_bytes: row.get(13)?,
            replay_source_bytes: row.get(14)?,
            replay_journal_bytes: row.get(15)?,
            output_dirty: row.get(16)?,
            handoff: row.get(17)?,
            output_generation: row.get(18)?,
            replacement_attempt: row.get(19)?,
            validated_bytes: row.get(20)?,
            owned_preview: row.get(21)?,
            preview_overhead: row.get(22)?,
            preview_source_attempt: row.get(23)?,
            preview_journal_attempt: row.get(24)?,
            preview_final: row.get(25)?,
            preview_digest: row.get(26)?,
            pin_archive: row.get(27)?,
            archive_pinned: row.get(28)?,
            preview_final_attempt: row.get(29)?,
            pinned_source: row.get(30)?,
        })
    }

    fn journal_bytes(&self) -> u64 {
        self.journal_fragment_bytes + self.journal_terminal_bytes
    }

    fn volume(&self) -> Volume {
        if self.part.is_some() {
            Volume::Archive
        } else {
            Volume::Spool
        }
    }
}

const FIELDS: &str = "id, part, source_bytes, output_bytes, source_identity, output_identity, writeback_failed, writeback_pending, spool_incident, closed_ms, automatic_preview, journal_identity, journal_fragment_bytes, journal_terminal_bytes, replay_source_bytes, replay_journal_bytes, output_dirty, handoff, output_generation, replacement_attempt,
    CASE WHEN owned_preview THEN preview_final_bytes ELSE (SELECT bytes FROM recording_outcomes r WHERE r.media = media.id
     AND r.claim = media.output_identity AND r.generation = media.output_generation
     AND (media.phase = 'writing' OR r.closed_ms = media.closed_ms)) END,
    owned_preview, preview_overhead, preview_source_attempt, preview_journal_attempt,
    preview_final_identity, preview_final_digest,
    part IS NOT NULL AND handoff = 1 AND replay_source_bytes > 0 AND EXISTS (
        SELECT 1 FROM event_parts p JOIN archive_preview_holds r ON r.incident = p.incident_id
        WHERE p.id = media.part
        UNION ALL SELECT 1 FROM live_preview_ranges l WHERE l.media = media.id
    ), archive_preview_pinned, preview_final_attempt,
    (SELECT source_limit FROM recording_rollovers r WHERE r.parent = media.id AND r.pinned = 1)";

const CLAIM_BYTES: usize = 45;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pool {
    Btrfs([u8; 16]),
    Other([u8; 8]),
}

struct FileIdentity {
    pool: Pool,
    tree: u64,
    device: u64,
    inode: u64,
    birth: Option<Duration>,
}

type ObserveIdentity = fn(&File, &fs::Metadata) -> Result<FileIdentity, MediaError>;
type PendingClaims = HashMap<PathBuf, (File, [u8; CLAIM_BYTES])>;

const USED_BYTES: &str = "SELECT bytes + CASE WHEN spool = 0 THEN (
    SELECT coalesce(sum(r.source_limit), 0) FROM recording_rollovers r
    JOIN media m ON m.id = r.parent
    WHERE r.pinned = 1 AND m.phase IN ('ready', 'deleting') AND m.closed_ms IS NOT NULL
      AND m.archive_preview_pinned = 0
) ELSE 0 END FROM media_usage WHERE spool = ?";

#[derive(PartialEq, Eq)]
struct DispatchSource {
    media: MediaId,
    route: RouteId,
    kind: Option<SourceKind>,
    expires_ms: i64,
}

// Keep the descriptors behind media paths and the lock alive even when only
// an escaped writer, lease, or file operation remains. The lock drops last.
struct StoreOwner {
    _archive: Arc<File>,
    _spool: Arc<File>,
    preflight: Option<Arc<StoragePreflight>>,
    admission: StartupAdmission,
    workspaces_recovered: AtomicBool,
    _state: File,
}

impl StoreOwner {
    fn recover_workspaces(&self) -> Result<(), MediaError> {
        if !self.workspaces_recovered.load(Ordering::Acquire) {
            recover_transfer_workspaces(&self._spool)?;
            self.workspaces_recovered.store(true, Ordering::Release);
        }
        Ok(())
    }
}

/// Owns the admitted store and its committed intent before runtime recovery.
pub struct PreparedMediaStorage {
    store: MediaStorage,
    intent: DesiredState,
}

impl PreparedMediaStorage {
    pub fn scratch_directory(&self) -> BorrowedFd<'_> {
        self.store
            .owner
            .preflight
            .as_ref()
            .expect("prepared storage retains preflight")
            .directory(StorageRole::Scratch)
    }

    /// Hand off ownership and intent to startup composition for recovery.
    pub fn into_parts(self) -> (MediaStorage, DesiredState) {
        (self.store, self.intent)
    }
}

#[cfg(test)]
type PreviewGate = Box<dyn FnOnce(&AtomicBool) + Send>;

/// The synchronous owner issues file handles for workers outside SQLite.
pub struct MediaStorage {
    pub(crate) diagnostic_trace: std::sync::OnceLock<Arc<crate::diagnostics::Trace>>,
    storage: Storage,
    archive: Budget,
    spool: Budget,
    archive_writers: i64,
    writers: HashMap<MediaId, Weak<()>>,
    closing_writers: Vec<(bool, Weak<()>)>,
    closing_owned_preview: Option<(MediaId, Weak<()>)>,
    owned_preview_writer: Option<(IncidentId, Weak<AtomicBool>)>,
    live_preview_turn: Weak<()>,
    leases: HashMap<MediaJobId, (MediaId, Weak<AtomicBool>)>,
    playbacks: HashMap<MediaId, Weak<()>>,
    cleanup: CleanupCursors,
    publication_replay: Sweep,
    file_operations: HashMap<MediaId, Weak<()>>,
    preview_sweep: Sweep,
    defer_producer_recovery: bool,
    defer_owned_preview_replay: bool,
    recording_cap_ns: i64,
    writer_recovery_through: i64,
    writer_retries: Option<Sweep>,
    pending_claims: PendingClaims,
    pending_rollover_stops: BTreeMap<MediaId, i64>,
    pending_preview_closures: BTreeMap<i64, owned_preview::WindowClosure>,
    recovery_failures: Vec<RecoveryFailure>,
    archive_floor: u64,
    lease_limit: usize,
    lease_time: Duration,
    delivery: checkpoints::Policy,
    pending_jobs: usize,
    archive_workers: usize,
    delivery_signal: Weak<DeliverySignal>,
    dispatched_notice: Weak<DeliveryNotice>,
    live_delivery_policy: DeliveryRoutePolicy,
    control_origins: Vec<(ActorId, RouteId)>,
    delivery_jobs: Sweep,
    delivery_attempts: Sweep,
    delivery_intent_cursor: (i64, i64),
    delivery_intent_upper: i64,
    delivery_expiry: Option<i64>,
    delivery_pass_expiry: Option<i64>,
    retention_ms: i64,
    owned_preview_minimum: u64,
    spaces: [Arc<Mutex<WriteSpace>>; 2],
    transfer_budget: TransferBudget,
    observe_identity: ObserveIdentity,
    #[cfg(test)]
    unlink: fn(&Path) -> io::Result<()>,
    owner: Arc<StoreOwner>,
    #[cfg(test)]
    stall_mux: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stall_preview: Mutex<Option<(crate::recording::preview_engine::Checkpoint, PreviewGate)>>,
    #[cfg(test)]
    stall_successor_init: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    force_earlier_archive_cut: bool,
    #[cfg(test)]
    reject_archive_media: Option<MediaId>,
    #[cfg(test)]
    stall_seal: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stall_admission: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stall_stop: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stall_handoff_open: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stall_journal_sync: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    stall_rollover_binding: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    pub(crate) fail_next_rollover_install: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    pub(crate) stall_rollover_install_check: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    next_rollover_limits: Option<RecordingLimits>,
    #[cfg(test)]
    pub(crate) initial_archive_journal_limit: Option<u64>,
    #[cfg(test)]
    pub(crate) exhaust_journal_on_detach: bool,
    #[cfg(test)]
    pub(crate) exhaust_journal_after_detached_cut: bool,
    #[cfg(test)]
    unreadable_snapshot: Option<MediaId>,
}

pub(crate) struct PendingDeliveryPage {
    pub(crate) next: Option<(i64, i64)>,
    pub(crate) count: u32,
}

pub(crate) struct ReadySnapshotPage {
    pub(crate) next: Option<(IncidentId, Option<super::EventPartId>)>,
    pub(crate) media: Vec<ReadyMedia>,
}

pub(crate) struct ReadyMedia {
    pub(crate) incident: super::Incident,
    id: MediaId,
    output_generation: Option<u64>,
    pub(crate) duration: Option<Duration>,
    pub(crate) preview: bool,
    claim: SourceClaim,
    bytes: u64,
    #[cfg(test)]
    unreadable: bool,
}

impl ReadyMedia {
    pub(crate) fn revision(&self) -> u64 {
        self.id.0 as u64
    }

    pub(crate) fn open(&self) -> Result<Option<File>, MediaError> {
        #[cfg(test)]
        if self.unreadable {
            return Err(MediaError::File);
        }
        self.claim.verified_file(self.bytes, || Ok(()))
    }
}

/// A read-only view of a published event. The checked revision remains
/// protected from retirement until the descriptor closes.
pub struct EventReader {
    // Close the descriptor before releasing the retention guard.
    file: File,
    _lease: Option<PlaybackLease>,
    output_generation: Option<u64>,
}

impl From<File> for EventReader {
    fn from(file: File) -> Self {
        Self {
            file,
            _lease: None,
            output_generation: None,
        }
    }
}

impl EventReader {
    pub(crate) fn output_generation(&self) -> Option<u64> {
        self.output_generation
    }

    pub fn metadata(&self) -> io::Result<fs::Metadata> {
        self.file.metadata()
    }
}

impl Read for EventReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.file.read(buf)
    }
}

impl Seek for EventReader {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}

struct PlaybackLease {
    held: Option<Arc<()>>,
    _owner: Arc<StoreOwner>,
    signal: Weak<DeliverySignal>,
}

impl Drop for PlaybackLease {
    fn drop(&mut self) {
        drop(self.held.take());
        if let Some(signal) = self.signal.upgrade() {
            signal.wake();
        }
    }
}

impl MediaProducer<'_> {
    pub(crate) fn open_event_playback(
        &self,
        event: IncidentId,
        revision: u64,
        preview: bool,
        shutdown: &AtomicBool,
    ) -> Result<Option<EventReader>, MediaError> {
        let mut owner = producer::Owner::Shared(self.storage);
        let selected = owner.access(|store| {
            let Some(media) = store.event_ready_media(event, Some(revision))?.pop() else {
                return Ok(None);
            };
            if media.preview != preview || shutdown.load(Ordering::Acquire) {
                return Ok(None);
            }
            let lease = store.lease_playback(media.id);
            Ok(Some((media, lease)))
        })?;
        let Some((media, lease)) = selected else {
            return Ok(None);
        };
        let Some(file) = media.open()? else {
            return Ok(None);
        };
        if shutdown.load(Ordering::Acquire)
            || owner.access(|store| {
                Ok(!store
                    .event_ready_media(event, Some(revision))?
                    .iter()
                    .any(|current| current.output_generation == media.output_generation))
            })?
        {
            return Ok(None);
        }
        Ok(Some(EventReader {
            file,
            _lease: Some(lease),
            output_generation: media.output_generation,
        }))
    }

    pub(crate) fn archive_free_bytes(&self) -> Result<u64, MediaError> {
        let directory = producer::Owner::Shared(self.storage)
            .access(|store| Ok(Arc::clone(&store.archive.directory)))?;
        Ok(available_space(&directory)?.0)
    }
}

impl MediaStorage {
    pub fn open(settings: &Settings) -> Result<Self, MediaError> {
        Self::open_with_identity(settings, observe_identity)
    }

    /// Admit existing dedicated storage roles and prepare the canonical store.
    /// The caller drives route reconciliation and recovery after preparation.
    pub fn prepare(
        settings: &Settings,
        checked: StoragePreflight,
    ) -> Result<PreparedMediaStorage, MediaError> {
        let config = settings.storage();
        let reopen = |role, path: &Path| checked.reopen(role, path);
        let state = reopen(StorageRole::State, &config.state_path)?;
        let archive = Budget::from_directory(
            reopen(StorageRole::Archive, &config.archive_path)?,
            config.max_archive_bytes,
            observe_identity,
        )?;
        let spool = Budget::from_directory(
            reopen(StorageRole::Spool, &config.spool_path)?,
            None,
            observe_identity,
        )?;
        checked.verify_role_path(StorageRole::Scratch, &config.scratch_path)?;
        lock_state(&state)?;

        let state_path: PathBuf = config.state_path.components().collect();
        let mut binding = checked.inspect_state(&state, &state_path)?;
        binding.ensure_present()?;
        let (storage, writers) = Storage::open_verified(settings, &binding)?;
        let intent = storage.restore_intent()?;
        let owner = Arc::new(StoreOwner {
            _archive: Arc::clone(&archive.directory),
            _spool: Arc::clone(&spool.directory),
            preflight: Some(Arc::new(checked)),
            admission: StartupAdmission::default(),
            workspaces_recovered: AtomicBool::new(false),
            _state: state,
        });
        let mut store = Self::with_connections(
            settings,
            storage,
            writers,
            [archive, spool],
            owner,
            observe_identity,
            #[cfg(test)]
            |path| fs::remove_file(path),
        )?;
        store.defer_owned_preview_replay = true;
        store.writer_recovery_through = store
            .storage
            .db
            .query_row(LAST_MEDIA, [], |row| row.get(0))?;
        store.load_saved_grants()?;
        store.restore_stop_fences()?;
        Ok(PreparedMediaStorage { store, intent })
    }

    fn open_with_identity(
        settings: &Settings,
        observe_identity: ObserveIdentity,
    ) -> Result<Self, MediaError> {
        Self::open_with_file_ops(
            settings,
            observe_identity,
            #[cfg(test)]
            |path| fs::remove_file(path),
        )
    }

    fn open_with_file_ops(
        settings: &Settings,
        observe_identity: ObserveIdentity,
        #[cfg(test)] unlink: fn(&Path) -> io::Result<()>,
    ) -> Result<Self, MediaError> {
        let config = settings.storage();
        let state = Storage::provision_state(settings)?;
        let state_directory = open_directory(&state)?;
        lock_state(&state_directory)?;
        let archive = Budget::open(
            &config.archive_path,
            config.max_archive_bytes,
            observe_identity,
        )?;
        let spool = Budget::open(&config.spool_path, None, observe_identity)?;
        let state_meta = state_directory.metadata()?;
        let state_id = (state_meta.dev(), state_meta.ino());
        if archive.key == spool.key || [archive.key, spool.key].contains(&state_id) {
            return Err(MediaError::File);
        }
        let owner = Arc::new(StoreOwner {
            _archive: Arc::clone(&archive.directory),
            _spool: Arc::clone(&spool.directory),
            preflight: None,
            admission: StartupAdmission::default(),
            workspaces_recovered: AtomicBool::new(false),
            _state: state_directory,
        });
        let database = state.join(database_name());
        let connect = || {
            let current = open_directory(&state).map_err(|_| StorageError::StatePath)?;
            let metadata = current.metadata().map_err(|_| StorageError::StatePath)?;
            if (metadata.dev(), metadata.ino()) != state_id {
                return Err(StorageError::StatePath);
            }
            Storage::open_database(&database)
        };
        let storage = Storage::with_connection(settings, connect()?);
        let writers = [connect()?, connect()?];
        let mut store = Self::with_connections(
            settings,
            storage,
            writers,
            [archive, spool],
            owner,
            observe_identity,
            #[cfg(test)]
            unlink,
        )?;
        store.load_saved_grants()?;
        store.restore_stop_fences()?;
        startup::recover_standalone(&mut store)?;
        Ok(store)
    }

    fn with_connections(
        settings: &Settings,
        storage: Storage,
        writers: [Connection; 2],
        [archive, spool]: [Budget; 2],
        owner: Arc<StoreOwner>,
        observe_identity: ObserveIdentity,
        #[cfg(test)] unlink: fn(&Path) -> io::Result<()>,
    ) -> Result<Self, MediaError> {
        let config = settings.storage();
        let owned_preview_minimum =
            owned_preview::production_minimum(settings, &spool.directory, spool.unit)?;
        let live_preview_minimum = u64::try_from(
            u128::from(owned_preview_minimum)
                + owned_preview::live_pair_charge(
                    settings.recording().preview_source_bytes(),
                    crate::recording::preview_engine::MAX_JOURNAL_BYTES,
                    spool.unit,
                ),
        )
        .map_err(|_| MediaError::Pressure)?;
        let spaces = writers.map(|db| {
            Arc::new(Mutex::new(WriteSpace::new(
                db,
                &owner,
                settings.recording().preview_source_bytes(),
            )))
        });
        Ok(Self {
            storage,
            archive,
            spool,
            archive_writers: i64::from(settings.recording().pending_parts),
            writers: HashMap::new(),
            closing_writers: Vec::new(),
            closing_owned_preview: None,
            owned_preview_writer: None,
            live_preview_turn: Weak::new(),
            leases: HashMap::new(),
            playbacks: HashMap::new(),
            cleanup: CleanupCursors::default(),
            publication_replay: Sweep::default(),
            file_operations: HashMap::new(),
            preview_sweep: Sweep::default(),
            defer_producer_recovery: false,
            defer_owned_preview_replay: false,
            recording_cap_ns: i64::from(settings.recording().max_recording_seconds) * 1_000_000_000,
            writer_recovery_through: 0,
            writer_retries: None,
            pending_claims: HashMap::new(),
            pending_rollover_stops: BTreeMap::new(),
            pending_preview_closures: BTreeMap::new(),
            recovery_failures: Vec::new(),
            archive_floor: config.min_archive_free_bytes,
            lease_limit: settings.delivery().archive_workers as usize + 1,
            lease_time: Duration::from_secs(u64::from(settings.delivery().attempt_timeout_seconds)),
            delivery: checkpoints::Policy::new(settings.delivery()),
            pending_jobs: settings.delivery().pending_jobs as usize,
            archive_workers: settings.delivery().archive_workers as usize,
            delivery_signal: Weak::new(),
            dispatched_notice: Weak::new(),
            live_delivery_policy: DeliveryRoutePolicy::new(&[]),
            control_origins: settings.control_origins().to_vec(),
            delivery_jobs: Sweep::default(),
            delivery_attempts: Sweep::default(),
            delivery_intent_cursor: (0, i64::MIN),
            delivery_intent_upper: 0,
            delivery_expiry: None,
            delivery_pass_expiry: None,
            retention_ms: i64::from(config.retention_days) * 86_400_000,
            spaces,
            owned_preview_minimum,
            transfer_budget: TransferBudget {
                cap: config.spool_bytes,
                live_preview_minimum,
                payload: settings
                    .delivery()
                    .video_max_bytes
                    .min(HOSTED_VIDEO_LIMIT_BYTES)
                    - 1,
                preview_capture: settings.recording().preview_source_bytes(),
                archive_workers: settings.delivery().archive_workers,
            },
            observe_identity,
            diagnostic_trace: Default::default(),
            #[cfg(test)]
            unlink,
            #[cfg(test)]
            stall_mux: None,
            #[cfg(test)]
            stall_preview: Mutex::default(),
            #[cfg(test)]
            stall_successor_init: None,
            #[cfg(test)]
            force_earlier_archive_cut: false,
            #[cfg(test)]
            reject_archive_media: None,
            #[cfg(test)]
            stall_seal: None,
            #[cfg(test)]
            stall_admission: None,
            #[cfg(test)]
            stall_stop: None,
            #[cfg(test)]
            stall_handoff_open: None,
            #[cfg(test)]
            stall_journal_sync: None,
            #[cfg(test)]
            stall_rollover_binding: None,
            #[cfg(test)]
            fail_next_rollover_install: None,
            #[cfg(test)]
            stall_rollover_install_check: None,
            #[cfg(test)]
            next_rollover_limits: None,
            #[cfg(test)]
            initial_archive_journal_limit: None,
            #[cfg(test)]
            exhaust_journal_on_detach: false,
            #[cfg(test)]
            exhaust_journal_after_detached_cut: false,
            #[cfg(test)]
            unreadable_snapshot: None,
            owner,
        })
    }

    fn load_saved_grants(&mut self) -> Result<(), MediaError> {
        for (pool, reserved) in self.saved_grants()?.into_iter().enumerate() {
            self.spaces[pool]
                .lock()
                .map_err(|_| MediaError::File)?
                .reserved = reserved;
        }
        Ok(())
    }

    /// Reclaim interrupted hosted transfer workspaces on the admitted spool.
    /// Hosted transfer admission stays closed until recovery succeeds.
    pub fn recover_transfer_workspaces(&mut self) -> Result<(), MediaError> {
        self.owner.recover_workspaces()
    }

    #[cfg(test)]
    pub(crate) fn set_test_busy_handler(&self, handler: fn(i32) -> bool) {
        self.storage.db.busy_handler(Some(handler)).unwrap();
    }

    /// A bounded sample of the most recently observed recovery failures.
    /// Pending work stays in SQLite and can be retried even if its diagnostic
    /// was evicted.
    pub fn recovery_failures(&self) -> &[RecoveryFailure] {
        &self.recovery_failures
    }

    /// Discover up to 32 interrupted publications and staging retirements
    /// in media ID order. Maintenance retries all pending work. Standalone
    /// callers can retry their own IDs through `publish` and `retire`.
    pub fn pending_recovery_after(
        &self,
        after: Option<MediaId>,
    ) -> Result<Vec<(MediaId, RecoveryTransition)>, MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT id, phase = 'publishing' FROM media
             WHERE (phase = 'publishing' OR (phase = 'deleting' AND automatic_preview = 0))
               AND id > ? ORDER BY id LIMIT ?",
        )?;
        Ok(query
            .query_map((after.map_or(0, |id| id.0), BATCH), |row| {
                let transition = if row.get::<_, bool>(1)? {
                    RecoveryTransition::Publication
                } else {
                    RecoveryTransition::Retirement
                };
                Ok((MediaId(row.get(0)?), transition))
            })?
            .collect::<Result<_, _>>()?)
    }

    pub(crate) fn pending_delivery_page(
        &self,
        after: i64,
        upper: Option<i64>,
    ) -> Result<PendingDeliveryPage, MediaError> {
        let upper = match upper {
            Some(upper) => upper,
            None => self.storage.db.query_row(
                "SELECT coalesce(max(id), 0) FROM media_jobs",
                [],
                |row| row.get(0),
            )?,
        };
        let (last, count) = self.storage.db.query_row(
            "SELECT max(id), sum(pending) FROM (
                 SELECT id, confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL AS pending
                 FROM media_jobs WHERE id > ? AND id <= ? ORDER BY id LIMIT ?
             )",
            (after, upper, BATCH),
            |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, Option<u32>>(1)?)),
        )?;
        Ok(PendingDeliveryPage {
            next: last.filter(|last| *last < upper).map(|last| (last, upper)),
            count: count.unwrap_or(0),
        })
    }

    /// Page incident candidates before checking their media so sparse history
    /// cannot keep the owner mutex for an entire history scan.
    pub(crate) fn ready_snapshot_page(
        &self,
        cursor: Option<(IncidentId, Option<super::EventPartId>)>,
    ) -> Result<ReadySnapshotPage, MediaError> {
        let upper = cursor.map_or(i64::MAX, |(incident, part)| {
            if part.is_some() {
                incident.0
            } else {
                incident.0 - 1
            }
        });
        let mut query = self.storage.db.prepare(
            "SELECT id, triggered_at_ms FROM incidents WHERE id <= ? ORDER BY id DESC LIMIT ?",
        )?;
        let incidents = query
            .query_map([upper, BATCH], |row| {
                Ok(super::Incident {
                    id: IncidentId(row.get(0)?),
                    triggered_at_ms: row.get(1)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut page = ReadySnapshotPage {
            next: None,
            media: Vec::new(),
        };
        for incident in incidents {
            let before = cursor
                .filter(|(id, _)| *id == incident.id)
                .and_then(|(_, part)| part);
            if before.is_none() {
                let preview = self
                    .storage
                    .db
                    .query_row(
                        "SELECT id FROM media WHERE spool_incident = ? AND automatic_preview = 1",
                        [incident.id.0],
                        |row| row.get::<_, i64>(0).map(MediaId),
                    )
                    .optional()?;
                if let Some(id) = preview
                    && let Some(media) = self.verified_candidate(incident, id)?
                {
                    page.media.push(media);
                }
            }
            let mut query = self.storage.db.prepare(
                "SELECT p.id, m.id FROM event_parts p LEFT JOIN media m ON m.part = p.id
                 WHERE p.incident_id = ? AND p.id <= ? ORDER BY p.id DESC LIMIT ?",
            )?;
            let parts = query
                .query_map(
                    (
                        incident.id.0,
                        before.map_or(i64::MAX, |part| part.0 - 1),
                        BATCH,
                    ),
                    |row| {
                        Ok((
                            super::EventPartId(row.get(0)?),
                            row.get::<_, Option<i64>>(1)?.map(MediaId),
                        ))
                    },
                )?
                .collect::<Result<Vec<_>, _>>()?;
            for &(_, id) in &parts {
                if let Some(id) = id
                    && let Some(media) = self.verified_candidate(incident, id)?
                {
                    page.media.push(media);
                }
            }
            if parts.len() == BATCH as usize {
                page.next = Some((incident.id, parts.last().map(|(part, _)| *part)));
                break;
            }
            page.next = Some((incident.id, None));
            if !page.media.is_empty() {
                break;
            }
        }
        Ok(page)
    }

    fn verified_candidate(
        &self,
        incident: super::Incident,
        id: MediaId,
    ) -> Result<Option<ReadyMedia>, MediaError> {
        if self.settling_owned_preview() == Some(id) {
            return Ok(None);
        }
        let row: Option<Option<u64>> = self
            .storage
            .db
            .query_row(
                "SELECT r.end_ns - r.start_ns FROM media m
             LEFT JOIN recording_outcomes r ON r.media = m.id
                 AND r.claim = m.output_identity AND r.generation = m.output_generation
                 AND r.bytes = m.source_bytes AND r.closed_ms = m.closed_ms
             WHERE m.id = ? AND m.phase = 'ready' AND m.preview_deleting = 0
                 AND m.closed_ms IS NOT NULL AND (m.handoff = 0 OR r.media IS NOT NULL)",
                [id.0],
                |row| row.get(0),
            )
            .optional()?;
        row.map(|duration| self.ready_candidate(incident, id, duration))
            .transpose()
    }

    pub(crate) fn event_ready_media(
        &self,
        incident: IncidentId,
        revision: Option<u64>,
    ) -> Result<Vec<ReadyMedia>, MediaError> {
        if revision.is_some_and(|revision| i64::try_from(revision).is_err()) {
            return Ok(Vec::new());
        }
        self.ready_media(incident, revision)
    }

    fn ready_media(
        &self,
        incident: IncidentId,
        revision: Option<u64>,
    ) -> Result<Vec<ReadyMedia>, MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT m.id, i.id, i.triggered_at_ms, r.end_ns - r.start_ns
             FROM incidents i
             JOIN media m ON m.id IN (
                 SELECT a.id FROM event_parts p JOIN media a ON a.part = p.id
                 WHERE p.incident_id = i.id AND (?2 IS NULL OR a.id = ?2)
                 UNION ALL
                 SELECT p.id FROM media p WHERE p.spool_incident = i.id AND p.automatic_preview = 1
             )
             LEFT JOIN recording_outcomes r ON r.media = m.id
                 AND r.claim = m.output_identity AND r.generation = m.output_generation
                 AND r.bytes = m.source_bytes AND r.closed_ms = m.closed_ms
             WHERE m.phase = 'ready' AND m.preview_deleting = 0 AND m.closed_ms IS NOT NULL
                 AND (m.handoff = 0 OR r.media IS NOT NULL)
                 AND i.id = ?1 AND (?2 IS NULL OR m.id = ?2) AND m.id IS NOT ?4
             ORDER BY m.id DESC LIMIT ?3",
        )?;
        let rows = query.query_map(
            (
                incident.0,
                revision,
                BATCH,
                self.settling_owned_preview().map(|id| id.0),
            ),
            |row| {
                Ok((
                    MediaId(row.get(0)?),
                    super::Incident {
                        id: IncidentId(row.get(1)?),
                        triggered_at_ms: row.get(2)?,
                    },
                    row.get::<_, Option<u64>>(3)?,
                ))
            },
        )?;
        rows.map(|row| {
            let (id, incident, duration) = row?;
            self.ready_candidate(incident, id, duration)
        })
        .collect()
    }

    fn ready_candidate(
        &self,
        incident: super::Incident,
        id: MediaId,
        duration: Option<u64>,
    ) -> Result<ReadyMedia, MediaError> {
        let media = self.get(id, "ready")?;
        Ok(ReadyMedia {
            incident,
            id,
            output_generation: media.output_generation,
            duration: duration.map(Duration::from_nanos),
            preview: media.automatic_preview,
            claim: self.source_claim(&media),
            bytes: media.source_bytes,
            #[cfg(test)]
            unreadable: self.unreadable_snapshot == Some(id),
        })
    }

    #[cfg(test)]
    pub(crate) fn mark_snapshot_unreadable(&mut self, id: MediaId) {
        self.unreadable_snapshot = Some(id);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_handoff_journal_sync(&mut self, errno: i32) {
        let budget = self.writer_budget(Volume::Archive);
        self.spaces[budget.pool]
            .lock()
            .unwrap()
            .fail_next_handoff_sync = Some((WriterFile::Journal, errno));
    }

    /// Fail the next `count` journal stop fences with an I/O error.
    #[cfg(test)]
    pub(crate) fn fail_stop_fences(&self, count: usize) {
        let budget = self.writer_budget(Volume::Archive);
        self.spaces[budget.pool].lock().unwrap().fail_stop_fences = count;
    }

    /// Journal stop fence faults not yet consumed.
    #[cfg(test)]
    pub(crate) fn stop_fence_faults(&self) -> usize {
        let budget = self.writer_budget(Volume::Archive);
        self.spaces[budget.pool].lock().unwrap().fail_stop_fences
    }

    /// Whether a writer grant for `id` is still open.
    #[cfg(test)]
    pub(crate) fn writer_held(&self, id: MediaId) -> bool {
        self.writers
            .get(&id)
            .is_some_and(|writer| writer.strong_count() > 0)
    }

    #[cfg(test)]
    pub(crate) fn stall_next_seal(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_seal = Some(Box::new(stall));
    }

    #[cfg(test)]
    pub(crate) fn stall_next_recording_admission(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_admission = Some(Box::new(stall));
    }

    /// Hold the next durable recording stop inside the shared storage lock.
    #[cfg(test)]
    pub(crate) fn stall_next_recording_stop(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_stop = Some(Box::new(stall));
    }

    #[cfg(test)]
    pub(crate) fn stall_next_handoff_open(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_handoff_open = Some(Box::new(stall));
    }

    /// Hold the next initial archive journal sync after its header write.
    #[cfg(test)]
    pub(crate) fn stall_next_journal_sync(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_journal_sync = Some(Box::new(stall));
    }

    #[cfg(test)]
    pub(crate) fn archive_available_override(&self) -> impl Fn(Option<u64>) + use<> {
        let pool = self.writer_budget(Volume::Archive).pool;
        let space = Arc::clone(&self.spaces[pool]);
        move |available| space.lock().unwrap().available_override = available
    }

    #[cfg(test)]
    pub(crate) fn stall_next_rollover_binding(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_rollover_binding = Some(Box::new(stall));
    }

    #[cfg(test)]
    pub(crate) fn limit_next_rollover(&mut self, limits: RecordingLimits) {
        self.next_rollover_limits = Some(limits);
    }

    #[cfg(test)]
    pub(crate) fn reject_archive_probe(&mut self, media: MediaId) {
        self.reject_archive_media = Some(media);
    }

    #[cfg(test)]
    pub(crate) fn withhold_archive_headroom(&mut self) {
        let budget = self.writer_budget(Volume::Archive);
        self.spaces[budget.pool].lock().unwrap().available_override = Some(budget.floor);
    }

    #[cfg(test)]
    pub(crate) fn force_next_archive_probe_cut(&mut self) {
        self.force_earlier_archive_cut = true;
    }

    #[cfg(test)]
    pub(crate) fn stall_next_successor_init(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_successor_init = Some(Box::new(stall));
    }

    #[cfg(test)]
    pub(crate) fn stall_next_mux(&mut self, stall: impl FnOnce() + Send + 'static) {
        self.stall_mux = Some(Box::new(stall));
    }

    #[cfg(test)]
    pub(crate) fn stall_next_preview_ready(
        &self,
        stall: impl FnOnce(&AtomicBool) + Send + 'static,
    ) {
        self.stall_next_preview(crate::recording::preview_engine::Checkpoint::Ready, stall);
    }

    #[cfg(test)]
    pub(crate) fn stall_next_preview(
        &self,
        checkpoint: crate::recording::preview_engine::Checkpoint,
        stall: impl FnOnce(&AtomicBool) + Send + 'static,
    ) {
        *self.stall_preview.lock().unwrap() = Some((checkpoint, Box::new(stall)));
    }

    pub(crate) fn startup_admission(&self) -> Option<StartupAdmission> {
        self.owner
            .preflight
            .as_ref()
            .map(|_| self.owner.admission.clone())
    }

    pub(crate) fn checked_storage(&self) -> Option<Arc<StoragePreflight>> {
        self.owner.preflight.clone()
    }

    pub(crate) fn matches_service_policy(&self, settings: &Settings) -> bool {
        self.control_origins == settings.control_origins()
            && self.storage.delivery_routes == settings.delivery_routes()
            && self.archive_writers == i64::from(settings.recording().pending_parts)
    }

    pub(crate) fn storage_mut(&mut self) -> &mut Storage {
        &mut self.storage
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// Obtain the spool admission handle under the storage lock, then reserve
    /// and prepare outside it.
    pub fn transfer_spool(&self) -> TransferSpool {
        self.spool_capability(false)
    }

    /// Idle checked handles leave custody with the runtime. Admitted
    /// workspaces extend it through cleanup.
    pub(crate) fn checked_transfer_spool(&self) -> TransferSpool {
        self.spool_capability(true)
    }

    fn spool_capability(&self, checked: bool) -> TransferSpool {
        let budget = self.writer_budget(Volume::Spool);
        let space = &self.spaces[budget.pool];
        TransferSpool {
            space: if checked {
                TransferSpace::Checked(Arc::downgrade(space))
            } else {
                TransferSpace::Standalone(Arc::clone(space))
            },
            budget,
            transfer: self.transfer_budget,
            owner: Arc::downgrade(&self.owner),
        }
    }

    pub fn start_incident(&mut self, triggered_at_ms: i64) -> Result<EventPart, MediaError> {
        Ok(self.storage.start_incident(triggered_at_ms)?)
    }

    pub fn append_part(&mut self, incident: IncidentId) -> Result<EventPart, MediaError> {
        Ok(self.storage.append_part(incident)?)
    }

    pub fn begin_archive(&mut self, part: EventPart) -> Result<MediaId, MediaError> {
        self.begin(Some(part), None, false)
    }

    /// Register legacy spool work, optionally tied to an incident.
    pub fn begin_spool(&mut self, incident: Option<IncidentId>) -> Result<MediaId, MediaError> {
        self.begin(None, incident, false)
    }

    /// Allocate the incident's automatic preview writer. Resume an existing
    /// writer through its saved media ID instead of allocating a second one.
    pub fn begin_preview(&mut self, incident: IncidentId) -> Result<MediaId, MediaError> {
        if self.has_owned_preview(incident)? {
            return Err(MediaError::Unavailable);
        }
        self.begin(None, Some(incident), true)
    }

    fn begin(
        &mut self,
        part: Option<EventPart>,
        incident: Option<IncidentId>,
        preview: bool,
    ) -> Result<MediaId, MediaError> {
        self.require_writer_slot(part.is_none())?;
        let db = &self.storage.db;
        let inserted = db.execute(
            "INSERT INTO media(part, spool_incident, phase, automatic_preview)
             SELECT ?1, ?2, 'writing', ?3 WHERE NOT ?3 OR (
                 EXISTS (SELECT 1 FROM pending_preview_intents WHERE incident = ?2 AND job IS NULL)
                 AND NOT EXISTS (
                     SELECT 1 FROM media WHERE spool_incident = ?2 AND automatic_preview = 1
                 )
             )",
            (part.map(|part| part.id.0), incident.map(|id| id.0), preview),
        )?;
        if inserted != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(MediaId(db.last_insert_rowid()))
    }

    fn require_writer_slot(&self, spool: bool) -> Result<(), MediaError> {
        let writers: i64 = self.storage.db.query_row(
            "SELECT count(*) FROM media INDEXED BY media_writers
             WHERE phase != 'ready' AND (phase != 'deleting' OR closed_ms IS NULL) AND (part IS NULL) = ?
               AND NOT EXISTS (SELECT 1 FROM recording_rollovers r
                               WHERE r.parent = media.id AND r.no_prefix = 1 AND r.pinned = 1 AND media.output_bytes = 0)",
            [spool],
            |row| row.get(0),
        )?;
        let limit = if !spool {
            self.archive_writers
        } else {
            MAX_SPOOL_WRITERS
        };
        let closing = self
            .closing_writers
            .iter()
            .filter(|(on_spool, slot)| *on_spool == spool && slot.strong_count() != 0)
            .count() as i64;
        if writers + closing >= limit {
            return Err(MediaError::Pressure);
        }
        Ok(())
    }

    /// Record a producer failure before publication is accepted. Recovery
    /// decides the fate of an accepted publication that could not be replayed.
    pub fn fail_preview(&mut self, incident: IncidentId) -> Result<(), MediaError> {
        self.record_preview_failure(incident, "producer_failed")
    }

    /// Reconcile after open has replayed accepted publications. Verify ready
    /// sources and ask the producer about previews that are not yet ready.
    pub fn reconcile_preview_intents(
        &mut self,
        recovery: impl FnMut(IncidentId, Option<MediaId>) -> PreviewRecovery,
    ) -> Result<(), MediaError> {
        self.reconcile_preview_intents_at(
            owned_preview::PreviewClock::new(wall_time_ms()?),
            recovery,
        )
    }

    fn reconcile_preview_intents_at(
        &mut self,
        clock: owned_preview::PreviewClock,
        recovery: impl FnMut(IncidentId, Option<MediaId>) -> PreviewRecovery,
    ) -> Result<(), MediaError> {
        startup::reconcile_previews(self, clock, recovery)
    }

    fn record_preview_failure(
        &mut self,
        incident: IncidentId,
        reason: &str,
    ) -> Result<(), MediaError> {
        if self.has_owned_preview(incident)? {
            return Err(MediaError::Unavailable);
        }
        self.commit_preview_failure(incident, reason, false)
    }

    fn commit_preview_failure(
        &mut self,
        incident: IncidentId,
        reason: &str,
        owned: bool,
    ) -> Result<(), MediaError> {
        let tx = self.storage.db.transaction()?;
        Self::apply_preview_failure(&tx, incident, reason, owned)?;
        tx.commit()?;
        self.wake_delivery();
        Ok(())
    }

    fn apply_preview_failure(
        tx: &rusqlite::Transaction<'_>,
        incident: IncidentId,
        reason: &str,
        owned: bool,
    ) -> Result<(), MediaError> {
        tx.execute(
            "UPDATE preview_intents SET failure = ?2, notice_pending = (job IS NULL)
             WHERE incident = ?1 AND route IN (
                 SELECT route FROM pending_preview_intents WHERE incident = ?1
             ) AND NOT EXISTS (
                 SELECT 1 FROM media
                 WHERE spool_incident = ?1 AND automatic_preview = 1
                 AND phase IN ('ready', 'publishing') AND ?2 = 'producer_failed'
             ) AND (NOT ?3 OR EXISTS (
                 SELECT 1 FROM delivery_route_policy p WHERE p.route = preview_intents.route
                   AND p.allowed = 1 AND (preview_intents.job IS NULL OR preview_intents.job > p.revoked_job)
             ))",
            (incident.0, reason, owned),
        )?;
        tx.execute(
            "UPDATE media_jobs SET expiry = 'missing', retry_at_ms = 0, notice_pending = 1
             WHERE EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id) AND id IN (
                 SELECT job FROM preview_intents WHERE incident = ?1 AND failure IS NOT NULL
             ) AND (NOT ?2 OR EXISTS (
                 SELECT 1 FROM delivery_route_policy p WHERE p.route = media_jobs.route
                   AND p.allowed = 1 AND media_jobs.id > p.revoked_job
             ))",
            (incident.0, owned),
        )?;
        Ok(())
    }

    /// Discover interrupted writers in bounded pages after a restart.
    pub fn writers_after(&self, after: Option<MediaId>) -> Result<Vec<MediaId>, MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT id FROM media INDEXED BY media_writers
             WHERE phase != 'ready' AND (phase != 'deleting' OR closed_ms IS NULL) AND phase = 'writing' AND id > ? ORDER BY id LIMIT ?",
        )?;
        Ok(query
            .query_map((after.map_or(0, |id| id.0), BATCH), |row| {
                row.get(0).map(MediaId)
            })?
            .collect::<Result<_, _>>()?)
    }

    /// Extend each ceiling by up to 64 MiB per call. Passing two zeroes
    /// reopens a saved grant. Existing handles keep their original ceilings.
    pub fn grow(
        &mut self,
        id: MediaId,
        source: u64,
        output: u64,
    ) -> Result<WriteGrant, MediaError> {
        producer::Owner::Local(self).grow(id, source, output)
    }

    fn writer_budget(&self, volume: Volume) -> WriterBudget {
        let budget = self.budget(volume);
        let shares_archive = budget.pool == self.archive.pool;
        WriterBudget {
            directory: Arc::clone(&budget.directory),
            pool: usize::from(!shares_archive),
            unit: budget.unit,
            floor: if shares_archive {
                self.archive_floor
            } else {
                0
            },
        }
    }

    fn saved_grants(&self) -> Result<[u128; 2], MediaError> {
        let mut query = self.storage.db.prepare(
            "SELECT part IS NULL, source_bytes, output_bytes, journal_fragment_bytes + journal_terminal_bytes, preview_overhead
             FROM media INDEXED BY media_writers
             WHERE phase != 'ready' AND (phase != 'deleting' OR closed_ms IS NULL)
             UNION ALL
             SELECT 0, r.source_limit, 0, r.journal_limit, 0 FROM recording_rollovers r
             JOIN media m ON m.id = r.parent
             WHERE r.pinned = 1 AND m.phase IN ('ready', 'deleting') AND m.closed_ms IS NOT NULL
             UNION ALL
             SELECT 1, 0, 0, 0, pair_bytes + producer_bytes FROM live_preview_reservations
             UNION ALL
             SELECT 1, 0, 0, 0, pair_limit FROM live_preview_handoffs WHERE funded = 1",
        )?;
        let rows = query.query_map([], |row| {
            Ok((
                row.get::<_, bool>(0)?,
                row.get::<_, u64>(1)?,
                row.get::<_, u64>(2)?,
                row.get::<_, u64>(3)?,
                row.get::<_, u64>(4)?,
            ))
        })?;
        let mut reserved = [0; 2];
        for entry in rows {
            let (spool, source, output, journal, overhead) = entry?;
            let budget = self.writer_budget(if spool {
                Volume::Spool
            } else {
                Volume::Archive
            });
            reserved[budget.pool] +=
                reservation_blocks(source, output, journal, overhead, budget.unit);
        }
        Ok(reserved)
    }

    fn grant_release(&self, media: &Media) -> GrantRelease {
        let budget = self.writer_budget(media.volume());
        GrantRelease {
            space: Arc::clone(&self.spaces[budget.pool]),
            id: media.id,
            files: &WriterFile::ALL,
            blocks: reservation_blocks(
                media.source_bytes,
                media.output_bytes,
                media.journal_bytes(),
                media.preview_overhead,
                budget.unit,
            ),
        }
    }

    /// Accept a prepared standalone output. A retry of an accepted publication
    /// uses the original closure time and routes. Pass an empty route list for an
    /// automatic preview. Preview and archive publication use the incident's
    /// registered destinations when available. Recording owns format validation.
    pub fn publish(
        &mut self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        producer::Owner::Local(self).publish(id, closed_ms, routes)
    }

    fn accept_publication(
        &mut self,
        media: &Media,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        self.accept_publication_with(media, closed_ms, routes, None, None)
    }

    fn accept_owned_publication(
        &mut self,
        media: &Media,
        closed_ms: i64,
        verified: &owned_preview::VerifiedPreview,
    ) -> Result<(), MediaError> {
        self.accept_publication_with(media, closed_ms, &[], Some(verified), None)?;
        // Keep the accepted observation across publication retries. Only
        // the ready commit makes it available to the diagnostic.
        if let Some(trace) = self.diagnostic_trace.get()
            && let Some(generation) = media.output_generation
            && let Some((request, crop)) = &verified.crop
        {
            trace.preview(media.id, generation, *request, crop.clone());
        }
        Ok(())
    }

    fn accept_publication_with_floor(
        &mut self,
        media: &Media,
        closed_ms: i64,
        routes: &[RouteId],
        rollover_floor: Option<i64>,
    ) -> Result<(), MediaError> {
        self.accept_publication_with(media, closed_ms, routes, None, rollover_floor)
    }

    fn accept_publication_with(
        &mut self,
        media: &Media,
        closed_ms: i64,
        routes: &[RouteId],
        verified: Option<&owned_preview::VerifiedPreview>,
        rollover_floor: Option<i64>,
    ) -> Result<(), MediaError> {
        if media.owned_preview != verified.is_some() {
            return Err(MediaError::Unavailable);
        }
        let id = media.id;
        let started_ms = (media.journal_bytes() != 0)
            .then(wall_time_ms)
            .transpose()?;
        let tx = self.storage.db.transaction()?;
        if let Some(verified) = verified {
            let updated = tx.execute(
                "UPDATE media SET preview_final_identity = output_identity, preview_final_bytes = ?2,
                     preview_final_digest = ?3, preview_final_generation = output_generation, output_dirty = 0
                 WHERE id = ?1 AND owned_preview = 1 AND phase = 'writing' AND output_dirty = 1
                   AND output_generation = ?4 AND output_identity = ?5 AND output_bytes >= ?2
                   AND replay_source_bytes > 0 AND replay_journal_bytes > 0",
                (id.0, verified.bytes, &verified.digest[..], media.output_generation, &media.output),
            )?;
            if updated != 1 {
                return Err(MediaError::Unavailable);
            }
        }
        let updated = tx.execute(
            "UPDATE media SET phase = 'publishing', closed_ms = ?1, publication_started_ms = ?3
             WHERE id = ?2 AND phase = 'writing' AND writeback_failed = 0 AND writeback_pending = 0
               AND (handoff = 0 OR (handoff_failed = 0 AND handoff_pending = 0
                 AND replacement_pending = 0 AND EXISTS (
                   SELECT 1 FROM recording_outcomes r WHERE r.media = media.id
                     AND r.claim = media.output_identity AND r.generation = media.output_generation
                     AND r.closed_ms = ?1 AND r.bytes = ?4 AND r.bytes <= media.output_bytes
                     AND r.generation = ?5 AND r.claim = ?6)))",
            (
                closed_ms,
                id.0,
                started_ms,
                media.validated_bytes,
                media.output_generation,
                &media.output,
            ),
        )?;
        if updated != 1 {
            return Err(MediaError::File);
        }
        if let Some(floor) = rollover_floor {
            let updated = tx.execute(
                "UPDATE recording_rollovers SET floor_ns = ?2
                 WHERE parent = ?1 AND pinned = 1 AND floor_ns IS NULL",
                (id.0, floor),
            )?;
            if updated != 1 {
                return Err(MediaError::Unavailable);
            }
        }
        if media.automatic_preview {
            let jobs = tx.execute(
                "INSERT INTO media_jobs(media, media_key, route, incident_key, kind)
                 SELECT m.id, m.id, i.route, i.incident, 'preview'
                 FROM media m JOIN pending_preview_intents i ON i.incident = m.spool_incident
                 WHERE m.id = ? AND i.job IS NULL
                   AND (m.owned_preview = 0 OR EXISTS (
                       SELECT 1 FROM delivery_route_policy p WHERE p.route = i.route AND p.allowed = 1
                   ))
                 ORDER BY i.route",
                [id.0],
            )?;
            if jobs == 0
                && !(media.owned_preview
                    && tx.query_row(
                        "SELECT EXISTS (SELECT 1 FROM pending_preview_intents i
                     JOIN media_jobs j ON j.id = i.job
                     WHERE j.media = ?)",
                        [id.0],
                        |row| row.get::<_, bool>(0),
                    )?)
            {
                return Err(MediaError::Unavailable);
            }
            tx.execute(
                "UPDATE preview_intents AS i SET job = j.id
                 FROM media_jobs j WHERE j.media = ? AND i.incident = j.incident_key
                 AND i.route = j.route",
                [id.0],
            )?;
        } else {
            let registered = tx.execute(
                "INSERT INTO media_jobs(media, media_key, route, incident_key, part_key, kind)
                 SELECT m.id, m.id, i.route, p.incident_id, p.id, 'archive'
                 FROM media m JOIN event_parts p ON p.id = m.part
                 JOIN preview_intents i ON i.incident = p.incident_id
                 WHERE m.id = ? ORDER BY i.route
                 ON CONFLICT(media_key, route) DO NOTHING",
                [id.0],
            )?;
            if registered == 0
                && !tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM media_jobs WHERE media_key = ?)",
                    [id.0],
                    |row| row.get::<_, bool>(0),
                )?
            {
                if (media.part.is_none() && routes.is_empty())
                    || routes.len() > self.storage.delivery_routes.len()
                    || routes.iter().enumerate().any(|(i, route)| {
                        !self.storage.delivery_routes.contains(route) || routes[..i].contains(route)
                    })
                {
                    return Err(MediaError::Unavailable);
                }
                for route in routes {
                    tx.execute(
                        "INSERT INTO media_jobs(media, media_key, route, incident_key, part_key, kind)
                         SELECT m.id, m.id, ?, coalesce(p.incident_id, m.spool_incident), m.part,
                                CASE WHEN m.part IS NULL THEN 'legacy_spool' ELSE 'archive' END
                         FROM media m LEFT JOIN event_parts p ON p.id = m.part WHERE m.id = ?",
                        (route.0 as i64, id.0),
                    )?;
                }
            }
        }
        tx.commit()?;
        self.writers.remove(&id);
        Ok(())
    }

    #[cfg(test)]
    fn prepare_publication(
        &mut self,
        id: MediaId,
        closed_ms: i64,
        routes: &[RouteId],
    ) -> Result<(), MediaError> {
        producer::Owner::Local(self).select_publication(id, closed_ms, routes)?;
        Ok(())
    }

    #[cfg(test)]
    fn install(&self, media: &Media) -> Result<u64, MediaError> {
        self.file_io(media).install(media, &|| Ok(()))
    }

    fn commit_publication(
        &mut self,
        file: &FileTransition,
        size: u64,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        let media = &file.media;
        let retained = file.retained.get().copied();
        let tx = self
            .storage
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        check()?;
        if media.owned_preview {
            // Shutdown can close admission while SQLite waits for the writer.
            if self.owner.admission.is_closed() {
                return Err(MediaError::Unavailable);
            }
            let incident = IncidentId(media.spool_incident.ok_or(MediaError::File)?);
            let now = file.preview_clock.ok_or(MediaError::File)?.now();
            if !Self::preview_eligible(&tx, incident, now)? {
                return Err(MediaError::Unavailable);
            }
        }
        let updated = tx.execute(
            "UPDATE media SET phase = 'ready', source_bytes = ?1,
               output_bytes = CASE WHEN ?5 THEN source_bytes ELSE 0 END,
               journal_fragment_bytes = coalesce(?6, CASE WHEN ?5 THEN journal_fragment_bytes ELSE 0 END),
               journal_terminal_bytes = CASE WHEN ?5 AND ?6 IS NULL THEN journal_terminal_bytes ELSE 0 END,
               journal_identity = CASE WHEN ?5 OR ?6 IS NOT NULL THEN journal_identity END,
               source_identity = CASE WHEN owned_preview = 0 THEN source_identity END,
               output_identity = CASE WHEN owned_preview = 0 THEN output_identity END,
               archive_preview_pinned = ?5, preview_overhead = 0
             WHERE id = ?2 AND phase = 'publishing'
               AND (handoff = 0 OR (output_identity = ?3 AND output_generation = ?4 AND EXISTS (
                   SELECT 1 FROM recording_outcomes r WHERE r.media = media.id
                     AND r.claim = media.output_identity AND r.generation = media.output_generation
                     AND r.bytes = ?1 AND r.closed_ms = media.closed_ms)))
               AND (owned_preview = 0 OR (
                   preview_final_identity = ?3 AND output_identity = ?3
                   AND preview_final_generation = ?4 AND output_generation = ?4
                   AND preview_final_bytes = ?1 AND output_dirty = 0
                   AND EXISTS (SELECT 1 FROM pending_preview_intents i
                               JOIN delivery_route_policy p ON p.route = i.route AND p.allowed = 1
                               WHERE i.incident = media.spool_incident AND i.job > p.revoked_job)
               ))",
            (
                size,
                media.id.0,
                &media.output,
                media.output_generation,
                media.pin_archive,
                retained.map(|(_, journal)| journal),
            ),
        )?;
        if updated != 1 {
            return Err(MediaError::Unavailable);
        }
        if media.owned_preview {
            tx.execute(
                "UPDATE owned_preview_requests SET custody_acquired = 1 WHERE incident = ?",
                [media.spool_incident],
            )?;
        }
        if let Some((source, journal)) = retained {
            let changed = tx.execute(
                "UPDATE recording_rollovers SET source_limit = ?2, journal_limit = ?3
                 WHERE parent = ?1 AND pinned = 1",
                (media.id.0, source, journal),
            )?;
            if changed != 1 {
                return Err(MediaError::Unavailable);
            }
        }
        if media.handoff || media.owned_preview {
            let ready = file.ready.get().ok_or(MediaError::File)?;
            if media.validated_bytes != Some(size) || !ready.has_length_and_unchanged_entry(size)? {
                return Err(MediaError::File);
            }
        }
        MediaProducer::settle_rollover_audio(&tx, media.id, true)?;
        if media.journal_bytes() != 0 {
            // Dispatch becomes eligible at commit, after publication checks.
            tx.execute(
                "UPDATE media SET published_ms = max(publication_started_ms, ?1) WHERE id = ?2",
                (wall_time_ms()?, media.id.0),
            )?;
        }
        tx.commit()?;
        self.wake_delivery();
        self.recovery_failures
            .retain(|failure| failure.media != media.id);
        Ok(())
    }

    pub fn jobs_after(
        &self,
        id: MediaId,
        after: Option<MediaJobId>,
    ) -> Result<Vec<(MediaJobId, RouteId)>, MediaError> {
        self.all_jobs_after_at(id, after, wall_time_ms()?)
    }

    /// Offer automatic obligations only. Incident-linked legacy spool sends
    /// are available through the existing per-media API.
    pub fn automatic_jobs_after(
        &self,
        id: MediaId,
        after: Option<MediaJobId>,
    ) -> Result<Vec<(MediaJobId, RouteId)>, MediaError> {
        self.jobs_after_at(id, after, wall_time_ms()?, true)
    }

    /// List automatic work eligible at the supplied UTC millisecond time.
    pub fn automatic_jobs_after_at(
        &self,
        id: MediaId,
        after: Option<MediaJobId>,
        now_ms: i64,
    ) -> Result<Vec<(MediaJobId, RouteId)>, MediaError> {
        self.jobs_after_at(id, after, now_ms, true)
    }

    /// List eligible automatic and legacy jobs at the supplied UTC millisecond time.
    pub fn all_jobs_after_at(
        &self,
        id: MediaId,
        after: Option<MediaJobId>,
        now_ms: i64,
    ) -> Result<Vec<(MediaJobId, RouteId)>, MediaError> {
        self.jobs_after_at(id, after, now_ms, false)
    }

    fn jobs_after_at(
        &self,
        id: MediaId,
        after: Option<MediaJobId>,
        now_ms: i64,
        automatic_only: bool,
    ) -> Result<Vec<(MediaJobId, RouteId)>, MediaError> {
        if self.settling_owned_preview() == Some(id) {
            return Ok(Vec::new());
        }
        let mut query = self.storage.db.prepare(
            "SELECT r.id, r.route, coalesce(r.owned_expires_ms, min(r.closed_ms, 9223372036854775807 - ?6) + ?6) FROM ready_media_jobs r JOIN media_jobs j USING (id)
             WHERE r.media = ?1 AND r.id > ?2 AND (?7 OR r.owned_expires_ms IS NULL)
               AND ((r.kind = 'legacy_spool' AND NOT ?3) OR (r.kind != 'legacy_spool'
                   AND r.retry_at_ms <= ?4 AND j.attempt_count < ?5 AND NOT EXISTS (
                       SELECT 1 FROM delivery_attempts a WHERE a.job = r.id AND a.outcome IS NULL
                   )
               ))
             ORDER BY r.id",
        )?;
        let mut rows = query.query((
            id.0,
            after.map_or(0, |id| id.0),
            automatic_only,
            now_ms,
            self.delivery.max_attempts,
            self.retention_ms,
            self.owned_preview_delivery_admitted(),
        ))?;
        let mut offered = Vec::new();
        while offered.len() < BATCH as usize {
            let Some(row) = rows.next()? else { break };
            let route = RouteId(row.get::<_, i64>(1)? as u64);
            if self.dispatch_allowed(route, row.get(2)?, now_ms) {
                offered.push((MediaJobId(row.get(0)?), route));
            }
        }
        Ok(offered)
    }

    fn owned_preview_delivery_admitted(&self) -> bool {
        self.owner.preflight.is_none() || self.owner.admission.delivery_ready()
    }

    fn dispatch_allowed(&self, route: RouteId, expires_ms: i64, now_ms: i64) -> bool {
        self.storage.delivery_routes.contains(&route) && expires_ms > now_ms
    }

    fn delivery_age_cutoff(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub(self.retention_ms)
    }

    /// Legacy spool lease. Automatic delivery uses a persisted preparation.
    pub fn lease(&mut self, job: MediaJobId) -> Result<UploadLease, MediaError> {
        let now_ms = wall_time_ms()?;
        let source = self.dispatch_source(job, now_ms)?;
        if source.kind.is_some() {
            return Err(MediaError::Unavailable);
        }
        self.require_lease_slot(job)?;
        self.lease_source(job, source.media, Instant::now() + self.lease_time)
    }

    fn require_lease_slot(&mut self, job: MediaJobId) -> Result<(), MediaError> {
        self.leases.retain(|_, (_, lease)| lease.strong_count() > 0);
        if self.leases.len() >= self.lease_limit || self.leases.contains_key(&job) {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn dispatch_source(&self, job: MediaJobId, now_ms: i64) -> Result<DispatchSource, MediaError> {
        let source = self
            .storage
            .db
            .query_row(
                "SELECT media, route, kind, coalesce(owned_expires_ms, min(closed_ms, 9223372036854775807 - ?2) + ?2)
                 FROM ready_media_jobs WHERE id = ?1 AND (?3 OR owned_expires_ms IS NULL)",
                (job.0, self.retention_ms, self.owned_preview_delivery_admitted()),
                |row| {
                    let kind = match row.get::<_, String>(2)?.as_str() {
                        "preview" => Some(SourceKind::Preview),
                        "archive" => Some(SourceKind::Archive),
                        "legacy_spool" => None,
                        _ => return Err(rusqlite::Error::InvalidQuery),
                    };
                    Ok(DispatchSource {
                        media: MediaId(row.get(0)?),
                        route: RouteId(row.get::<_, i64>(1)? as u64),
                        kind,
                        expires_ms: row.get(3)?,
                    })
                },
            )
            .optional()?
            .ok_or(MediaError::Unavailable)?;
        if self.settling_owned_preview() == Some(source.media)
            || !self.dispatch_allowed(source.route, source.expires_ms, now_ms)
        {
            return Err(MediaError::Unavailable);
        }
        Ok(source)
    }

    #[cfg(test)]
    fn lease_at(&mut self, job: MediaJobId, now_ms: i64) -> Result<UploadLease, MediaError> {
        self.require_lease_slot(job)?;
        let source = self.dispatch_source(job, now_ms)?;
        self.lease_source(job, source.media, Instant::now() + self.lease_time)
    }

    fn lease_source(
        &mut self,
        job: MediaJobId,
        id: MediaId,
        deadline: Instant,
    ) -> Result<UploadLease, MediaError> {
        let media = self.get(id, "ready")?;
        let source = self.source_claim(&media);
        let mut lease = self.reserve_upload_lease(job, &media, deadline);
        if !source.open(&mut lease, || Ok(()))? {
            return Err(MediaError::File);
        }
        Ok(lease)
    }

    fn reserve_upload_lease(
        &mut self,
        job: MediaJobId,
        media: &Media,
        deadline: Instant,
    ) -> UploadLease {
        let held = Arc::new(AtomicBool::new(false));
        self.leases.insert(job, (media.id, Arc::downgrade(&held)));
        UploadLease {
            file: None,
            recorder_archive: None,
            byte_len: media.source_bytes,
            job,
            deadline,
            held: Some(held),
            owner: Arc::clone(&self.owner),
            delivery_signal: self.delivery_signal.clone(),
        }
    }

    fn source_claim(&self, media: &Media) -> SourceClaim {
        SourceClaim {
            path: self.ready_path(media),
            identity: if media.owned_preview {
                &media.preview_final
            } else if media.part.is_some() {
                &media.output
            } else {
                &media.source
            }
            .clone(),
            digest: media.preview_digest.clone(),
            observe_identity: self.observe_identity,
        }
    }

    /// Whole-job confirmation is available only for legacy spool sends.
    pub fn confirm(&mut self, lease: &UploadLease) -> Result<(), MediaError> {
        if !Arc::ptr_eq(&self.owner, &lease.owner) || Instant::now() >= lease.deadline {
            return Err(MediaError::Unavailable);
        }
        let updated = self.storage.db.execute(
            "UPDATE media_jobs SET confirmed = 1
             WHERE id = ? AND kind = 'legacy_spool' AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
            [lease.job.0],
        )?;
        if updated != 1 {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn begin_preview_retirement(&mut self, id: MediaId, phase: &str) -> Result<bool, MediaError> {
        let updated = self.storage.db.execute(
            "UPDATE media SET phase = 'deleting', closed_ms = NULL
             WHERE id = ? AND phase = ? AND automatic_preview = 1
               AND (phase = 'deleting' OR NOT EXISTS (
                   SELECT 1 FROM pending_preview_intents WHERE incident = media.spool_incident
               ))",
            (id.0, phase),
        )?;
        if updated != 0 {
            self.writers.remove(&id);
        }
        Ok(updated != 0)
    }

    /// Reclaim a published preview once every destination is terminal and all
    /// its live leases have stopped. Call again after a live lease is dropped.
    /// Returns true if this call removed the storage row.
    pub fn reclaim_preview(&mut self, id: MediaId) -> Result<bool, MediaError> {
        producer::Owner::Local(self).reclaim_preview(id)
    }

    fn lease_playback(&mut self, id: MediaId) -> PlaybackLease {
        self.playbacks.retain(|_, held| held.strong_count() > 0);
        let held = self.playbacks.entry(id).or_default();
        let token = held.upgrade().unwrap_or_else(|| {
            let token = Arc::new(());
            *held = Arc::downgrade(&token);
            token
        });
        PlaybackLease {
            held: Some(token),
            _owner: Arc::clone(&self.owner),
            signal: self.delivery_signal.clone(),
        }
    }

    fn select_preview_deletion(&mut self, id: MediaId) -> Result<Option<Media>, MediaError> {
        if self.is_leased(id) || self.file_operation_active(id) {
            return Ok(None);
        }
        let updated = self.storage.db.execute(
            "UPDATE media SET preview_deleting = 1
             WHERE id = ? AND phase = 'ready' AND automatic_preview = 1 AND (preview_deleting = 1 OR NOT EXISTS (
                 SELECT 1 FROM pending_preview_intents WHERE incident = media.spool_incident
             ))",
            [id.0],
        )?;
        // Preserve the retirement intent while a reader still owns the inode.
        if updated == 0 || self.playback_is_leased(id) {
            return Ok(None);
        }
        self.playbacks.remove(&id);
        self.get(id, "ready").map(Some)
    }

    fn commit_preview_deletion(&mut self, id: MediaId) -> Result<(), MediaError> {
        let deleted = self.storage.db.execute(
            "DELETE FROM media WHERE id = ? AND phase = 'ready' AND preview_deleting = 1",
            [id.0],
        )?;
        if deleted != 1 {
            return Err(MediaError::Unavailable);
        }
        self.recovery_failures.retain(|failure| failure.media != id);
        Ok(())
    }

    fn preview_page(&mut self) -> Result<(Vec<(MediaId, String)>, bool), MediaError> {
        let mut sweep = self.preview_sweep;
        let page = self.preview_page_with(&mut sweep)?;
        self.preview_sweep = sweep;
        Ok(page)
    }

    fn preview_page_with(
        &self,
        sweep: &mut Sweep,
    ) -> Result<(Vec<(MediaId, String)>, bool), MediaError> {
        let page = sweep.page(
            &self.storage.db,
            LAST_MEDIA,
            "SELECT id, phase, preview_deleting = 1 OR phase = 'deleting' OR NOT EXISTS (
                 SELECT 1 FROM pending_preview_intents WHERE incident = media.spool_incident
             )
             FROM media INDEXED BY media_previews_by_id
             WHERE automatic_preview = 1 AND id > ? AND id <= ? ORDER BY id LIMIT ?",
            |row| Ok((row.get::<_, String>(1)?, row.get::<_, bool>(2)?)),
        )?;
        let selected = page
            .into_iter()
            .filter_map(|(id, (phase, terminal))| terminal.then_some((MediaId(id), phase)))
            .collect();
        Ok((selected, sweep.more()))
    }

    fn select_preview_cleanup(
        &mut self,
        id: MediaId,
        phase: &str,
    ) -> Result<Option<Media>, MediaError> {
        if phase == "ready" {
            return self.select_preview_deletion(id);
        }
        if self.require_idle_writer(id).is_err() {
            return Ok(None);
        }
        if self.begin_preview_retirement(id, phase)? {
            self.get(id, "deleting").map(Some)
        } else {
            Ok(None)
        }
    }

    fn record_recovery_failure(
        &mut self,
        media: MediaId,
        transition: RecoveryTransition,
        error: MediaError,
    ) {
        self.recovery_failures
            .retain(|failure| failure.media != media);
        if self.recovery_failures.len() == MAX_RECOVERY_FAILURES {
            self.recovery_failures.remove(0);
        }
        self.recovery_failures.push(RecoveryFailure {
            media,
            transition,
            error,
        });
    }

    fn file_operation_active(&self, id: MediaId) -> bool {
        self.file_operations
            .get(&id)
            .is_some_and(|operation| operation.strong_count() > 0)
    }

    fn start_file_operation(&mut self, id: MediaId) -> FileOperation {
        debug_assert!(!self.file_operation_active(id));
        self.file_operations
            .retain(|_, operation| operation.strong_count() > 0);
        let token = Arc::new(());
        self.file_operations.insert(id, Arc::downgrade(&token));
        FileOperation {
            _token: token,
            owner: Arc::clone(&self.owner),
        }
    }

    fn select_file_transition(
        &mut self,
        media: Media,
        transition: RecoveryTransition,
    ) -> FileTransition {
        let operation = self.start_file_operation(media.id);
        let preview_pool = media.owned_preview.then(|| {
            let budget = self.writer_budget(Volume::Spool);
            (Arc::clone(&self.spaces[budget.pool]), budget)
        });
        FileTransition {
            io: self.file_io(&media),
            media,
            transition,
            ready: OnceLock::new(),
            preview_clock: None,
            preview_input: None,
            preview_recovery: OnceLock::new(),
            preview_pool,
            retained: OnceLock::new(),
            _operation: operation,
        }
    }

    fn finish_file_transition<'a>(
        &mut self,
        file: &'a FileTransition,
        size: u64,
    ) -> Result<FileCleanup<'a>, MediaError> {
        self.finish_file_transition_checked(file, size, &|| Ok(()))
    }

    fn finish_file_transition_checked<'a>(
        &mut self,
        file: &'a FileTransition,
        size: u64,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<FileCleanup<'a>, MediaError> {
        let media = &file.media;
        if media.owned_preview && file.transition == RecoveryTransition::Publication {
            let clock = file.preview_clock.ok_or(MediaError::File)?;
            self.eligible_owned_preview(
                IncidentId(media.spool_incident.ok_or(MediaError::File)?),
                clock.now(),
            )?;
        }
        if let Some(recovery) = file.preview_recovery.get() {
            self.commit_preview_publication_recovery(media, *recovery)?;
            return Ok(FileCleanup {
                claims: [None, None, None],
                grant: None,
                writer_retry_signal: Weak::new(),
                _slot: None,
                _transition: file,
            });
        }
        match file.transition {
            RecoveryTransition::Publication => {
                self.commit_publication(file, size, check)?;
                if media.owned_preview
                    && let Some(trace) = self.diagnostic_trace.get()
                {
                    trace.preview_ready(media.id, media.output_generation);
                }
            }
            RecoveryTransition::Retirement => self.commit_retirement(media)?,
            RecoveryTransition::PreviewDeletion => self.commit_preview_deletion(media.id)?,
            RecoveryTransition::ArchivePreviewCleanup => {
                self.clear_archive_preview_pin(media.id)?
            }
            RecoveryTransition::PreviewVerification | RecoveryTransition::Recording => {
                unreachable!("diagnostic has no file transition")
            }
        }
        let claims = [
            self.pending_claims.remove(&self.source_path(media)),
            self.pending_claims.remove(&file.io.output.path),
            self.pending_claims.remove(&file.io.journal.path),
        ];
        let grant = (file.transition == RecoveryTransition::Publication
            || (file.transition == RecoveryTransition::Retirement && media.closed_ms.is_none()))
        .then(|| {
            let mut release = self.grant_release(media);
            if media.pinned_source.is_some() {
                let (source, journal) = file
                    .retained
                    .get()
                    .copied()
                    .unwrap_or((media.source_bytes, media.journal_bytes()));
                release.keep_stage(source, journal, self.writer_budget(media.volume()).unit);
            }
            release
        });
        let slot = grant.as_ref().map(|_| {
            self.closing_writers
                .retain(|(_, slot)| slot.strong_count() != 0);
            let slot = Arc::new(());
            if media.owned_preview {
                self.closing_owned_preview = Some((media.id, Arc::downgrade(&slot)));
            }
            self.closing_writers
                .push((media.part.is_none(), Arc::downgrade(&slot)));
            slot
        });
        Ok(FileCleanup {
            claims,
            grant,
            writer_retry_signal: if self.writer_retries.is_some() || media.owned_preview {
                self.delivery_signal.clone()
            } else {
                Weak::new()
            },
            _slot: slot,
            _transition: file,
        })
    }

    fn settling_owned_preview(&self) -> Option<MediaId> {
        self.closing_owned_preview
            .as_ref()
            .and_then(|(id, slot)| (slot.strong_count() != 0).then_some(*id))
    }

    fn require_idle_writer(&self, id: MediaId) -> Result<(), MediaError> {
        if self.file_operation_active(id)
            || self
                .writers
                .get(&id)
                .is_some_and(|writer| writer.strong_count() > 0)
        {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn file_io(&self, media: &Media) -> FileIo {
        let source = self.source_path(media);
        let output = if media.owned_preview {
            self.owned_preview_path(media.id, "output", media.replacement_attempt)
        } else if media.replacement_attempt == 0 {
            self.output_path(media.id)
        } else {
            self.archive.path.join(format!(
                "media-{}.output-{}",
                media.id.0, media.replacement_attempt
            ))
        };
        let claim = |path: PathBuf, registered: Option<&Vec<u8>>| {
            let identity = registered.cloned().or_else(|| {
                self.pending_claims
                    .get(&path)
                    .map(|(_, claim)| claim.to_vec())
            });
            SourceClaim {
                path,
                identity,
                digest: None,
                observe_identity: self.observe_identity,
            }
        };
        FileIo {
            source: claim(source, media.source.as_ref()),
            output: claim(output, media.output.as_ref()),
            journal: claim(
                if media.owned_preview {
                    self.owned_preview_path(media.id, "journal", media.preview_journal_attempt)
                } else {
                    self.journal_path(media.id)
                },
                media.journal.as_ref(),
            ),
            ready: self.source_claim(media),
            directory: Arc::clone(&self.budget(media.volume()).directory),
            #[cfg(test)]
            unlink: self.unlink,
        }
    }

    fn publication_deferred(&self, id: MediaId, preview: bool, handoff: bool) -> bool {
        (self.defer_producer_recovery && preview) || self.handoff_recovery_deferred(id, handoff)
    }

    fn handoff_recovery_deferred(&self, id: MediaId, handoff: bool) -> bool {
        self.defer_producer_recovery && handoff && id.0 <= self.writer_recovery_through
    }

    fn publication_page(&mut self) -> Result<(Vec<MediaId>, bool), MediaError> {
        let pending = self.publication_replay.page(
            &self.storage.db,
            LAST_MEDIA,
            "SELECT id, automatic_preview, handoff, owned_preview FROM media INDEXED BY media_publications_by_id
             WHERE phase = 'publishing' AND id > ? AND id <= ?
             ORDER BY id LIMIT ?",
            |row| Ok((row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        let ids = pending
            .into_iter()
            .filter_map(|(id, (preview, handoff, owned))| {
                let id = MediaId(id);
                (!(self.defer_owned_preview_replay && owned
                    || self.publication_deferred(id, preview, handoff)))
                .then_some(id)
            })
            .collect();
        Ok((ids, self.publication_replay.more()))
    }

    fn select_publication_replay(
        &mut self,
        id: MediaId,
        clock: owned_preview::PreviewClock,
        owned_startup: bool,
    ) -> Result<FileTransition, MediaError> {
        self.require_idle_writer(id)?;
        let media = self.get(id, "publishing")?;
        if !owned_startup
            && ((self.defer_owned_preview_replay && media.owned_preview)
                || self.publication_deferred(id, media.automatic_preview, media.handoff))
        {
            return Err(MediaError::Unavailable);
        }
        if media.owned_preview {
            self.eligible_owned_preview(
                IncidentId(media.spool_incident.ok_or(MediaError::File)?),
                clock.now(),
            )?;
        }
        let mut file = self.select_file_transition(media, RecoveryTransition::Publication);
        if file.media.owned_preview {
            self.bind_preview_publication(&mut file, clock)?;
        }
        Ok(file)
    }

    fn get(&self, id: MediaId, phase: &str) -> Result<Media, MediaError> {
        self.storage
            .db
            .query_row(
                &format!("SELECT {FIELDS} FROM media WHERE id = ? AND phase = ?"),
                (id.0, phase),
                Media::row,
            )
            .optional()?
            .ok_or(MediaError::Unavailable)
    }

    fn budget(&self, volume: Volume) -> &Budget {
        match volume {
            Volume::Archive => &self.archive,
            Volume::Spool => &self.spool,
        }
    }

    fn source_path(&self, media: &Media) -> PathBuf {
        if media.owned_preview {
            return self.owned_preview_path(media.id, "stage", media.preview_source_attempt);
        }
        self.budget(media.volume())
            .path
            .join(format!("media-{}.stage", media.id.0))
    }

    fn output_path(&self, id: MediaId) -> PathBuf {
        self.archive.path.join(format!("media-{}.output", id.0))
    }

    fn journal_path(&self, id: MediaId) -> PathBuf {
        self.archive.path.join(format!("media-{}.journal", id.0))
    }

    fn ready_path(&self, media: &Media) -> PathBuf {
        match media.part {
            Some(part) => self.archive.path.join(format!("part-{part}.mp4")),
            None if media.owned_preview => {
                owned_preview::final_path(&self.spool.path, media.id, media.preview_final_attempt)
            }
            None => self.source_path(media),
        }
    }
}

struct FileOperation {
    _token: Arc<()>,
    owner: Arc<StoreOwner>,
}

pub(crate) struct FileTransition {
    media: Media,
    transition: RecoveryTransition,
    io: FileIo,
    ready: OnceLock<ReadyFile>,
    preview_clock: Option<owned_preview::PreviewClock>,
    preview_input: Option<owned_preview::CheckedInput>,
    preview_recovery: OnceLock<owned_preview::PublicationRecovery>,
    preview_pool: Option<(Arc<Mutex<WriteSpace>>, WriterBudget)>,
    retained: OnceLock<(u64, u64)>,
    _operation: FileOperation,
}

impl FileTransition {
    #[cfg(test)]
    pub(crate) fn run(&self) -> Result<u64, MediaError> {
        self.run_checked(&|| Ok(()))
    }

    fn run_checked(&self, check: &impl Fn() -> Result<(), MediaError>) -> Result<u64, MediaError> {
        check()?;
        if let Some((pool, budget)) = &self.preview_pool {
            if self.transition == RecoveryTransition::Publication {
                match self.inspect_preview_publication(check)? {
                    owned_preview::PublicationInspection::Install
                        if FileIo::open_checked(&self.io.ready, check)?.is_none() =>
                    {
                        let mut space = pool.lock().map_err(|_| MediaError::File)?;
                        check()?;
                        owned_preview::check_headroom(&mut space, budget, self.media.id)?;
                    }
                    owned_preview::PublicationInspection::Install => {}
                    owned_preview::PublicationInspection::Recover(recovery) => {
                        if recovery.invalidates_output() {
                            pool.lock()
                                .map_err(|_| MediaError::File)?
                                .files
                                .remove(&(self.media.id, WriterFile::Output));
                        }
                        self.preview_recovery
                            .set(recovery)
                            .map_err(|_| MediaError::Unavailable)?;
                        return Ok(0);
                    }
                }
            }
            let result = self.io.run(
                &self.media,
                self.transition,
                &self.ready,
                &self.retained,
                check,
            );
            let interrupted = result.is_err() && check().is_err();
            let discard = [
                (WriterFile::Source, &self.io.source),
                (WriterFile::Journal, &self.io.journal),
                (WriterFile::Output, &self.io.output),
            ]
            .map(|(kind, claim)| {
                (result.is_ok() || interrupted || !matches!(FileIo::open(claim), Ok(Some(_))))
                    .then_some(kind)
            });
            let mut space = pool.lock().map_err(|_| MediaError::File)?;
            for kind in discard.into_iter().flatten() {
                space.files.remove(&(self.media.id, kind));
            }
            return result;
        }
        self.io.run(
            &self.media,
            self.transition,
            &self.ready,
            &self.retained,
            check,
        )
    }
}

pub(crate) struct FileCleanup<'a> {
    claims: [Option<(File, [u8; CLAIM_BYTES])>; 3],
    grant: Option<GrantRelease>,
    writer_retry_signal: Weak<DeliverySignal>,
    _slot: Option<Arc<()>>,
    _transition: &'a FileTransition,
}

impl FileCleanup<'_> {
    /// Run outside the storage mutex while the transition still holds its fence.
    pub(crate) fn run(self) -> Result<(), MediaError> {
        drop(self.claims);
        if let Some(grant) = self.grant {
            grant.run()?;
        }
        drop(self._slot);
        if let Some(signal) = self.writer_retry_signal.upgrade() {
            signal.capacity_released();
        }
        Ok(())
    }
}

struct GrantRelease {
    space: Arc<Mutex<WriteSpace>>,
    id: MediaId,
    blocks: u128,
    files: &'static [WriterFile],
}

impl GrantRelease {
    fn keep_stage(&mut self, source: u64, journal: u64, unit: u64) {
        self.blocks -= grant_blocks(source, 0, journal, unit);
        self.files = &[WriterFile::Output];
    }

    fn run(self) -> Result<(), MediaError> {
        let mut space = self.space.lock().map_err(|_| MediaError::File)?;
        for &kind in self.files {
            space.files.remove(&(self.id, kind));
        }
        space.reserved -= self.blocks;
        Ok(())
    }
}

struct FileIo {
    source: SourceClaim,
    output: SourceClaim,
    journal: SourceClaim,
    ready: SourceClaim,
    directory: Arc<File>,
    #[cfg(test)]
    unlink: fn(&Path) -> io::Result<()>,
}

impl FileIo {
    fn open(claim: &SourceClaim) -> Result<Option<File>, MediaError> {
        Self::open_checked(claim, &|| Ok(()))
    }

    fn open_checked(
        claim: &SourceClaim,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<Option<File>, MediaError> {
        open_owned(
            &claim.path,
            claim.identity.as_deref(),
            false,
            claim.observe_identity,
            check,
        )
    }

    fn install(
        &self,
        media: &Media,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<u64, MediaError> {
        let (file, limit) = if media.part.is_some() || media.owned_preview {
            let file = match Self::open_checked(&self.ready, check)? {
                Some(file) => file,
                None => {
                    let file = Self::open_checked(&self.output, check)?.ok_or(MediaError::File)?;
                    Self::publication_size(media, &file, media.output_bytes)?;
                    check()?;
                    install_link(&file, &self.ready.path)?;
                    file
                }
            };
            (file, media.output_bytes)
        } else {
            (
                Self::open_checked(&self.source, check)?.ok_or(MediaError::File)?,
                media.source_bytes,
            )
        };
        let size = Self::publication_size(media, &file, limit)?;
        check()?;
        self.directory.sync_all()?;
        Ok(size)
    }

    fn publication_size(media: &Media, file: &File, ceiling: u64) -> Result<u64, MediaError> {
        let size = check_output(file, ceiling)?;
        if (media.handoff || media.owned_preview) && media.validated_bytes != Some(size) {
            return Err(MediaError::File);
        }
        Ok(size)
    }

    fn unlink_checked(
        &self,
        claim: &SourceClaim,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        if Self::open_checked(claim, check)?.is_some() {
            check()?;
            #[cfg(test)]
            (self.unlink)(&claim.path)?;
            #[cfg(not(test))]
            fs::remove_file(&claim.path)?;
        }
        Ok(())
    }

    fn remove_staging(
        &self,
        media: &Media,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        self.unlink_checked(&self.source, check)?;
        if media.part.is_some() || media.owned_preview {
            self.unlink_checked(&self.output, check)?;
        }
        if media.journal_bytes() != 0 {
            self.unlink_checked(&self.journal, check)?;
        }
        check()?;
        self.directory.sync_all()?;
        Ok(())
    }

    fn retained_sizes(
        &self,
        media: &Media,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<(u64, u64), MediaError> {
        let length = |claim, checkpoint: Option<u64>, limit| {
            let file = Self::open_checked(claim, check)?.ok_or(MediaError::File)?;
            let stat = file.metadata()?;
            if stat.nlink() != 1 || !(checkpoint.unwrap_or(0)..=limit).contains(&stat.len()) {
                return Err(MediaError::File);
            }
            file.sync_all()?;
            Ok(stat.len())
        };
        Ok((
            length(
                &self.source,
                media.replay_source_bytes,
                media.pinned_source.unwrap_or(media.source_bytes),
            )?,
            length(
                &self.journal,
                media.replay_journal_bytes,
                media.journal_bytes(),
            )?,
        ))
    }

    fn run(
        &self,
        media: &Media,
        transition: RecoveryTransition,
        ready_descriptor: &OnceLock<ReadyFile>,
        retained: &OnceLock<(u64, u64)>,
        check: &impl Fn() -> Result<(), MediaError>,
    ) -> Result<u64, MediaError> {
        match transition {
            RecoveryTransition::Publication => {
                let size = self.install(media, check)?;
                if media.owned_preview {
                    let installed =
                        Self::open_checked(&self.ready, check)?.ok_or(MediaError::File)?;
                    let staging = Self::open_checked(&self.output, check)?;
                    if !owned_preview::has_expected_links(&installed, staging.as_ref())?
                        || !owned_preview::matches_accepted_checked(media, &installed, check)?
                    {
                        return Err(MediaError::File);
                    }
                }
                if media.owned_preview {
                    self.unlink_checked(&self.output, check)?;
                    let installed =
                        Self::open_checked(&self.ready, check)?.ok_or(MediaError::File)?;
                    if !owned_preview::has_expected_links(&installed, None)? {
                        return Err(MediaError::File);
                    }
                    self.unlink_checked(&self.source, check)?;
                    self.unlink_checked(&self.journal, check)?;
                    check()?;
                    self.directory.sync_all()?;
                } else if media.pin_archive || media.pinned_source.is_some() {
                    if media.pinned_source.is_some() && !media.pin_archive {
                        retained
                            .set(self.retained_sizes(media, check)?)
                            .map_err(|_| MediaError::Unavailable)?;
                    }
                    self.unlink_checked(&self.output, check)?;
                    check()?;
                    self.directory.sync_all()?;
                } else if media.part.is_some() {
                    self.remove_staging(media, check)?;
                }
                if media.handoff || media.owned_preview {
                    let ready = Self::open_checked(&self.ready, check)?.ok_or(MediaError::File)?;
                    Self::publication_size(media, &ready, media.output_bytes)?;
                    check()?;
                    let ready = ReadyFile::watch(ready)?;
                    // Arm the watch before verifying the public name again.
                    // Subsequent moves or unlink events invalidate this turn.
                    let named = Self::open_checked(&self.ready, check)?.ok_or(MediaError::File)?;
                    if media.owned_preview {
                        owned_preview::verify_final(media, &named, size, check)?;
                    }
                    ready_descriptor
                        .set(ready)
                        .map_err(|_| MediaError::Unavailable)?;
                }
                Ok(size)
            }
            RecoveryTransition::ArchivePreviewCleanup => {
                self.remove_staging(media, check)?;
                Ok(0)
            }
            RecoveryTransition::Retirement if media.closed_ms.is_none() => {
                if media.owned_preview {
                    self.unlink_checked(&self.ready, check)?;
                }
                self.remove_staging(media, check)?;
                Ok(0)
            }
            RecoveryTransition::Retirement | RecoveryTransition::PreviewDeletion => {
                if media.archive_pinned {
                    self.remove_staging(media, check)?;
                }
                self.unlink_checked(&self.ready, check)?;
                check()?;
                self.directory.sync_all()?;
                Ok(0)
            }
            RecoveryTransition::PreviewVerification | RecoveryTransition::Recording => {
                unreachable!("diagnostic has no file transition")
            }
        }
    }
}

#[derive(Clone)]
struct SourceClaim {
    path: PathBuf,
    identity: Option<Vec<u8>>,
    digest: Option<Vec<u8>>,
    observe_identity: ObserveIdentity,
}

impl SourceClaim {
    fn has_malformed_identity(&self) -> bool {
        self.identity
            .as_ref()
            .is_some_and(|identity| identity.len() != CLAIM_BYTES)
    }

    fn create_entry(&self) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&self.path)
    }

    fn verified_file(
        &self,
        bytes: u64,
        check: impl Fn() -> Result<(), MediaError>,
    ) -> Result<Option<File>, MediaError> {
        let Some(file) = open_owned(
            &self.path,
            self.identity.as_deref(),
            false,
            self.observe_identity,
            &check,
        )?
        else {
            return Ok(None);
        };
        let metadata = file.metadata();
        check()?;
        if metadata?.len() != bytes {
            return Ok(None);
        }
        if let Some(digest) = &self.digest
            && !owned_preview::matches_digest_checked(&file, bytes, digest, &check)?
        {
            return Ok(None);
        }
        check()?;
        Ok(Some(file))
    }

    fn open(
        &self,
        lease: &mut UploadLease,
        check: impl Fn() -> Result<(), MediaError>,
    ) -> Result<bool, MediaError> {
        lease.recorder_archive = None;
        lease.file = self
            .verified_file(lease.byte_len, check)?
            .map(|file| file.take(lease.byte_len));
        Ok(lease.file.is_some())
    }
}

fn open_owned(
    path: &Path,
    expected: Option<&[u8]>,
    writable: bool,
    observe: ObserveIdentity,
    check: impl Fn() -> Result<(), MediaError>,
) -> Result<Option<File>, MediaError> {
    check()?;
    let Some(expected) = expected else {
        return Ok(None);
    };
    let expected: &[u8; CLAIM_BYTES] = expected.try_into().map_err(|_| MediaError::File)?;
    let metadata = fs::symlink_metadata(path);
    check()?;
    match metadata {
        Ok(metadata) if metadata.is_file() && metadata.ino().to_le_bytes() == expected[25..33] => {}
        Ok(_) => return Ok(None),
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let file = OpenOptions::new()
        .read(true)
        .write(writable)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path);
    check()?;
    let file = match file {
        Ok(file) => file,
        Err(error)
            if error.kind() == io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ELOOP) =>
        {
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    let metadata = file.metadata();
    check()?;
    let metadata = metadata?;
    if !metadata.is_file() {
        return Ok(None);
    }
    let identity = observe(&file, &metadata);
    check()?;
    Ok((identity?.encode()? == *expected).then_some(file))
}

impl Budget {
    fn open(
        path: &Path,
        cap: Option<u64>,
        observe_identity: ObserveIdentity,
    ) -> Result<Self, MediaError> {
        let mut directory = open_directory(Path::new("/"))?;
        for component in path.iter().skip(1) {
            let child = descriptor_path(&directory).join(component);
            match fs::DirBuilder::new().mode(0o700).create(&child) {
                Ok(()) => directory.sync_all()?,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error.into()),
            }
            directory = open_directory(&child)?;
        }
        Self::from_directory(directory, cap, observe_identity)
    }

    fn from_directory(
        directory: File,
        cap: Option<u64>,
        observe_identity: ObserveIdentity,
    ) -> Result<Self, MediaError> {
        require_private_directory(directory.as_fd()).map_err(|_| MediaError::File)?;
        let metadata = directory.metadata()?;
        // Reject unsupported filesystems before creating media entries.
        let identity = observe_identity(&directory, &metadata)?;
        identity.birth()?;
        let key = (identity.device, identity.inode);
        let path = descriptor_path(&directory);
        let (_, unit) = available_space(&directory)?;
        Ok(Self {
            path,
            directory: Arc::new(directory),
            key,
            pool: identity.pool,
            unit,
            cap,
        })
    }
}

fn lock_state(directory: &File) -> Result<(), StorageError> {
    // SAFETY: this live directory descriptor is retained by the store and its handles.
    if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(
            if io::Error::last_os_error().kind() == io::ErrorKind::WouldBlock {
                StorageError::Busy
            } else {
                StorageError::StatePath
            },
        );
    }
    Ok(())
}

fn open_directory(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(path)
}

fn available_space(directory: &File) -> Result<(u64, u64), MediaError> {
    let mut stat = MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: directory is a live descriptor and stat points to writable storage.
    if unsafe { libc::fstatvfs(directory.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(MediaError::File);
    }
    // SAFETY: statvfs succeeded and initialized the buffer.
    let stat = unsafe { stat.assume_init() };
    if stat.f_frsize == 0 {
        return Err(MediaError::File);
    }
    Ok((stat.f_bavail.saturating_mul(stat.f_frsize), stat.f_frsize))
}

#[repr(C)]
struct BtrfsFsInfo {
    max_id: u64,
    num_devices: u64,
    fsid: [u8; 16],
    rest: [u64; 124],
}

#[repr(C)]
struct BtrfsInodeLookup {
    tree_id: u64,
    object_id: u64,
    name: [u8; 4080],
}

fn filesystem_pool(file: &File) -> Result<Pool, MediaError> {
    let mut stat = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the live descriptor and writable statfs buffer are valid for this call.
    if unsafe { libc::fstatfs(file.as_raw_fd(), stat.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: fstatfs succeeded and initialized the buffer.
    let stat = unsafe { stat.assume_init() };
    if stat.f_type == libc::BTRFS_SUPER_MAGIC {
        let mut info = BtrfsFsInfo {
            max_id: 0,
            num_devices: 0,
            fsid: [0; 16],
            rest: [0; 124],
        };
        // SAFETY: FS_INFO takes a writable 1024-byte Linux UAPI buffer.
        if unsafe {
            libc::ioctl(
                file.as_raw_fd(),
                libc::_IOR::<BtrfsFsInfo>(0x94, 31),
                &mut info,
            )
        } != 0
        {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Pool::Btrfs(info.fsid))
    } else {
        // SAFETY: Linux fsid_t is two initialized 32-bit words. Its fields are private.
        let fsid = unsafe { std::mem::transmute::<libc::fsid_t, [u8; 8]>(stat.f_fsid) };
        Ok(Pool::Other(fsid))
    }
}

fn btrfs_tree_id(file: &File) -> Result<u64, MediaError> {
    // INO_LOOKUP with tree ID zero and the root object ID (256) returns
    // the containing subvolume ID without needing CAP_SYS_ADMIN.
    let mut lookup = BtrfsInodeLookup {
        tree_id: 0,
        object_id: 256,
        name: [0; 4080],
    };
    // SAFETY: INO_LOOKUP takes a writable 4096-byte Linux UAPI buffer.
    if unsafe {
        libc::ioctl(
            file.as_raw_fd(),
            libc::_IOWR::<BtrfsInodeLookup>(0x94, 18),
            &mut lookup,
        )
    } != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    Ok(lookup.tree_id)
}

fn observe_identity(file: &File, metadata: &fs::Metadata) -> Result<FileIdentity, MediaError> {
    let pool = filesystem_pool(file)?;
    Ok(FileIdentity {
        pool,
        tree: match pool {
            Pool::Btrfs(_) => btrfs_tree_id(file)?,
            Pool::Other(_) => 0,
        },
        device: metadata.dev(),
        inode: metadata.ino(),
        birth: metadata
            .created()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok()),
    })
}

impl FileIdentity {
    fn birth(&self) -> Result<Duration, MediaError> {
        self.birth
            .filter(|birth| !birth.is_zero())
            .ok_or(MediaError::File)
    }

    fn encode(&self) -> Result<[u8; CLAIM_BYTES], MediaError> {
        let birth = self.birth()?;
        let mut bytes = [0; CLAIM_BYTES];
        match self.pool {
            Pool::Btrfs(uuid) => {
                bytes[0] = 1;
                bytes[1..17].copy_from_slice(&uuid);
            }
            Pool::Other(fsid) => bytes[1..9].copy_from_slice(&fsid),
        }
        bytes[17..25].copy_from_slice(&self.tree.to_le_bytes());
        bytes[25..33].copy_from_slice(&self.inode.to_le_bytes());
        bytes[33..41].copy_from_slice(&birth.as_secs().to_le_bytes());
        bytes[41..].copy_from_slice(&birth.subsec_nanos().to_le_bytes());
        Ok(bytes)
    }
}

fn rounded(limit: u64, unit: u64) -> u64 {
    limit.div_ceil(unit).saturating_mul(unit)
}

fn reservation_blocks(source: u64, output: u64, journal: u64, overhead: u64, unit: u64) -> u128 {
    if overhead == 0 {
        grant_blocks(source, output, journal, unit)
    } else {
        u128::from(source) + u128::from(output) + u128::from(journal) + u128::from(overhead)
    }
}

fn grant_blocks(source: u64, output: u64, journal: u64, unit: u64) -> u128 {
    let files = [source, output, journal];
    let data: u128 = files
        .into_iter()
        .map(|limit| u128::from(rounded(limit, unit)))
        .sum();
    let tails = files.into_iter().filter(|&limit| limit != 0).count() as u128;
    // Each owned staging entry also needs filesystem metadata headroom.
    let metadata = if journal == 0 { 0 } else { tails };
    data + (tails + metadata) * u128::from(unit)
}

fn wall_time_ms() -> Result<i64, MediaError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| MediaError::Unavailable)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| MediaError::Unavailable)
}

fn check_output(file: &File, limit: u64) -> Result<u64, MediaError> {
    let size = file.metadata()?.len();
    if size == 0 || size > limit {
        return Err(MediaError::File);
    }
    Ok(size)
}

struct ReadyFile {
    file: File,
    events: OwnedFd,
}

impl ReadyFile {
    fn watch(file: File) -> Result<Self, MediaError> {
        let path = CString::new(descriptor_path(&file).as_os_str().as_bytes())
            .map_err(|_| MediaError::File)?;
        // SAFETY: inotify_init1 takes only flags and returns a fresh descriptor.
        let fd = unsafe { libc::inotify_init1(libc::IN_CLOEXEC | libc::IN_NONBLOCK) };
        if fd < 0 {
            return Err(io::Error::last_os_error().into());
        }
        // SAFETY: A successful init transferred ownership of fd to this caller.
        let events = unsafe { OwnedFd::from_raw_fd(fd) };
        // Watch the pinned inode. IN_MOVE_SELF catches a rename, and IN_ATTRIB
        // catches the link-count change on unlink or replacement of its name.
        // SAFETY: The descriptors and C string stay live through the call.
        if unsafe {
            libc::inotify_add_watch(
                events.as_raw_fd(),
                path.as_ptr(),
                libc::IN_MOVE_SELF | libc::IN_DELETE_SELF | libc::IN_ATTRIB | libc::IN_MODIFY,
            )
        } < 0
        {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Self { file, events })
    }

    fn has_length_and_unchanged_entry(&self, size: u64) -> Result<bool, MediaError> {
        if !ready_has_length(&self.file, size)? {
            return Ok(false);
        }
        let mut events = libc::pollfd {
            fd: self.events.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: events points to one initialized pollfd. A zero timeout
        // observes queued invalidations without waiting or resolving a path.
        match unsafe { libc::poll(&mut events, 1, 0) } {
            0 => Ok(true),
            -1 => Err(io::Error::last_os_error().into()),
            _ => Ok(false),
        }
    }
}

// Read the pinned inode's cached metadata at the ready transaction. Path
// resolution, directory sync, and cleanup have already run off the owner lock.
fn ready_has_length(file: &File, expected: u64) -> Result<bool, MediaError> {
    let mut stat = MaybeUninit::<libc::statx>::uninit();
    // SAFETY: The descriptor stays open and stat points to writable storage.
    if unsafe {
        libc::statx(
            file.as_raw_fd(),
            c"".as_ptr(),
            libc::AT_EMPTY_PATH | libc::AT_STATX_DONT_SYNC,
            libc::STATX_SIZE | libc::STATX_NLINK,
            stat.as_mut_ptr(),
        )
    } != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: A successful statx initialized the result.
    let stat = unsafe { stat.assume_init() };
    let required = libc::STATX_SIZE | libc::STATX_NLINK;
    Ok(stat.stx_mask & required == required && stat.stx_size == expected && stat.stx_nlink != 0)
}

fn require_absent(path: &Path) -> Result<(), MediaError> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        _ => Err(MediaError::File),
    }
}

fn descriptor_path(file: &File) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

fn install_link(file: &File, ready: &Path) -> Result<(), MediaError> {
    let source =
        CString::new(descriptor_path(file).as_os_str().as_bytes()).map_err(|_| MediaError::File)?;
    let target = CString::new(ready.as_os_str().as_bytes()).map_err(|_| MediaError::File)?;
    // SAFETY: both paths are live C strings and the descriptors behind them
    // are held open. linkat follows only the source and never replaces the target.
    if unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            target.as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    } != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}

#[cfg(test)]
mod checkpoint_tests;
#[cfg(test)]
mod scheduler_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::EventPartId;
    use rusqlite::{Connection, params};
    use std::{
        os::unix::fs::{PermissionsExt, symlink},
        sync::atomic::{AtomicUsize, Ordering},
    };

    pub(super) const ROUTE: RouteId = RouteId(2001);
    pub(super) const OTHER: RouteId = RouteId(2002);

    pub(super) struct Fixture(pub(super) PathBuf);

    impl Fixture {
        pub(super) fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let root = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("target")
                .join(format!(
                    "media-test-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ));
            fs::create_dir_all(root.parent().unwrap()).unwrap();
            fs::create_dir(&root).unwrap();
            Self(root)
        }

        pub(super) fn settings(&self, routes: &str) -> Settings {
            Settings::parse(&self.settings_text(routes)).unwrap()
        }

        fn settings_with_retention(&self, routes: &str, retention: &str) -> Settings {
            Settings::parse(
                &self
                    .settings_text(routes)
                    .replace("retention_days = 30", retention),
            )
            .unwrap()
        }

        pub(super) fn settings_text(&self, routes: &str) -> String {
            include_str!("../../config.example.toml")
                .replace("/data/", &format!("{}/", self.0.display()))
                .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                .replace("delivery_routes = []", routes)
                .replace(
                    "min_archive_free_bytes = 10000000000",
                    "min_archive_free_bytes = 1",
                )
                .replace(
                    "# max_archive_bytes = 50000000000",
                    "max_archive_bytes = 1048576",
                )
                .replace("spool_bytes = 536870912", "spool_bytes = 134217728")
        }

        pub(super) fn open(&self) -> MediaStorage {
            MediaStorage::open(&self.settings("delivery_routes = [2001, 2002]")).unwrap()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn archive(store: &mut MediaStorage) -> (EventPart, MediaId) {
        let part = store.start_incident(1).unwrap();
        (part, store.begin_archive(part).unwrap())
    }

    fn legacy_incident(store: &mut MediaStorage, now: i64) -> Result<EventPart, MediaError> {
        let tx = store.storage.db.transaction()?;
        tx.execute("INSERT INTO incidents(triggered_at_ms) VALUES (?)", [now])?;
        let incident = IncidentId(tx.last_insert_rowid());
        let part = super::super::insert_part(&tx, incident)?;
        tx.commit()?;
        Ok(part)
    }

    const DAY_MS: i64 = 86_400_000;

    fn ready_archive(
        store: &mut MediaStorage,
        part: EventPart,
        closed: i64,
        routes: &[RouteId],
    ) -> MediaId {
        let id = store.begin_archive(part).unwrap();
        let mut grant = store.grow(id, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"clip").unwrap();
        drop(grant);
        store.publish(id, closed, routes).unwrap();
        id
    }

    #[test]
    fn recorder_verification_preserves_the_persisted_attempt_deadline() {
        use crate::delivery::SourceSpan;
        use sha2::{Digest, Sha256};

        const NOW_MS: i64 = 10;
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let part = store.start_incident(NOW_MS).unwrap();
        store.fail_preview(part.incident).unwrap();
        let media = ready_archive(&mut store, part, NOW_MS, &[ROUTE]);
        let job = job_for(&store, media, ROUTE);
        store
            .storage
            .db
            .execute(
                "UPDATE media SET handoff = 1, output_generation = 1 WHERE id = ?",
                [media.0],
            )
            .unwrap();
        store
            .storage
            .db
            .execute(
                "INSERT INTO recording_outcomes(media, claim, generation, bytes, digest,
                                                 start_ns, end_ns, selection_limit, closed_ms)
                 SELECT id, output_identity, output_generation, source_bytes, ?, 0, 1, 1, closed_ms
                 FROM media WHERE id = ?",
                (Sha256::digest(b"clip").as_slice(), media.0),
            )
            .unwrap();

        store.lease_time = Duration::from_secs(5);
        store.observe_identity = |file, metadata| {
            std::thread::sleep(Duration::from_millis(75));
            observe_identity(file, metadata)
        };
        let mut prep = store.begin_delivery(job, NOW_MS).unwrap();
        let deadline_ms = NOW_MS + 5_000;
        assert_eq!(prep.deadline_ms, deadline_ms);
        let persisted: i64 = store
            .storage
            .db
            .query_row(
                "SELECT deadline_ms FROM delivery_attempts WHERE job = ?",
                [job.0],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(persisted, deadline_ms);

        let mut bytes = Vec::new();
        prep.source().unwrap().read_to_end(&mut bytes).unwrap();
        let source = SourceSpan { start: 0, end: 1 };
        let mut payload = io::Cursor::new(bytes);
        let description = prep.describe(source, true, &mut payload).unwrap();
        store
            .record_delivery_part(&mut prep, description, deadline_ms - 1)
            .unwrap();
        let verified = prep.verify(source, true, payload).unwrap();
        store
            .dispatch_delivery(&mut prep, verified, deadline_ms - 1)
            .unwrap();
    }

    fn ready_spool(
        store: &mut MediaStorage,
        incident: IncidentId,
        routes: &[RouteId],
    ) -> (MediaId, PathBuf) {
        let id = store.begin_spool(Some(incident)).unwrap();
        let mut grant = store.grow(id, 4, 0).unwrap();
        grant.source.write_all(b"clip").unwrap();
        drop(grant);
        store.publish(id, 1, routes).unwrap();
        (id, store.ready_path(&store.get(id, "ready").unwrap()))
    }

    pub(super) fn publish_original(
        store: &mut MediaStorage,
        part: EventPart,
        routes: &[RouteId],
    ) -> MediaId {
        let media = store.begin_archive(part).unwrap();
        let mut grant = store.grow(media, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"full").unwrap();
        drop(grant);
        store.publish(media, 10, routes).unwrap();
        media
    }

    pub(super) fn job_for(store: &MediaStorage, media: MediaId, route: RouteId) -> MediaJobId {
        store
            .storage
            .db
            .query_row(
                "SELECT id FROM media_jobs WHERE media_key = ? AND route = ?",
                (media.0, route.0 as i64),
                |row| row.get(0).map(MediaJobId),
            )
            .unwrap()
    }

    fn job_outcome(
        store: &MediaStorage,
        media: MediaId,
        route: RouteId,
    ) -> (Option<i64>, bool, Option<String>, bool, i64, Option<i64>) {
        store
            .storage
            .db
            .query_row(
                "SELECT media, confirmed, expiry, notice_pending, incident_key, part_key
             FROM media_jobs WHERE media_key = ? AND route = ?",
                (media.0, route.0 as i64),
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .unwrap()
    }

    #[test]
    fn exact_archive_playback_defers_retirement_until_the_reader_closes() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let closed = 50;
        let expires = closed + 30 * DAY_MS;
        let part = legacy_incident(&mut store, 1).unwrap();
        let id = ready_archive(&mut store, part, closed, &[]);
        let other_part = store.append_part(part.incident).unwrap();
        let other = ready_archive(&mut store, other_part, closed, &[]);
        let store = Mutex::new(store);
        let mut reader = MediaProducer::new(&store)
            .open_event_playback(part.incident, id.revision(), false, &AtomicBool::new(false))
            .unwrap()
            .unwrap();

        let original = fixture.0.join("recordings").join(part.archive_name());
        {
            let mut store = store.lock().unwrap();
            assert_eq!(store.retire_at(id, expires), Err(MediaError::Unavailable));
            store.retire_at(other, expires).unwrap();
        }
        assert!(original.is_file());
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"clip");
        drop(reader);
        store.lock().unwrap().retire_at(id, expires).unwrap();
        assert!(!original.exists());
    }

    #[test]
    fn retention_default_uses_closure_time_and_waits_for_live_lease() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let closed = 50;
        let expires = closed + 30 * DAY_MS;
        let part = legacy_incident(&mut store, 1).unwrap();
        let id = ready_archive(&mut store, part, closed, &[ROUTE, OTHER]);
        let original = fixture.0.join("recordings").join(part.archive_name());
        let next = store.append_part(part.incident).unwrap();
        let next_id = ready_archive(&mut store, next, closed + 1, &[]);
        let next_path = fixture.0.join("recordings").join(next.archive_name());
        let foreign = fixture.0.join("recordings").join("part-9999.mp4");
        fs::write(&foreign, b"unrelated").unwrap();
        drop(store);

        let mut store = fixture.open();
        assert_eq!(
            store.retire_at(id, expires - 1),
            Err(MediaError::Unavailable)
        );
        assert!(store.maintain(expires - 1).unwrap().is_empty());
        let jobs = store.jobs_after_at(id, None, expires - 1, false).unwrap();
        let mut held = store.lease_at(jobs[0].0, expires - 1).unwrap();
        assert!(
            store
                .jobs_after_at(id, None, expires, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.lease_at(jobs[1].0, expires).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(store.retire_at(id, expires), Err(MediaError::Unavailable));
        assert!(store.maintain(expires).unwrap().is_empty());
        let mut bytes = Vec::new();
        held.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"clip");
        store
            .storage
            .db
            .execute(
                "UPDATE media_jobs SET confirmed = 1 WHERE id = ?",
                [jobs[0].0.0],
            )
            .unwrap();
        assert_eq!(store.get(id, "ready").unwrap().closed_ms, Some(closed));
        assert_eq!(fs::read(&original).unwrap(), b"clip");
        drop(held);

        assert!(store.maintain(expires).unwrap().is_empty());
        assert!(!original.exists());
        assert!(next_path.exists());
        assert_eq!(fs::read(foreign).unwrap(), b"unrelated");
        assert_eq!(
            store.storage().parts_after(part.incident, None).unwrap(),
            [next]
        );
        let receipt = (None, true, None, false, part.incident.0, Some(part.id.0));
        assert_eq!(job_outcome(&store, id, ROUTE), receipt);
        drop(store);

        let mut store = fixture.open();
        let notices = store.notices_after(OTHER, None).unwrap();
        assert_eq!(
            notices,
            [ExpiryNotice {
                job: jobs[1].0,
                media: id,
                incident: Some(part.incident),
                part: Some(part.id),
                route: OTHER,
            }]
        );
        assert!(
            store
                .notices_after(OTHER, Some(jobs[1].0))
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.acknowledge_notice(ROUTE, jobs[1].0),
            Err(MediaError::Unavailable)
        );
        store.acknowledge_notice(OTHER, jobs[1].0).unwrap();
        store.retire_at(next_id, expires + 1).unwrap();
        assert!(store.storage().recent_incidents().unwrap().is_empty());
        drop(store);

        let store = fixture.open();
        assert!(store.notices_after(OTHER, None).unwrap().is_empty());
        assert_eq!(job_outcome(&store, id, ROUTE), receipt);
        assert_eq!(
            job_outcome(&store, id, OTHER),
            (
                None,
                false,
                Some("retention".into()),
                false,
                part.incident.0,
                Some(part.id.0)
            )
        );
    }

    #[test]
    fn retention_replays_before_or_after_unlink_and_preserves_replacements() {
        for state in ["owned", "missing", "symlink", "replacement"] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let part = legacy_incident(&mut store, 1).unwrap();
            let id = ready_archive(&mut store, part, 1, &[ROUTE, OTHER]);
            let original = fixture.0.join("recordings").join(part.archive_name());
            let retirement = store
                .select_retirement_file(id, 1 + 30 * DAY_MS, true)
                .unwrap();
            assert_eq!(store.notices_after(ROUTE, None).unwrap().len(), 1);
            if state != "owned" {
                retirement.run().unwrap();
            }
            drop(retirement);
            if state == "symlink" {
                let target = fixture.0.join("untouched");
                fs::write(&target, b"foreign").unwrap();
                symlink(target, &original).unwrap();
            } else if state == "replacement" {
                fs::write(&original, b"foreign").unwrap();
            }
            drop(store);

            let mut store =
                MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
            assert_eq!(store.recovery_failures().len(), 0);
            assert!(store.storage().recent_incidents().unwrap().is_empty());
            assert_eq!(
                store.notices_after(OTHER, None),
                Err(MediaError::Unavailable)
            );
            assert_eq!(
                store.notices_after(ROUTE, None).unwrap()[0].part,
                Some(part.id)
            );
            match state {
                "symlink" => {
                    assert!(fs::symlink_metadata(&original).unwrap().is_symlink());
                    assert_eq!(fs::read(&original).unwrap(), b"foreign");
                }
                "replacement" => assert_eq!(fs::read(&original).unwrap(), b"foreign"),
                _ => assert!(!original.exists()),
            }
            let (_, next) = archive(&mut store);
            store.grow(next, 1, 4).unwrap();
        }
    }

    #[test]
    fn retention_spool_waits_for_terminal_destinations_and_lease_release() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let part = legacy_incident(&mut store, 1).unwrap();
        let archived = ready_archive(&mut store, part, 1, &[]);
        let (spool, path) = ready_spool(&mut store, part.incident, &[ROUTE, OTHER]);
        let [(first, _), (last, _)] = store
            .jobs_after_at(spool, None, 1, false)
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(store.retire_at(spool, 1), Err(MediaError::Unavailable));
        let held = store.lease_at(first, 1).unwrap();
        store.confirm(&held).unwrap();
        // Simulate a route update while a previously authorized upload still holds its handle.
        store
            .replace_delivery_authorization(&fixture.settings("delivery_routes = [2001]"))
            .unwrap();
        assert_eq!(store.lease_at(last, 1).err(), Some(MediaError::Unavailable));
        assert_eq!(store.retire_at(spool, 1), Err(MediaError::Unavailable));
        let expires = 30 * DAY_MS + 1;
        store.retire_at(archived, expires).unwrap();
        assert!(
            store
                .storage()
                .parts_after(part.incident, None)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.storage().recent_incidents().unwrap()[0].id,
            part.incident
        );

        assert!(store.maintain(expires).unwrap().is_empty());
        assert_eq!(
            job_outcome(&store, spool, OTHER),
            (
                Some(spool.0),
                false,
                Some("retired".into()),
                false,
                part.incident.0,
                None
            )
        );
        assert!(path.exists());
        assert_eq!(
            store.retire_at(spool, expires),
            Err(MediaError::Unavailable)
        );
        drop(held);
        assert!(store.maintain(expires).unwrap().is_empty());
        assert!(!path.exists());
        assert!(store.storage().recent_incidents().unwrap().is_empty());
        drop(store);

        // Reauthorizing the route cannot resurrect its terminal spool delivery.
        let mut store = fixture.open();
        assert_eq!(
            store.lease_at(last, expires).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(
            job_outcome(&store, spool, OTHER),
            (
                None,
                false,
                Some("retired".into()),
                false,
                part.incident.0,
                None
            )
        );
        assert_eq!(
            job_outcome(&store, spool, ROUTE),
            (None, true, None, false, part.incident.0, None)
        );
    }

    #[test]
    fn retention_pages_past_failed_unlinks_and_retries_durable_selection() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let files: Vec<_> = (0..=BATCH)
            .map(|_| {
                let part = legacy_incident(&mut store, 1).unwrap();
                let id = ready_archive(&mut store, part, 1, &[ROUTE]);
                (id, fixture.0.join("recordings").join(part.archive_name()))
            })
            .collect();
        store.unlink = |path| {
            if path
                .file_stem()
                .unwrap()
                .to_str()
                .unwrap()
                .strip_prefix("part-")
                .is_some_and(|id| id.parse::<i64>().unwrap() <= BATCH)
            {
                // Exercise an actual filesystem unlink error at the owned unlink boundary.
                return fs::remove_file(path.parent().unwrap());
            }
            fs::remove_file(path)
        };
        let expires = 30 * DAY_MS + 1;
        let failures = store.maintain(expires).unwrap();
        assert_eq!(failures.len(), BATCH as usize);
        assert!(
            failures
                .iter()
                .zip(&files)
                .all(|(failure, (id, path))| failure.media == *id
                    && failure.error == MediaError::File
                    && path.exists())
        );
        let (last, last_path) = files.last().unwrap();
        assert!(last_path.exists());
        assert_eq!(
            store.notices_after(ROUTE, None).unwrap().len(),
            BATCH as usize
        );
        assert_eq!(
            store.get(files[0].0, "deleting").unwrap().closed_ms,
            Some(1)
        );

        assert_eq!(store.maintain(expires).unwrap(), failures);
        assert!(!last_path.exists());
        let first_page = store.notices_after(ROUTE, None).unwrap();
        let next = store
            .notices_after(ROUTE, Some(first_page.last().unwrap().job))
            .unwrap();
        assert_eq!(next[0].media, *last);
        drop(store);

        let settings = fixture.settings("delivery_routes = [2001, 2002]");
        let mut store = MediaStorage::open_with_identity(&settings, |file, metadata| {
            if metadata.is_file() {
                return Err(MediaError::File);
            }
            observe_identity(file, metadata)
        })
        .unwrap();
        assert_eq!(store.recovery_failures(), failures);
        store.observe_identity = observe_identity;
        store.retire_at(files[0].0, expires).unwrap();
        assert!(!files[0].1.exists());
        assert_eq!(store.recovery_failures(), &failures[1..]);
        assert!(store.maintain(expires).unwrap().is_empty());
        assert_eq!(store.recovery_failures().len(), 0);
        assert!(store.storage().recent_incidents().unwrap().is_empty());
        assert!(files.iter().all(|(_, path)| !path.exists()));
        assert_eq!(store.notices_after(ROUTE, None).unwrap(), first_page);
    }

    #[test]
    fn retention_advances_past_a_page_of_leases() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.lease_limit = BATCH as usize;
        let mut leases = Vec::new();
        for _ in 0..BATCH {
            let part = legacy_incident(&mut store, 1).unwrap();
            let id = ready_archive(&mut store, part, 1, &[ROUTE]);
            let job = store.jobs_after_at(id, None, 1, false).unwrap()[0].0;
            leases.push((id, store.lease_at(job, 1).unwrap()));
        }
        let part = legacy_incident(&mut store, 1).unwrap();
        let later = ready_archive(&mut store, part, 1, &[]);
        let expires = 30 * DAY_MS + 1;
        assert!(store.maintain(expires).unwrap().is_empty());
        assert!(store.get(later, "ready").is_ok());
        // A producer can fill the next page while the sweep is in progress.
        let mut arrivals = Vec::new();
        for _ in 0..BATCH {
            let part = legacy_incident(&mut store, 1).unwrap();
            arrivals.push(ready_archive(&mut store, part, 1, &[]));
        }
        assert!(store.maintain(expires).unwrap().is_empty());
        assert_eq!(
            store.get(later, "ready").err(),
            Some(MediaError::Unavailable)
        );
        assert!(arrivals.iter().all(|&id| store.get(id, "ready").is_ok()));

        let first = leases[0].0;
        drop(leases);
        assert!(store.maintain(expires).unwrap().is_empty());
        assert_eq!(
            store.get(first, "ready").err(),
            Some(MediaError::Unavailable)
        );
        assert!(arrivals.iter().all(|&id| store.get(id, "ready").is_ok()));
    }

    #[test]
    fn retention_configured_expiry_releases_archive_cap_for_new_growth() {
        let fixture = Fixture::new();
        let settings =
            fixture.settings_with_retention("delivery_routes = [2001]", "retention_days = 1");
        let mut store = MediaStorage::open(&settings).unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(u64::MAX);
        let part = legacy_incident(&mut store, 1).unwrap();
        ready_archive(&mut store, part, 1, &[]);
        let original = fixture.0.join("recordings").join(part.archive_name());
        let (_, new) = archive(&mut store);
        assert!(store.maintain(DAY_MS).unwrap().is_empty());
        assert_eq!(fs::read(&original).unwrap(), b"clip");
        assert_eq!(
            store.grow(new, 1_048_575, 1).err(),
            Some(MediaError::Pressure)
        );
        assert!(store.maintain(DAY_MS + 1).unwrap().is_empty());
        assert!(!original.exists());
        assert_eq!(
            store.grow(new, 1_048_575, 1).unwrap().source.limit(),
            1_048_575
        );
    }

    #[test]
    fn readiness_migrates_populated_v3_without_reclassifying_incident_spool() {
        let fixture = Fixture::new();
        for folder in ["state", "recordings", "spool"] {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(fixture.0.join(folder))
                .unwrap();
        }
        let raw = Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
        raw.pragma_update(None, "application_id", super::super::APPLICATION_ID)
            .unwrap();
        raw.pragma_update(None, "user_version", 3).unwrap();
        raw.pragma_update(None, "foreign_keys", true).unwrap();
        for migration in &super::super::MIGRATIONS[..3] {
            raw.execute_batch(migration).unwrap();
        }
        raw.execute_batch(
            "UPDATE intent SET armed = 1;
             INSERT INTO incidents VALUES (7, 9);
             INSERT INTO event_parts VALUES (11, 7);
             INSERT INTO media_jobs(id, media_key, incident_key, part_key, route, expiry, notice_pending)
                 VALUES (31, 16, 7, 11, 2002, 'retention', 1);",
        ).unwrap();
        let mut claims = Vec::new();
        for (id, part, incident, name, bytes) in [
            (
                17,
                Some(11),
                None,
                "recordings/part-11.mp4",
                b"full".as_slice(),
            ),
            (
                18,
                None,
                Some(7),
                "spool/media-18.stage",
                b"spool".as_slice(),
            ),
        ] {
            let path = fixture.0.join(name);
            fs::write(&path, bytes).unwrap();
            let file = File::open(path).unwrap();
            let claim = observe_identity(&file, &file.metadata().unwrap())
                .unwrap()
                .encode()
                .unwrap();
            let (source, output) = if part.is_some() {
                (None, Some(claim.as_slice()))
            } else {
                (Some(claim.as_slice()), None)
            };
            raw.execute(
                "INSERT INTO media(id, part, spool_incident, phase, source_bytes,
                                   source_identity, output_identity, closed_ms)
                 VALUES (?, ?, ?, 'ready', ?, ?, ?, 10)",
                params![id, part, incident, bytes.len(), source, output],
            )
            .unwrap();
            claims.push(claim);
        }
        raw.execute_batch(
            "INSERT INTO media_jobs(id, media, media_key, incident_key, part_key, route, confirmed)
                 VALUES (32, 17, 17, 7, 11, 2001, 1),
                        (33, 18, 18, 7, NULL, 2001, 0);",
        )
        .unwrap();
        drop(raw);

        let mut store = fixture.open();
        let db = &store.storage.db;
        let mut query = db
            .prepare(
                "SELECT id, media, media_key, incident_key, part_key, route, confirmed, expiry,
                    notice_pending, kind FROM media_jobs ORDER BY id",
            )
            .unwrap();
        let jobs: Vec<_> = query
            .query_map([], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, bool>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, bool>(8)?,
                    row.get::<_, String>(9)?,
                ))
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            jobs,
            [
                (
                    31,
                    None,
                    16,
                    7,
                    Some(11),
                    2002,
                    false,
                    Some("retention".into()),
                    true,
                    "archive".into()
                ),
                (
                    32,
                    Some(17),
                    17,
                    7,
                    Some(11),
                    2001,
                    true,
                    None,
                    false,
                    "archive".into()
                ),
                (
                    33,
                    Some(18),
                    18,
                    7,
                    None,
                    2001,
                    false,
                    None,
                    false,
                    "legacy_spool".into()
                ),
            ]
        );
        drop(query);
        assert!(store.storage.restore_orchestrator(&[]).unwrap().1.is_some());
        assert_eq!(
            store.storage.recent_incidents().unwrap(),
            [super::super::Incident {
                id: IncidentId(7),
                triggered_at_ms: 9
            },]
        );
        assert_eq!(
            store.storage.parts_after(IncidentId(7), None).unwrap()[0].id,
            EventPartId(11)
        );
        assert_eq!(
            store.get(MediaId(17), "ready").unwrap().output.as_deref(),
            Some(claims[0].as_slice())
        );
        assert_eq!(
            store.get(MediaId(18), "ready").unwrap().source.as_deref(),
            Some(claims[1].as_slice())
        );
        for (spool, expected) in [(false, 4), (true, 5)] {
            assert_eq!(
                db.query_row(USED_BYTES, [spool], |row| row.get::<_, u64>(0))
                    .unwrap(),
                expected
            );
        }
        store
            .reconcile_preview_intents(|_, _| panic!("legacy spool has no preview intent"))
            .unwrap();
        assert!(
            store
                .jobs_after_at(MediaId(18), None, 10, true)
                .unwrap()
                .is_empty()
        );
        let mut lease = store.lease_at(MediaJobId(33), 10).unwrap();
        let mut bytes = Vec::new();
        lease.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"spool");
        store.confirm(&lease).unwrap();
        assert!(!store.reclaim_preview(MediaId(18)).unwrap());
        assert!(
            store
                .jobs_after_at(MediaId(18), None, 10, false)
                .unwrap()
                .is_empty()
        );
        let next = store.append_part(IncidentId(7)).unwrap();
        let archive = publish_original(&mut store, next, &[OTHER]);
        assert_eq!(
            store.jobs_after_at(archive, None, 10, true).unwrap(),
            [(job_for(&store, archive, OTHER), OTHER)]
        );
    }

    #[test]
    fn readiness_reconciles_registered_intents_in_pages_after_publication_replay() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let missing = store.start_incident(1).unwrap();
        let original = publish_original(&mut store, missing, &[ROUTE, OTHER]);
        let recoverable = store.start_incident(2).unwrap();
        let preview = store.begin_preview(recoverable.incident).unwrap();
        store
            .grow(preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        let waiting = publish_original(&mut store, recoverable, &[ROUTE]);
        for _ in 0..BATCH {
            store.start_incident(3).unwrap();
        }
        let accepted = store.start_incident(4).unwrap();
        let already_published = store.begin_preview(accepted.incident).unwrap();
        store
            .grow(already_published, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store
            .prepare_publication(already_published, 10, &[])
            .unwrap();
        let broken = store.start_incident(5).unwrap();
        let broken_preview = store.begin_preview(broken.incident).unwrap();
        store
            .grow(broken_preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.prepare_publication(broken_preview, 10, &[]).unwrap();
        let broken_job = job_for(&store, broken_preview, ROUTE);
        let staged = store.source_path(&store.get(broken_preview, "publishing").unwrap());
        fs::remove_file(staged).unwrap();
        drop(store);

        let mut store = fixture.open();
        assert!(
            store
                .jobs_after_at(original, None, 10, false)
                .unwrap()
                .is_empty()
        );
        let mut assessed = 0;
        store
            .reconcile_preview_intents(|incident, writer| {
                assessed += 1;
                assert_ne!(incident, accepted.incident);
                if incident == recoverable.incident {
                    assert_eq!(writer, Some(preview));
                    PreviewRecovery::Recoverable
                } else {
                    assert_eq!(
                        writer,
                        (incident == broken.incident).then_some(broken_preview)
                    );
                    PreviewRecovery::Unrecoverable
                }
            })
            .unwrap();
        assert_eq!(assessed, BATCH + 3);
        assert!(store.recovery_failures().is_empty());
        assert_eq!(
            store
                .storage
                .db
                .query_row(USED_BYTES, [true], |row| row.get::<_, u64>(0))
                .unwrap(),
            4,
        );
        assert_eq!(
            store
                .jobs_after_at(original, None, 10, false)
                .unwrap()
                .len(),
            2
        );
        assert!(
            store
                .jobs_after_at(waiting, None, 10, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .jobs_after_at(already_published, None, 10, false)
                .unwrap()
                .len(),
            2
        );
        store.publish(preview, 10, &[]).unwrap();
        assert_eq!(
            store.jobs_after_at(preview, None, 10, false).unwrap().len(),
            2
        );
        drop(store);

        let mut store = fixture.open();
        store
            .reconcile_preview_intents(|_, _| panic!("all producers are reconciled"))
            .unwrap();
        let reasons = store.storage.db.query_row(
            "SELECT count(*) FROM preview_intents WHERE incident = ? AND failure = 'unrecoverable'
             AND notice_pending = 1",
            [missing.incident.0], |row| row.get::<_, usize>(0),
        ).unwrap();
        assert_eq!(reasons, 2);
        assert_missing_preview_job(&store, broken_job, broken_preview);
        assert_eq!(
            store
                .jobs_after_at(original, None, 10, false)
                .unwrap()
                .len(),
            2
        );
    }

    fn assert_missing_preview_job(store: &MediaStorage, job: MediaJobId, media: MediaId) {
        let state = store
            .storage
            .db
            .query_row(
                "SELECT j.media, j.media_key, j.confirmed, j.expiry, j.notice_pending,
                    i.failure, i.notice_pending
             FROM media_jobs j JOIN preview_intents i ON i.job = j.id WHERE j.id = ?",
                [job.0],
                |row| {
                    Ok((
                        row.get::<_, Option<i64>>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, bool>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, bool>(4)?,
                        row.get::<_, String>(5)?,
                        row.get::<_, bool>(6)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(
            state,
            (
                None,
                media.0,
                false,
                "missing".into(),
                true,
                "unrecoverable".into(),
                false
            )
        );
    }

    #[test]
    fn readiness_checks_published_preview_claims_on_restart() {
        for replaced in [false, true] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let part = store.start_incident(1).unwrap();
            let original = publish_original(&mut store, part, &[]);
            let preview = store.begin_preview(part.incident).unwrap();
            store
                .grow(preview, 2, 0)
                .unwrap()
                .source
                .write_all(b"ok")
                .unwrap();
            store.publish(preview, 10, &[]).unwrap();
            let job = job_for(&store, preview, ROUTE);
            let path = fixture
                .0
                .join("spool")
                .join(format!("media-{}.stage", preview.0));
            drop(store);

            let mut store = fixture.open();
            store.observe_identity = |_, _| Err(MediaError::File);
            store
                .reconcile_preview_intents(|_, _| panic!("preview already published"))
                .unwrap();
            assert!(
                store
                    .jobs_after_at(original, None, 10, true)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                store.recovery_failures()[0].transition,
                RecoveryTransition::PreviewVerification
            );
            store.observe_identity = observe_identity;
            store
                .reconcile_preview_intents(|_, _| panic!("preview already published"))
                .unwrap();
            assert!(store.recovery_failures().is_empty());
            assert_eq!(
                store.jobs_after_at(preview, None, 10, true).unwrap().len(),
                2
            );
            drop(store);

            if replaced {
                fs::rename(&path, path.with_extension("saved")).unwrap();
                fs::write(&path, b"foreign").unwrap();
            } else {
                fs::remove_file(&path).unwrap();
            }
            let mut store = fixture.open();
            store
                .reconcile_preview_intents(|_, _| panic!("preview already published"))
                .unwrap();
            assert_eq!(
                store.jobs_after_at(original, None, 10, true).unwrap().len(),
                2
            );
            assert_missing_preview_job(&store, job, preview);
            if replaced {
                assert_eq!(fs::read(path).unwrap(), b"foreign");
            }
        }
    }

    #[test]
    fn readiness_bounds_diagnostics_without_losing_preview_retries() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, archive) = archive(&mut store);
        store.fail_preview(part.incident).unwrap();
        let mut grant = store.grow(archive, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"full").unwrap();
        drop(grant);
        store.prepare_publication(archive, 10, &[]).unwrap();
        let original = fixture.0.join("recordings").join(part.archive_name());
        fs::write(&original, b"foreign").unwrap();
        let count = 3 * BATCH as usize + 1;
        let mut previews = Vec::new();
        for _ in 0..count {
            let part = store.start_incident(1).unwrap();
            let preview = store.begin_preview(part.incident).unwrap();
            store
                .grow(preview, 2, 0)
                .unwrap()
                .source
                .write_all(b"ok")
                .unwrap();
            store.publish(preview, 10, &[]).unwrap();
            previews.push(preview);
        }
        drop(store);

        let mut store = fixture.open();
        assert_eq!(store.recovery_failures()[0].media, archive);
        store.observe_identity = |_, _| Err(MediaError::File);
        store
            .reconcile_preview_intents(|_, _| panic!("preview already published"))
            .unwrap();
        let failures = store.recovery_failures();
        assert_eq!(failures.len(), MAX_RECOVERY_FAILURES);
        assert!(
            failures
                .iter()
                .all(|failure| failure.transition == RecoveryTransition::PreviewVerification)
        );
        assert_eq!(failures.last().unwrap().media, *previews.last().unwrap());
        assert_ne!(failures.first().unwrap().media, previews[0]);
        let pending: usize = store
            .storage
            .db
            .query_row("SELECT count(*) FROM pending_preview_intents", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(pending, 2 * count);

        // A later pass must see every pending preview, even the oldest ones
        // whose diagnostics were evicted.
        for preview in previews {
            let media = store.get(preview, "ready").unwrap();
            fs::remove_file(store.ready_path(&media)).unwrap();
        }
        store.observe_identity = observe_identity;
        store
            .reconcile_preview_intents(|_, _| panic!("preview already published"))
            .unwrap();
        assert!(store.recovery_failures().is_empty());

        let pending = store.pending_recovery_after(None).unwrap();
        assert_eq!(pending, [(archive, RecoveryTransition::Publication)]);
        let (retry, _) = pending[0];
        assert!(
            store
                .pending_recovery_after(Some(retry))
                .unwrap()
                .is_empty()
        );
        assert_eq!(fs::read(&original).unwrap(), b"foreign");
        fs::remove_file(&original).unwrap();
        store.publish(retry, 20, &[]).unwrap();
        assert_eq!(fs::read(&original).unwrap(), b"full");
        assert!(store.pending_recovery_after(None).unwrap().is_empty());

        let terminal: usize = store
            .storage
            .db
            .query_row(
                "SELECT count(*) FROM media_jobs WHERE kind = 'preview' AND media IS NULL
             AND expiry = 'missing' AND notice_pending = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(terminal, 2 * count);
    }

    #[test]
    fn readiness_persists_registered_archive_routes_after_revocation() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let part = store.start_incident(1).unwrap();
        store.fail_preview(part.incident).unwrap();
        drop(store);

        let mut store = MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
        for routes in [&[ROUTE, OTHER][..], &[ROUTE][..]] {
            let next_part = store.append_part(part.incident).unwrap();
            let archive = publish_original(&mut store, next_part, routes);
            let revoked = job_for(&store, archive, OTHER);
            assert_eq!(
                store.lease_at(revoked, 10).err(),
                Some(MediaError::Unavailable)
            );
            assert_eq!(
                store.jobs_after_at(archive, None, 10, true).unwrap(),
                [(job_for(&store, archive, ROUTE), ROUTE)],
            );
        }
    }

    #[test]
    fn readiness_guards_direct_leases_and_releases_each_route_independently() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let part = store.start_incident(1).unwrap();
        let original = publish_original(&mut store, part, &[ROUTE, OTHER]);
        let first = job_for(&store, original, ROUTE);
        let second = job_for(&store, original, OTHER);
        assert_eq!(
            store.lease_at(first, 10).err(),
            Some(MediaError::Unavailable)
        );
        let preview = store.begin_preview(part.incident).unwrap();
        store
            .grow(preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.publish(preview, 10, &[]).unwrap();
        store.fail_preview(part.incident).unwrap(); // A stale producer report has no effect.
        let preview_first = job_for(&store, preview, ROUTE);
        let preview_second = job_for(&store, preview, OTHER);
        let mut lease = store.lease_at(preview_first, 10).unwrap();
        assert_eq!(store.confirm(&lease), Err(MediaError::Unavailable));
        assert_eq!(lease.byte_len(), 2);
        let path = fixture
            .0
            .join("spool")
            .join(format!("media-{}.stage", preview.0));
        let saved = path.with_extension("saved");
        fs::rename(&path, &saved).unwrap();
        fs::write(&path, b"foreign").unwrap();
        OpenOptions::new()
            .append(true)
            .open(&saved)
            .unwrap()
            .write_all(b"extra")
            .unwrap();
        let mut bytes = Vec::new();
        lease.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"ok");
        drop(lease);
        assert_eq!(
            store.lease_at(preview_first, 10).err(),
            Some(MediaError::File)
        );

        // Model the durable receipt checkpoint supplied by the next step.
        store
            .storage
            .db
            .execute(
                "UPDATE media_jobs SET confirmed = 1 WHERE id = ?",
                [preview_first.0],
            )
            .unwrap();
        assert_eq!(
            store.jobs_after_at(original, None, 10, false).unwrap(),
            [(first, ROUTE)]
        );
        assert_eq!(
            store.lease_at(second, 10).err(),
            Some(MediaError::Unavailable)
        );
        assert!(!store.reclaim_preview(preview).unwrap());
        let lease = store.lease_at(first, 10).unwrap();
        assert_eq!(store.confirm(&lease), Err(MediaError::Unavailable));
        drop(lease);
        let deadline = 10 + store.retention_ms;
        assert!(
            store
                .jobs_after_at(original, None, deadline, false)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.lease_at(first, deadline).err(),
            Some(MediaError::Unavailable)
        );
        let legacy = store.begin_spool(Some(part.incident)).unwrap();
        store
            .grow(legacy, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.publish(legacy, 10, &[OTHER]).unwrap();
        let legacy_job = job_for(&store, legacy, OTHER);
        assert_eq!(
            store.lease_at(legacy_job, deadline).err(),
            Some(MediaError::Unavailable)
        );
        drop(store);

        let mut store = MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
        assert_eq!(
            store.lease_at(preview_second, 10).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(
            store.lease_at(legacy_job, 10).err(),
            Some(MediaError::Unavailable)
        );
        assert!(
            store
                .jobs_after_at(legacy, None, 10, false)
                .unwrap()
                .is_empty()
        );
        store
            .storage
            .db
            .execute(
                "UPDATE media_jobs SET expiry = 'retired', notice_pending = 1 WHERE id = ?",
                [preview_second.0],
            )
            .unwrap();
        assert!(store.reclaim_preview(preview).unwrap());
        assert_eq!(fs::read(path).unwrap(), b"foreign");
        drop(store);
        let mut store = fixture.open();
        assert_eq!(
            store.jobs_after_at(original, None, 10, false).unwrap(),
            [(first, ROUTE)]
        );
        assert_eq!(
            store.lease_at(second, 10).err(),
            Some(MediaError::Unavailable)
        );
        assert!(store.lease_at(legacy_job, 10).is_ok());
    }

    #[test]
    fn readiness_replays_committed_preview_deletion_after_unlink() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let part = store.start_incident(1).unwrap();
        let preview = store.begin_preview(part.incident).unwrap();
        store
            .grow(preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.publish(preview, 10, &[]).unwrap();
        let lease = store.lease_at(job_for(&store, preview, ROUTE), 10).unwrap();
        store
            .storage
            .db
            .execute(
                "UPDATE media_jobs SET confirmed = 1 WHERE media = ?",
                [preview.0],
            )
            .unwrap();
        assert!(!store.reclaim_preview(preview).unwrap());
        let path = fixture
            .0
            .join("spool")
            .join(format!("media-{}.stage", preview.0));
        assert!(path.exists());
        drop(lease);
        store
            .storage
            .db
            .execute_batch(
                "CREATE TEMP TRIGGER stop_delete BEFORE DELETE ON main.media
             BEGIN SELECT RAISE(FAIL, 'interrupted'); END;",
            )
            .unwrap();
        assert_eq!(
            store.reclaim_preview(preview),
            Err(MediaError::State(StorageError::Constraint))
        );
        assert!(!path.exists());
        assert!(
            store
                .storage
                .db
                .query_row(
                    "SELECT preview_deleting FROM media WHERE id = ?",
                    [preview.0],
                    |row| row.get::<_, bool>(0),
                )
                .unwrap()
        );
        assert_eq!(
            store
                .storage
                .db
                .query_row(USED_BYTES, [true], |row| row.get::<_, u64>(0))
                .unwrap(),
            2
        );
        drop(store);
        fs::write(&path, b"foreign").unwrap();

        for _ in 0..2 {
            let store = fixture.open();
            assert!(store.recovery_failures().is_empty());
            assert_eq!(
                store
                    .storage
                    .db
                    .query_row(USED_BYTES, [true], |row| row.get::<_, u64>(0))
                    .unwrap(),
                0
            );
            let history = store
                .storage
                .db
                .query_row(
                    "SELECT count(*) FROM preview_intents i JOIN media_jobs j ON j.id = i.job
                 WHERE i.incident = ? AND j.media IS NULL AND j.media_key = ? AND j.confirmed = 1",
                    (part.incident.0, preview.0),
                    |row| row.get::<_, usize>(0),
                )
                .unwrap();
            assert_eq!(history, 2);
            assert_eq!(fs::read(&path).unwrap(), b"foreign");
        }
    }

    #[test]
    fn readiness_records_producer_failure_and_never_admits_an_unregistered_route() {
        let fixture = Fixture::new();
        let mut store = MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
        let part = store.start_incident(1).unwrap();
        let preview = store.begin_preview(part.incident).unwrap();
        store
            .grow(preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.fail_preview(part.incident).unwrap();
        assert_eq!(
            store.publish(preview, 10, &[]),
            Err(MediaError::Unavailable)
        );
        drop(store);

        let mut store = fixture.open();
        assert!(store.writers_after(None).unwrap().is_empty());
        assert_eq!(
            store.begin_preview(part.incident),
            Err(MediaError::Unavailable)
        );
        let original = publish_original(&mut store, part, &[ROUTE, OTHER]);
        assert_eq!(
            store.jobs_after_at(original, None, 10, false).unwrap(),
            [(job_for(&store, original, ROUTE), ROUTE)]
        );
        let recorded = store.storage.db.query_row(
            "SELECT failure, notice_pending FROM preview_intents WHERE incident = ? AND route = 2001",
            [part.incident.0], |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
        ).unwrap();
        assert_eq!(recorded, ("producer_failed".into(), true));
    }

    #[test]
    fn media_writer_enforces_both_limits_until_every_handle_closes() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 4, 5).unwrap();
        let mut output = grant.output.take().unwrap();
        let other = store.grow(id, 0, 0).unwrap();
        assert_eq!(
            grant.source.write_all(b"12345").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        grant.source.write_all(b"1234").unwrap();
        output.seek(SeekFrom::Start(4)).unwrap();
        assert_eq!(
            output.write_all(b"12").unwrap_err().kind(),
            io::ErrorKind::FileTooLarge
        );
        assert_eq!(output.seek(SeekFrom::End(0)).unwrap(), 0);
        output.write_all(b"video").unwrap();
        drop(grant);
        drop(other);
        assert_eq!(store.publish(id, 2, &[ROUTE]), Err(MediaError::Unavailable));
        assert_eq!(store.retire_at(id, 1), Err(MediaError::Unavailable));
        drop(output);
        store.publish(id, 2, &[ROUTE]).unwrap();
        assert_eq!(store.retire_at(id, 1), Err(MediaError::Unavailable));
        assert_eq!(
            fs::read(fixture.0.join("recordings").join(part.archive_name())).unwrap(),
            b"video"
        );
    }

    #[test]
    fn media_migrates_v1_and_refuses_foreign_names_and_symlinks() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let state = fixture.0.join("state");
        fs::create_dir(&state).unwrap();
        let raw = Connection::open(state.join("surveillance.db")).unwrap();
        raw.execute_batch(super::super::MIGRATIONS[0]).unwrap();
        raw.pragma_update(None, "application_id", super::super::APPLICATION_ID)
            .unwrap();
        raw.pragma_update(None, "user_version", 1).unwrap();
        raw.execute_batch(
            "UPDATE intent SET armed = 1; INSERT INTO incidents VALUES (7, 1);
                           INSERT INTO event_parts VALUES (9, 7)",
        )
        .unwrap();
        drop(raw);

        let archive_dir = fixture.0.join("recordings");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&archive_dir)
            .unwrap();
        fs::write(archive_dir.join("part-9.mp4"), b"foreign").unwrap();
        let spool = fixture.0.join("spool");
        symlink(&archive_dir, &spool).unwrap();
        assert_eq!(MediaStorage::open(&settings).err(), Some(MediaError::File));
        fs::remove_file(spool).unwrap();

        let mut store = MediaStorage::open(&settings).unwrap();
        let incident = store.storage().recent_incidents().unwrap()[0];
        let part = store.storage().parts_after(incident.id, None).unwrap()[0];
        assert!(
            store
                .storage()
                .restore_orchestrator(settings.control_origins())
                .unwrap()
                .1
                .is_some()
        );
        assert_eq!(part.archive_name(), Path::new("part-9.mp4"));
        let id = store.begin_archive(part).unwrap();
        assert_eq!(store.grow(id, 1, 1).err(), Some(MediaError::File));
        let (_, other) = archive(&mut store);
        let writing = store.get(other, "writing").unwrap();
        let stage = store.source_path(&writing);
        symlink(archive_dir.join(part.archive_name()), &stage).unwrap();
        assert_eq!(store.grow(other, 1, 1).err(), Some(MediaError::File));
        store.retire_at(other, 1).unwrap();
        assert!(fs::symlink_metadata(stage).unwrap().is_symlink());
        assert_eq!(
            fs::read(archive_dir.join(part.archive_name())).unwrap(),
            b"foreign"
        );
    }

    #[test]
    fn media_recovers_independent_grants_and_validates_growth() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (_, original) = archive(&mut store);
        let spool = store.begin_spool(None).unwrap();
        let mut grant = store.grow(original, 10, 20).unwrap();
        grant.source.write_all(b"recover me").unwrap();
        let mut preview = store.grow(spool, 30, 0).unwrap();
        preview.source.write_all(b"preview").unwrap();
        assert_eq!(
            store.grow(original, u64::MAX, 0).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(store.grow(spool, 0, 1).err(), Some(MediaError::Unavailable));
        drop(store);
        let settings = fixture.settings("delivery_routes = [2001]");
        assert_eq!(
            MediaStorage::open(&settings).err(),
            Some(MediaError::State(StorageError::Busy))
        );
        drop((grant, preview));
        let mut store = MediaStorage::open(&settings).unwrap();
        assert_eq!(store.writers_after(None).unwrap(), [original, spool]);
        let grant = store.grow(original, 0, 0).unwrap();
        let mut preview = store.grow(spool, 0, 0).unwrap();
        assert_eq!(
            (
                grant.source.limit(),
                grant.output.unwrap().limit(),
                preview.source.limit()
            ),
            (10, 20, 30)
        );
        let mut contents = Vec::new();
        preview.source.read_to_end(&mut contents).unwrap();
        assert_eq!(contents, b"preview");
        drop(preview);
        store.retire_at(spool, 1).unwrap();
        assert_eq!(store.writers_after(None).unwrap(), [original]);
    }

    fn reserve(spool: &TransferSpool, lane: TransferLane) -> Result<Workspace, MediaError> {
        spool.reserve(
            lane,
            Instant::now() + Duration::from_secs(30),
            Cancellation::default(),
        )
    }

    fn transfer_headroom(spool: &TransferSpool, before_directories: u64) {
        let mut space = spool.space.standalone().lock().unwrap();
        space.available_override =
            Some(before_directories - space.placed_transfer_directories() as u64);
    }

    #[test]
    fn shared_workspace_protects_all_configured_slots_before_and_during_transfer() {
        for transfer_first in [false, true] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let unit = store.writer_budget(Volume::Spool).unit;
            store.transfer_budget.archive_workers = 2;
            store.transfer_budget.cap = store.transfer_budget.payload * 3 + unit;
            let spool = store.transfer_spool();
            spool.protect_shared_workspace().unwrap();
            let preview = transfer_first.then(|| reserve(&spool, TransferLane::Preview).unwrap());
            let writer_blocks = grant_blocks(unit, 0, 0, unit);
            let available =
                spool.budget.floor + (3 * spool.transfer.blocks(unit) + writer_blocks) as u64;
            let id = store.begin_spool(None).unwrap();

            transfer_headroom(&spool, available - unit);
            assert_eq!(store.grow(id, unit, 0).err(), Some(MediaError::Pressure));
            transfer_headroom(&spool, available);
            drop(store.grow(id, unit, 0).unwrap());

            let preview =
                preview.unwrap_or_else(|| reserve(&spool, TransferLane::Preview).unwrap());
            // Plenty of filesystem space. One further byte would take a
            // configured lane's logical allowance.
            transfer_headroom(&spool, available + 10 * unit);
            assert_eq!(store.grow(id, 1, 0).err(), Some(MediaError::Pressure));
            drop(preview);
            assert_eq!(spool.reserved_filesystem_bytes(), writer_blocks);
        }
    }

    #[test]
    fn shared_workspace_preserves_legacy_grants_and_refuses_archive_before_preview() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let id = store.begin_spool(None).unwrap();
        let unit = store.writer_budget(Volume::Spool).unit;
        let payload = store.transfer_budget.payload;
        let bytes = payload + unit;
        let mut grant = store.grow(id, bytes, 0).unwrap();
        grant.source.write_all(b"kept").unwrap();
        grant.source.sync_all().unwrap();
        drop(grant);
        drop(store);

        let mut store = fixture.open();
        store.transfer_budget.archive_workers = 2;
        store.transfer_budget.cap = 3 * payload;
        let spool = store.transfer_spool();
        spool.protect_shared_workspace().unwrap();
        // The legacy claim uses more than the fresh non-transfer allowance.
        // One archive workspace would consume the unused preview allowance.
        assert_eq!(
            reserve(&spool, TransferLane::Archive).err(),
            Some(MediaError::Pressure)
        );
        drop(reserve(&spool, TransferLane::Preview).unwrap());
        store.retire_at(id, 1).unwrap();
        assert_eq!(spool.reserved_filesystem_bytes(), 0);
    }

    #[test]
    fn transfer_spool_cap_counts_writers_in_both_admission_orders() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.transfer_budget.cap = store.transfer_budget.payload + 1;
        let spool = store.transfer_spool();
        let id = store.begin_spool(None).unwrap();
        let grant = store.grow(id, 2, 0).unwrap();
        drop(grant);
        assert_eq!(
            reserve(&spool, TransferLane::Preview).err(),
            Some(MediaError::Pressure)
        );
        store.retire_at(id, 1).unwrap();

        let workspace = reserve(&spool, TransferLane::Preview).unwrap();
        let id = store.begin_spool(None).unwrap();
        assert_eq!(store.grow(id, 2, 0).err(), Some(MediaError::Pressure));
        drop(store.grow(id, 1, 0).unwrap());
        drop(workspace);
        drop(store.grow(id, 1, 0).unwrap());
        assert_eq!(
            reserve(&spool, TransferLane::Preview).err(),
            Some(MediaError::Pressure)
        );
    }

    #[test]
    fn transfer_spool_headroom_counts_writers_in_both_admission_orders() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let spool = store.transfer_spool();
        let unit = spool.budget.unit;
        let floor = spool.budget.floor;
        let blocks = spool.transfer.blocks(unit) as u64;
        transfer_headroom(&spool, floor + blocks + 2 * unit - 1);
        let id = store.begin_spool(None).unwrap();
        drop(store.grow(id, 1, 0).unwrap());
        assert_eq!(
            reserve(&spool, TransferLane::Preview).err(),
            Some(MediaError::Pressure)
        );
        store.retire_at(id, 1).unwrap();

        let workspace = reserve(&spool, TransferLane::Preview).unwrap();
        transfer_headroom(&spool, floor + blocks + 2 * unit - 1);
        let id = store.begin_spool(None).unwrap();
        assert_eq!(store.grow(id, 1, 0).err(), Some(MediaError::Pressure));
        transfer_headroom(&spool, floor + blocks + 2 * unit);
        drop(store.grow(id, 1, 0).unwrap());
        drop(workspace);
        let space = spool.space.standalone().lock().unwrap();
        assert_eq!(space.transfer_slots, 0);
        assert_eq!(space.reserved, 2 * u128::from(unit));
    }

    #[test]
    fn transfer_spool_shares_logical_and_pool_admission_with_anonymous_reservations() {
        for cap_pressure in [true, false] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            if cap_pressure {
                store.transfer_budget.cap = store.transfer_budget.payload;
            }
            let spool = store.transfer_spool();
            let unit = spool.budget.unit;
            let blocks = spool.transfer.blocks(unit) as u64;
            let headroom = if cap_pressure {
                blocks + 3 * unit
            } else {
                blocks + 3 * unit - 1
            };
            let available = spool.budget.floor + headroom;
            transfer_headroom(&spool, available);
            let standalone = store.reserve_transfer(1).unwrap();
            assert_eq!(
                reserve(&spool, TransferLane::Preview).err(),
                Some(MediaError::Pressure)
            );
            drop(standalone);

            let workspace = reserve(&spool, TransferLane::Preview).unwrap();
            transfer_headroom(&spool, available);
            assert_eq!(store.reserve_transfer(1).err(), Some(MediaError::Pressure));
            drop(workspace);

            transfer_headroom(&spool, available);
            drop(store.reserve_transfer(1).unwrap());
            assert_eq!(spool.space.standalone().lock().unwrap().reserved, 0);
        }
    }

    #[test]
    fn transfer_spool_archives_leave_preview_capture_and_transfer_room() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let budget = &mut store.transfer_budget;
        budget.archive_workers = 2;
        budget.cap = budget.payload * 3 + budget.preview_capture;
        let spool = store.transfer_spool();
        let unit = spool.budget.unit;
        let capture = spool.transfer.preview_capture;
        let available = spool.budget.floor
            + (spool.transfer.blocks(unit) * 3 + grant_blocks(capture, 0, 0, unit)) as u64;
        transfer_headroom(&spool, available - 1);
        let archive = reserve(&spool, TransferLane::Archive).unwrap();
        transfer_headroom(&spool, available - 1);
        assert_eq!(
            reserve(&spool, TransferLane::Archive).err(),
            Some(MediaError::Pressure)
        );
        transfer_headroom(&spool, available);
        let other_archive = std::thread::spawn({
            let spool = spool.clone();
            move || reserve(&spool, TransferLane::Archive).unwrap()
        })
        .join()
        .unwrap();
        transfer_headroom(&spool, available);
        assert_eq!(
            reserve(&spool, TransferLane::Archive).err(),
            Some(MediaError::Pressure)
        );
        let legacy = store.begin_spool(None).unwrap();
        assert_eq!(store.grow(legacy, 1, 0).err(), Some(MediaError::Pressure));

        let incident = store.start_incident(1).unwrap().incident;
        let media = store.begin_preview(incident).unwrap();
        drop(store.grow(media, capture, 0).unwrap());
        let preview = reserve(&spool, TransferLane::Preview).unwrap();
        assert_eq!(
            reserve(&spool, TransferLane::Preview).err(),
            Some(MediaError::Pressure)
        );
        let root = fixture.0.join("spool/transfer-workspaces");
        let mut inodes = (0..=2)
            .map(|slot| {
                let meta = fs::metadata(root.join(format!("slot-{slot}"))).unwrap();
                assert_eq!(meta.mode() & 0o777, 0o700);
                meta.ino()
            })
            .collect::<Vec<_>>();
        inodes.sort_unstable();
        inodes.dedup();
        assert_eq!(inodes.len(), 3);
        drop((archive, other_archive, preview));
        assert!(fs::read_dir(root).unwrap().next().is_none());
        let space = spool.space.standalone().lock().unwrap();
        assert_eq!(space.transfer_slots, 0);
        assert_eq!(space.reserved, grant_blocks(capture, 0, 0, unit));
    }

    #[test]
    fn transfer_spool_written_archive_leaves_preview_headroom() {
        let fixture = Fixture::new();
        let store = fixture.open();
        let spool = store.transfer_spool();
        let unit = spool.budget.unit;
        let blocks = spool.transfer.blocks(unit);
        let available = spool.budget.floor
            + (2 * blocks + grant_blocks(spool.transfer.preview_capture, 0, 0, unit)) as u64;
        spool.space.standalone().lock().unwrap().available_override = Some(available);
        let archive = spool.admit(TransferLane::Archive).unwrap();
        assert_eq!(
            spool.space.standalone().lock().unwrap().reserved,
            2 * blocks
        );
        let path = fixture.0.join("spool/candidate");
        let mut output = File::create(&path).unwrap();
        fs::remove_file(path).unwrap();
        let placement = archive.track().unwrap();
        output.write_all(&vec![1; unit as usize]).unwrap();
        output.sync_data().unwrap();
        let metadata = output.metadata().unwrap();
        assert!(metadata.blocks() * 512 >= unit);
        // Model the capture allocation having consumed the protected space.
        let available = available - grant_blocks(spool.transfer.preview_capture, 0, 0, unit) as u64;
        spool.space.standalone().lock().unwrap().available_override = Some(available - unit);
        assert_eq!(placement.placed.load(Ordering::Acquire), 0);
        let preview = reserve(&spool, TransferLane::Preview).unwrap();
        assert_eq!(
            spool.space.standalone().lock().unwrap().reserved,
            2 * blocks
        );
        drop(preview);
        assert_eq!(
            spool.space.standalone().lock().unwrap().reserved,
            2 * blocks
        );

        spool.space.standalone().lock().unwrap().available_override =
            Some(spool.budget.floor + blocks as u64 - 1);
        assert_eq!(
            spool.admit(TransferLane::Preview).err(),
            Some(MediaError::Pressure)
        );
        spool.space.standalone().lock().unwrap().available_override =
            Some(spool.budget.floor + blocks as u64);
        drop(reserve(&spool, TransferLane::Preview).unwrap());
        placement.observe(&metadata);
        assert_eq!(placement.placed.load(Ordering::Acquire), unit);
        drop(placement);
        // A retiring candidate loses its credit even if its descriptor has
        // yet to close. A replacement starts without its predecessor's credit.
        let replacement = archive.track().unwrap();
        assert_eq!(replacement.placed.load(Ordering::Acquire), 0);
        drop(output);
        drop(replacement);
        drop(archive);
        assert_eq!(spool.space.standalone().lock().unwrap().reserved, 0);
    }

    #[test]
    fn transfer_spool_published_preview_can_send_during_live_capture() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let spool = store.transfer_spool();
        let unit = spool.budget.unit;
        let capture = spool.transfer.preview_capture;
        let blocks = spool.transfer.blocks(unit);
        let first = store.start_incident(1).unwrap().incident;
        let published = store.begin_preview(first).unwrap();
        let mut grant = store.grow(published, 1, 0).unwrap();
        grant.source.write_all(b"p").unwrap();
        drop(grant);
        store.publish(published, 1, &[]).unwrap();
        assert_eq!(
            store
                .jobs_after_at(published, None, 2, false)
                .unwrap()
                .len(),
            2
        );

        let available =
            spool.budget.floor + (2 * blocks + grant_blocks(capture, 0, 0, unit)) as u64;
        transfer_headroom(&spool, available);
        let archive = reserve(&spool, TransferLane::Archive).unwrap();
        transfer_headroom(&spool, available);
        let next = store.start_incident(2).unwrap().incident;
        let recording = store.begin_preview(next).unwrap();
        let mut grant = store.grow(recording, capture, 0).unwrap();
        grant.source.write_all(&vec![1; unit as usize]).unwrap();
        grant.source.sync_all().unwrap();
        assert!(grant.source.file.metadata().unwrap().blocks() * 512 >= unit);
        transfer_headroom(&spool, available - unit);
        let preview = reserve(&spool, TransferLane::Preview).unwrap();
        assert_eq!(
            spool.space.standalone().lock().unwrap().reserved,
            2 * blocks + grant_blocks(capture, 0, 0, unit)
        );
        drop(archive);
        assert_eq!(
            spool.space.standalone().lock().unwrap().reserved,
            blocks + grant_blocks(capture, 0, 0, unit)
        );
        drop(preview);
        assert_eq!(
            spool.space.standalone().lock().unwrap().reserved,
            grant_blocks(capture, 0, 0, unit)
        );
        drop(grant);
    }

    #[test]
    fn transfer_spool_preview_can_send_after_publication_at_minimum_cap() {
        let fixture = Fixture::new();
        let text = fixture.settings_text("delivery_routes = [2001]");
        let settings = Settings::parse(&text).unwrap();
        let capture = settings.recording().preview_source_bytes();
        let minimum = capture + 2 * settings.delivery().video_max_bytes;
        let settings = Settings::parse(&text.replace(
            "spool_bytes = 134217728",
            &format!("spool_bytes = {minimum}"),
        ))
        .unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let spool = store.transfer_spool();
        let archive = reserve(&spool, TransferLane::Archive).unwrap();
        let incident = store.start_incident(1).unwrap().incident;
        let preview = store.begin_preview(incident).unwrap();
        let mut grant = store.grow(preview, capture, 0).unwrap();
        grant.source.write_all(&vec![1; capture as usize]).unwrap();
        drop(grant);
        store.publish(preview, 1, &[]).unwrap();
        drop(reserve(&spool, TransferLane::Preview).unwrap());
        drop(archive);
        assert_eq!(
            spool.admit(TransferLane::Archive).err(),
            Some(MediaError::Pressure)
        );
    }

    #[test]
    fn transfer_spool_preview_grows_after_writing_at_exact_headroom() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let spool = store.transfer_spool();
        let unit = spool.budget.unit;
        let capture = spool.transfer.preview_capture;
        let available = spool.budget.floor
            + (2 * spool.transfer.blocks(unit) + grant_blocks(capture, 0, 0, unit)) as u64;
        transfer_headroom(&spool, available);
        let archive = reserve(&spool, TransferLane::Archive).unwrap();
        transfer_headroom(&spool, available);
        let incident = store.start_incident(1).unwrap().incident;
        let preview = store.begin_preview(incident).unwrap();
        let first = unit + 1;
        let mut grant = store.grow(preview, first, 0).unwrap();
        grant.source.write_all(&vec![1; unit as usize]).unwrap();
        grant.source.sync_all().unwrap();
        assert!(grant.source.file.metadata().unwrap().blocks() * 512 >= unit);
        drop(grant);

        let remaining = spool.budget.floor
            + (spool.transfer.blocks(unit) + grant_blocks(capture, 0, 0, unit)) as u64
            - unit;
        spool.space.standalone().lock().unwrap().available_override = Some(remaining - 1);
        assert_eq!(
            store.grow(preview, capture - first, 0).err(),
            Some(MediaError::Pressure)
        );
        spool.space.standalone().lock().unwrap().available_override = Some(remaining);
        let grant = store.grow(preview, capture - first, 0).unwrap();
        assert_eq!(grant.source.limit(), capture);
        drop((grant, archive));
    }

    #[test]
    fn transfer_spool_capture_grows_before_archive_allocation_is_observed() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let spool = store.transfer_spool();
        let unit = spool.budget.unit;
        let capture = spool.transfer.preview_capture;
        let available = spool.budget.floor
            + (2 * spool.transfer.blocks(unit) + grant_blocks(capture, 0, 0, unit)) as u64;
        transfer_headroom(&spool, available);
        let archive = spool.admit(TransferLane::Archive).unwrap();
        let path = fixture.0.join("spool/candidate");
        let mut output = File::create(&path).unwrap();
        fs::remove_file(path).unwrap();
        let placement = archive.track().unwrap();
        output.write_all(&vec![1; unit as usize]).unwrap();
        output.sync_data().unwrap();
        assert!(output.metadata().unwrap().blocks() * 512 >= unit);
        transfer_headroom(&spool, available - unit);

        let incident = store.start_incident(1).unwrap().incident;
        let preview = store.begin_preview(incident).unwrap();
        let mut grant = store.grow(preview, capture, 0).unwrap();
        assert_eq!(grant.source.limit(), capture);
        assert_eq!(placement.placed.load(Ordering::Acquire), 0);
        assert_eq!(store.grow(preview, 1, 0).err(), Some(MediaError::Pressure));
        grant.source.write_all(b"p").unwrap();
        grant.source.sync_all().unwrap();
        assert!(grant.source.file.metadata().unwrap().blocks() * 512 >= unit);
        transfer_headroom(&spool, available - 2 * unit);
        grant.source.write_all(&vec![1; unit as usize - 1]).unwrap();
        assert_eq!(placement.placed.load(Ordering::Acquire), 0);
        grant.source.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(
            grant.source.write(b"x").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        drop(grant);
        store.publish(preview, 1, &[]).unwrap();
        transfer_headroom(&spool, available - 2 * unit);
        let next = store.start_incident(2).unwrap().incident;
        let next = store.begin_preview(next).unwrap();
        assert_eq!(
            store.grow(next, capture, 0).err(),
            Some(MediaError::Pressure)
        );
        drop((placement, output, archive));
    }

    #[test]
    fn transfer_spool_published_preview_cannot_fund_new_capture() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let capture = store.transfer_budget.preview_capture;
        let first = store.start_incident(1).unwrap().incident;
        let preview = store.begin_preview(first).unwrap();
        let mut grant = store.grow(preview, capture, 0).unwrap();
        grant.source.write_all(&vec![1; capture as usize]).unwrap();
        drop(grant);
        store.publish(preview, 1, &[]).unwrap();

        store.transfer_budget.cap = 2 * store.transfer_budget.payload + 2 * capture - 1;
        assert_eq!(
            reserve(&store.transfer_spool(), TransferLane::Archive).err(),
            Some(MediaError::Pressure)
        );
        store.transfer_budget.cap += 1;
        let spool = store.transfer_spool();
        let archive = reserve(&spool, TransferLane::Archive).unwrap();
        let next = store.start_incident(2).unwrap().incident;
        let new_preview = store.begin_preview(next).unwrap();
        drop(store.grow(new_preview, capture, 0).unwrap());
        drop(reserve(&spool, TransferLane::Preview).unwrap());
        drop(archive);
        assert!(store.get(preview, "ready").is_ok());
    }

    #[test]
    fn transfer_spool_counts_growth_once_across_durable_commit() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.transfer_budget.cap = store.transfer_budget.payload + 2;
        let spool = store.transfer_spool();
        let id = store.begin_spool(None).unwrap();
        spool
            .space
            .standalone()
            .lock()
            .unwrap()
            .pending_spool_growth
            .insert(id, 3);
        assert_eq!(
            spool.admit(TransferLane::Preview).err(),
            Some(MediaError::Pressure)
        );

        spool
            .space
            .standalone()
            .lock()
            .unwrap()
            .pending_spool_growth
            .insert(id, 2);
        drop(spool.admit(TransferLane::Preview).unwrap());
        store
            .storage
            .db
            .execute("UPDATE media SET source_bytes = 2 WHERE id = ?", [id.0])
            .unwrap();
        drop(spool.admit(TransferLane::Preview).unwrap());
        spool
            .space
            .standalone()
            .lock()
            .unwrap()
            .pending_spool_growth
            .remove(&id);
        drop(spool.admit(TransferLane::Preview).unwrap());
    }

    #[test]
    fn transfer_spool_setup_rolls_back_after_creating_slot() {
        let fixture = Fixture::new();
        let store = fixture.open();
        let spool = store.transfer_spool();
        let error = spool.reserve_with(
            TransferLane::Preview,
            Instant::now() + Duration::from_secs(30),
            Cancellation::default(),
            |path| {
                assert!(path.is_dir());
                assert_eq!(spool.space.standalone().lock().unwrap().transfer_slots, 1);
                Err(io::Error::from_raw_os_error(libc::EIO))
            },
        );
        assert_eq!(error.err(), Some(MediaError::File));
        {
            let space = spool.space.standalone().lock().unwrap();
            assert_eq!(space.transfer_slots, 0);
            assert_eq!(space.reserved, 0);
        }
        assert!(!fixture.0.join("spool/transfer-workspaces/slot-0").exists());
        drop(reserve(&spool, TransferLane::Preview).unwrap());
    }

    #[test]
    fn transfer_spool_reopen_recovers_empty_slots_and_preserves_foreign_entries() {
        let fixture = Fixture::new();
        drop(fixture.open());
        let root = fixture.0.join("spool/transfer-workspaces");
        create_workspace_directory(&root).unwrap();
        let orphan = root.join(format!("slot-{MAX_ARCHIVE_WORKERS}"));
        create_workspace_directory(&orphan).unwrap();
        let foreign = root.join("slot-0");
        symlink(&fixture.0, &foreign).unwrap();
        let settings = fixture.settings("delivery_routes = [2001]");
        assert_eq!(MediaStorage::open(&settings).err(), Some(MediaError::File));
        assert!(fs::symlink_metadata(&foreign).unwrap().is_symlink());
        fs::remove_file(foreign).unwrap();
        let store = MediaStorage::open(&settings).unwrap();
        assert!(!orphan.exists());
        drop(reserve(&store.transfer_spool(), TransferLane::Preview).unwrap());
    }

    #[test]
    fn validated_handoff_checks_state_again_after_read_only_inspection() {
        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let config = settings.storage();
        for path in [&config.state_path, &config.archive_path, &config.spool_path] {
            fs::create_dir(path).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let checked = StoragePreflight::check(&settings).unwrap();
        let state = &config.state_path;
        let state_directory = checked.reopen(StorageRole::State, state).unwrap();
        lock_state(&state_directory).unwrap();
        let mut binding = checked.inspect_state(&state_directory, state).unwrap();

        let saved = fixture.0.join("checked-state");
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    fs::rename(state, &saved).unwrap();
                    fs::create_dir(state).unwrap();
                })
                .join()
                .unwrap();
        });
        assert_eq!(
            binding.ensure_present(),
            Err(PreflightError::Directory {
                role: StorageRole::State,
                kind: super::super::PreflightFailure::IdentityChanged,
            })
        );
        assert_eq!(fs::read_dir(&saved).unwrap().count(), 0);
        assert_eq!(fs::read_dir(state).unwrap().count(), 0);
    }

    pub(super) fn validated_settings(fixture: &Fixture, routes: &str) -> Settings {
        let settings = Settings::parse(&fixture.settings_text(routes).replace(
            "/run/surveillance/scratch",
            fixture.0.join("scratch").to_str().unwrap(),
        ))
        .unwrap();
        fs::create_dir_all(&settings.storage().scratch_path).unwrap();
        fs::set_permissions(
            &settings.storage().scratch_path,
            fs::Permissions::from_mode(0o700),
        )
        .unwrap();
        settings
    }

    #[test]
    fn validated_preparation_keeps_routes_and_recovery_pending() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let now = wall_time_ms().unwrap();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 8, 8).unwrap();
        grant
            .output
            .as_mut()
            .unwrap()
            .write_all(b"original")
            .unwrap();
        drop(grant);
        store.prepare_publication(id, now, &[ROUTE, OTHER]).unwrap();
        let preview_part = store.start_incident(now).unwrap();
        let preview = store.begin_preview(preview_part.incident).unwrap();
        store
            .grow(preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.publish(preview, now, &[]).unwrap();
        let job = job_for(&store, preview, ROUTE);
        drop(store.begin_delivery(job, now).unwrap());
        let database = fixture.0.join("state/surveillance.db");
        drop(store);
        let before = fs::read(&database).unwrap();

        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let checked = StoragePreflight::check(&settings).unwrap();
        let prepared = MediaStorage::prepare(&settings, checked).unwrap();
        let scratch = open_directory(&settings.storage().scratch_path).unwrap();
        let retained = File::from(prepared.scratch_directory().try_clone_to_owned().unwrap());
        assert_eq!(
            retained.metadata().unwrap().ino(),
            scratch.metadata().unwrap().ino()
        );
        let (store, _) = prepared.into_parts();
        assert_eq!(
            store.pending_recovery_after(None).unwrap(),
            [(id, RecoveryTransition::Publication)]
        );
        let saved = store.saved_grants().unwrap();
        assert_ne!(saved, [0; 2]);
        assert_eq!(
            store
                .spaces
                .each_ref()
                .map(|space| space.lock().unwrap().reserved),
            saved
        );
        assert!(
            !fixture
                .0
                .join("recordings")
                .join(part.archive_name())
                .exists()
        );
        assert_eq!(fs::read(&database).unwrap(), before);
        drop(store);

        let store = MediaStorage::open(&settings).unwrap();
        assert!(store.pending_recovery_after(None).unwrap().is_empty());
        assert_eq!(
            fs::read(fixture.0.join("recordings").join(part.archive_name())).unwrap(),
            b"original"
        );
        assert_ne!(fs::read(database).unwrap(), before);
    }

    #[test]
    fn validated_owner_outlives_each_escaped_dependency() {
        let fixture = Fixture::new();
        drop(fixture.open());
        let settings = validated_settings(&fixture, "delivery_routes = [2001, 2002]");
        let prepare =
            || MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap());
        let (mut store, _) = prepare().unwrap().into_parts();
        let busy = Some(MediaError::State(StorageError::Busy));
        let (_, staged) = archive(&mut store);
        let stage_name = format!("media-{}.stage", staged.0);
        let stage = settings.storage().archive_path.join(stage_name);
        let mut writer = store.grow(staged, 1, 1).unwrap().source;
        writer.write_all(b"x").unwrap();
        drop(store);
        assert_eq!(prepare().err(), busy);
        drop(writer);

        let (mut store, _) = prepare().unwrap().into_parts();
        let part = legacy_incident(&mut store, 1).unwrap();
        let ready = ready_archive(&mut store, part, 1, &[ROUTE]);
        let job = job_for(&store, ready, ROUTE);
        let lease = store.lease_at(job, 1).unwrap();
        drop(store);
        assert_eq!(prepare().err(), busy);
        drop(lease);

        let (mut store, _) = prepare().unwrap().into_parts();
        let cancelled = store.select_retirement_file(staged, 2, true).unwrap();
        drop(store);
        assert_eq!(prepare().err(), busy);
        drop(cancelled);
        assert!(stage.exists());

        let (mut store, _) = prepare().unwrap().into_parts();
        let transition = store.select_retirement_file(staged, 2, false).unwrap();
        let size = transition.run().unwrap();
        let cleanup = store.finish_file_transition(&transition, size).unwrap();
        drop(store);
        assert_eq!(prepare().err(), busy);
        cleanup.run().unwrap();
        assert_eq!(prepare().err(), busy);
        drop(transition);
        assert!(!stage.exists());

        let (store, _) = prepare().unwrap().into_parts();
        assert!(store.pending_recovery_after(None).unwrap().is_empty());
        let space = Arc::clone(&store.spaces[0]);
        drop(store);
        assert_eq!(prepare().err(), busy);
        drop(space);
        assert!(prepare().is_ok());
    }

    #[test]
    fn media_replays_publication_on_both_sides_of_install_with_recorded_routes() {
        for checkpoint in ["before_install", "after_link", "after_cleanup"] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let (part, id) = archive(&mut store);
            let mut grant = store.grow(id, 8, 8).unwrap();
            grant
                .output
                .as_mut()
                .unwrap()
                .write_all(b"original")
                .unwrap();
            drop(grant);
            store.fail_preview(part.incident).unwrap();
            store.prepare_publication(id, 42, &[OTHER, ROUTE]).unwrap();
            assert!(store.jobs_after_at(id, None, 1, false).unwrap().is_empty());
            let media = store.get(id, "publishing").unwrap();
            let output = fixture
                .0
                .join("recordings")
                .join(format!("media-{}.output", id.0));
            let original = fixture.0.join("recordings").join(part.archive_name());
            match checkpoint {
                "before_install" => {}
                "after_link" => {
                    store.install(&media).unwrap();
                }
                "after_cleanup" => {
                    let file = store.select_file_transition(media, RecoveryTransition::Publication);
                    assert_eq!(file.run().unwrap(), 8);
                }
                _ => unreachable!(),
            }
            assert_eq!(store.retire_at(id, 1), Err(MediaError::Unavailable));
            assert_eq!(store.grow(id, 0, 0).err(), Some(MediaError::Unavailable));
            if checkpoint == "after_cleanup" {
                assert!(!output.exists());
            } else {
                assert_eq!(fs::read(&output).unwrap(), b"original");
            }
            assert_eq!(original.exists(), checkpoint != "before_install");
            drop(store);

            let mut store =
                MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
            assert!(!output.exists());
            assert_eq!(fs::read(original).unwrap(), b"original");
            let (phase, closed): (String, i64) = store
                .storage
                .db
                .query_row(
                    "SELECT phase, closed_ms FROM media WHERE id = ?",
                    [id.0],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .unwrap();
            assert_eq!((phase.as_str(), closed), ("ready", 42));
            let revoked = store.storage.db.query_row(
                "SELECT id, part_key, incident_key FROM media_jobs WHERE media = ? AND route = 2002",
                [id.0], |row| Ok((MediaJobId(row.get(0)?), EventPartId(row.get(1)?), IncidentId(row.get(2)?))),
            ).unwrap();
            assert_eq!((revoked.1, revoked.2), (part.id, part.incident));
            assert_eq!(
                store.lease_at(revoked.0, 42).err(),
                Some(MediaError::Unavailable)
            );
            let jobs = store.jobs_after_at(id, None, 42, false).unwrap();
            let [(job, ROUTE)] = jobs.as_slice() else {
                panic!("expected only the allowed route")
            };
            let mut lease = store.lease_at(*job, 42).unwrap();
            let mut data = Vec::new();
            lease.read_to_end(&mut data).unwrap();
            assert_eq!(data, b"original");
            assert_eq!(store.confirm(&lease), Err(MediaError::Unavailable));
        }
    }

    #[test]
    fn media_pressure_preserves_originals_until_capacity_recovers() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, first) = archive(&mut store);
        let mut grant = store.grow(first, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"keep").unwrap();
        drop(grant);
        store.publish(first, 1, &[]).unwrap();

        let (_, next) = archive(&mut store);
        let spool = store.begin_spool(None).unwrap();
        // Btrfs subvolumes can have distinct device numbers in the same pool.
        let pool = Pool::Btrfs([17; 16]);
        store.archive.pool = pool;
        store.spool.pool = pool;
        store.spool.key.0 = store.archive.key.0 ^ 1;
        let unit = store.archive.unit;
        let floor = store.archive_floor;
        store.spaces[0].lock().unwrap().available_override = Some(store.spool.unit);
        assert_eq!(store.grow(spool, 1, 0).err(), Some(MediaError::Pressure));
        store.spaces[0].lock().unwrap().available_override = Some(floor + 6 * unit);
        let spool_grant = store.grow(spool, 1, 0).unwrap();
        let archive_grant = store.grow(next, 1, 1).unwrap();
        assert!(Arc::ptr_eq(
            &spool_grant.source.space,
            &archive_grant.source.space
        ));
        drop((spool_grant, archive_grant));
        assert_eq!(store.grow(next, unit, 0).err(), Some(MediaError::Pressure));
        assert_eq!(
            store.grow(next, 1_048_572, 0).err(),
            Some(MediaError::Pressure)
        );
        let old = store.grow(next, 0, 0).unwrap();
        assert_eq!((old.source.limit(), old.output.unwrap().limit()), (1, 1));
        let original = fixture.0.join("recordings").join(part.archive_name());
        assert_eq!(fs::read(&original).unwrap(), b"keep");

        store.spaces[0].lock().unwrap().available_override = Some(floor + 7 * unit);
        assert_eq!(store.grow(next, unit, 0).unwrap().source.limit(), unit + 1);
        store.retire_at(spool, 1).unwrap();
        let spool = store.begin_spool(None).unwrap();
        store.grow(spool, 1, 0).unwrap();
        assert_eq!(fs::read(original).unwrap(), b"keep");
    }

    #[test]
    fn media_headroom_charges_allocated_rewriteable_blocks() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (_, writer) = archive(&mut store);
        let unit = store.archive.unit;
        let mut grant = store.grow(writer, unit, unit).unwrap();
        let block: Vec<u8> = (0..unit).map(|pos| pos as u8).collect();
        grant.source.write_all(&block).unwrap();
        grant.source.sync_all().unwrap();
        assert_eq!(grant.source.seek(SeekFrom::Start(0)).unwrap(), 0);
        assert!(grant.source.file.metadata().unwrap().blocks() * 512 >= unit);

        let spool = store.begin_spool(None).unwrap();
        let spool_unit = store.spool.unit;
        store.spaces[0].lock().unwrap().available_override =
            Some(store.archive_floor + 3 * unit + 2 * spool_unit);
        assert_eq!(store.grow(spool, 1, 0).err(), Some(MediaError::Pressure));
        store.spaces[0].lock().unwrap().available_override =
            Some(store.archive_floor + 4 * unit + 2 * spool_unit);
        assert_eq!(store.grow(spool, 1, 0).unwrap().source.limit(), 1);
        grant.source.write_all(b"rewrite").unwrap();
    }

    #[test]
    fn media_exact_headroom_protects_finalization_from_source_rewrite() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, writer) = archive(&mut store);
        let unit = store.archive.unit;
        let floor = store.archive_floor;
        // One source block, two output blocks, and one replacement block per file.
        store.spaces[0].lock().unwrap().available_override = Some(floor + 5 * unit);
        let mut grant = store.grow(writer, unit, 2 * unit).unwrap();
        let block = vec![1; unit as usize];
        grant.source.write_all(&block).unwrap();
        grant.source.sync_all().unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(floor + 4 * unit);
        grant.source.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(
            grant.source.write(b"rewrite").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        assert_eq!(grant.source.stream_position().unwrap(), 0);
        let mut first = [0];
        grant.source.read_exact(&mut first).unwrap();
        assert_eq!(first, [1]);
        let mut output = grant.output.unwrap();
        output.write_all(&block[..1]).unwrap();
        output.sync_all().unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(floor + 3 * unit);
        output.write_all(&block[1..]).unwrap();
        output.write_all(&block).unwrap();
        assert_eq!(output.stream_position().unwrap(), 2 * unit);
        store.spaces[0].lock().unwrap().available_override = Some(floor + 2 * unit);
        grant.source.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(
            grant.source.write(b"rewrite").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        output.seek(SeekFrom::Start(unit - 1)).unwrap();
        assert_eq!(
            output.write(b"ab").unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        output.seek(SeekFrom::Start(0)).unwrap();
        output.write_all(b"header").unwrap();
        drop((grant.source, output));
        store.publish(writer, 2, &[]).unwrap();
        let ready = fixture.0.join("recordings").join(part.archive_name());
        let mut expected = [block.as_slice(), block.as_slice()].concat();
        expected[..6].copy_from_slice(b"header");
        assert_eq!(fs::read(ready).unwrap(), expected);
    }

    #[test]
    fn media_sync_failure_withholds_credit_without_blocking_other_grants() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let unit = store.archive.unit;
        let floor = store.archive_floor;
        let block = vec![1; unit as usize];
        let bad = store.begin_spool(None).unwrap();
        let mut bad_grant = store.grow(bad, 2 * unit, 0).unwrap();
        bad_grant.source.write_all(&block).unwrap();
        let (_, writer) = archive(&mut store);
        let mut good = store.grow(writer, unit, unit).unwrap();
        good.source.write_all(&block).unwrap();
        let mut output = good.output.take().unwrap();
        output.write_all(&block[..1]).unwrap();

        {
            let mut space = store.spaces[0].lock().unwrap();
            let tracked = space.files.get_mut(&(bad, WriterFile::Source)).unwrap();
            assert_eq!(tracked.placed, unit);
            tracked.fail_sync = true;
            tracked.dirty = true;
            space.available_override = Some(floor + 4 * unit);
        }
        assert_eq!(
            output.write(&block[1..]).unwrap_err().raw_os_error(),
            Some(libc::ENOSPC)
        );
        assert_eq!(
            store.spaces[0].lock().unwrap().files[&(bad, WriterFile::Source)].placed,
            0
        );

        store.spaces[0].lock().unwrap().available_override = Some(floor + 5 * unit);
        output.write_all(&block[1..]).unwrap();
        store.spaces[0].lock().unwrap().available_override = Some(floor + 9 * unit);
        let other = store.begin_spool(None).unwrap();
        assert_eq!(store.grow(other, 1, 0).unwrap().source.limit(), 1);
        assert_eq!(store.grow(bad, 1, 0).err(), Some(MediaError::File));
        assert_eq!(
            bad_grant.source.write(b"x").unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );

        store.spaces[0]
            .lock()
            .unwrap()
            .files
            .get_mut(&(bad, WriterFile::Source))
            .unwrap()
            .fail_sync = false;
        bad_grant.source.write_all(b"x").unwrap();
    }

    #[test]
    fn media_one_shot_writeback_failure_keeps_staging_unpublished() {
        for report_before_publish in [false, true] {
            let fixture = Fixture::new();
            let mut store = fixture.open();
            let (part, id) = archive(&mut store);
            let mut grant = store.grow(id, 1, 8).unwrap();
            let output = grant.output.as_mut().unwrap();
            output.write_all(b"staged").unwrap();
            store.spaces[0]
                .lock()
                .unwrap()
                .files
                .get_mut(&(id, WriterFile::Output))
                .unwrap()
                .fail_sync = true;

            let unrelated = store.begin_spool(None).unwrap();
            store.grow(unrelated, 1, 0).unwrap();
            {
                let mut space = store.spaces[0].lock().unwrap();
                let tracked = space.files.get_mut(&(id, WriterFile::Output)).unwrap();
                assert!(tracked.failure.as_ref().unwrap().pending);
                tracked.fail_sync = false;
                assert!(tracked.observe_placed().is_ok());
            }
            if report_before_publish {
                assert_eq!(
                    output.sync_all().unwrap_err().raw_os_error(),
                    Some(libc::EIO)
                );
                output.sync_all().unwrap();
            }
            drop(grant);
            assert!(store.get(id, "writing").unwrap().writeback_failed);
            drop(store);

            let mut store = fixture.open();
            assert_eq!(store.publish(id, 2, &[ROUTE]), Err(MediaError::File));
            let media = store.get(id, "writing").unwrap();
            let staged = store.output_path(id);
            assert_eq!(fs::read(&staged).unwrap(), b"staged");
            let ready = fixture.0.join("recordings").join(part.archive_name());
            assert!(!ready.exists());
            assert!(
                store
                    .jobs_after_at(media.id, None, 1, false)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(store.publish(id, 3, &[ROUTE]), Err(MediaError::File));
            store.retire_at(id, 1).unwrap();
            assert!(fs::symlink_metadata(&staged).is_err());
            assert!(!ready.exists());
            let rebuilt = store.begin_archive(part).unwrap();
            let mut grant = store.grow(rebuilt, 1, 8).unwrap();
            grant
                .output
                .as_mut()
                .unwrap()
                .write_all(b"rebuilt")
                .unwrap();
            drop(grant);
            store.publish(rebuilt, 4, &[ROUTE]).unwrap();
            assert_eq!(fs::read(ready).unwrap(), b"rebuilt");
        }
    }

    #[test]
    fn media_writeback_check_survives_failed_error_commit() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 1, 8).unwrap();
        grant.output.as_mut().unwrap().write_all(b"staged").unwrap();
        drop(grant);
        drop(store);

        // A reopened grant has no tracked descriptor. Inject the error on its
        // fallback sync, after the guard commits but while SQLite is locked.
        let mut store = fixture.open();
        store.spaces[0].lock().unwrap().publication_sync_blocker =
            Some(Connection::open(fixture.0.join("state/surveillance.db")).unwrap());
        assert_eq!(store.publish(id, 2, &[ROUTE]), Err(MediaError::File));
        let blocker = store.spaces[0]
            .lock()
            .unwrap()
            .publication_sync_blocker
            .take()
            .unwrap();
        assert!(!blocker.is_autocommit());
        blocker.execute_batch("ROLLBACK").unwrap();
        let media = store.get(id, "writing").unwrap();
        assert!(!media.writeback_failed);
        assert!(media.writeback_pending);
        let staging = fixture
            .0
            .join("recordings")
            .join(format!("media-{}.output", id.0));
        let ready = fixture.0.join("recordings").join(part.archive_name());
        File::open(&staging).unwrap().sync_all().unwrap();

        assert_eq!(store.publish(id, 3, &[ROUTE]), Err(MediaError::File));
        assert!(!ready.exists());
        assert!(store.jobs_after_at(id, None, 1, false).unwrap().is_empty());
        drop(store);

        let mut store = fixture.open();
        assert_eq!(store.publish(id, 4, &[ROUTE]), Err(MediaError::File));
        assert!(!ready.exists());
        let jobs: i64 = store
            .storage
            .db
            .query_row(
                "SELECT count(*) FROM media_jobs WHERE media_key = ?",
                [id.0],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(jobs, 0);
        assert_eq!(fs::read(&staging).unwrap(), b"staged");
        store.retire_at(id, 1).unwrap();
        assert!(!staging.exists());
        assert!(store.begin_archive(part).is_ok());
    }

    #[test]
    fn media_separate_pools_do_not_share_write_lock() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.spool.pool = Pool::Btrfs([18; 16]);
        let spool = store.begin_spool(None).unwrap();
        let spool = store.grow(spool, 2, 0).unwrap();
        let (_, archive) = archive(&mut store);
        let mut archive = store.grow(archive, 2, 2).unwrap();
        archive.source.write_all(b"ok").unwrap();
        archive.source.seek(SeekFrom::Start(0)).unwrap();

        let _spool_lock = spool.source.space.lock().unwrap();
        assert!(archive.source.space.try_lock().is_ok());
        archive.source.write_all(b"go").unwrap();
    }

    fn btrfs_observation(metadata: &fs::Metadata, device: u64) -> FileIdentity {
        FileIdentity {
            pool: Pool::Btrfs([42; 16]),
            tree: 256,
            device,
            inode: metadata.ino(),
            birth: metadata.created().unwrap().duration_since(UNIX_EPOCH).ok(),
        }
    }

    #[test]
    fn media_persisted_btrfs_claim_survives_mount_device_change() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let mut store = MediaStorage::open_with_identity(&settings, |_, metadata| {
            Ok(btrfs_observation(metadata, 123))
        })
        .unwrap();
        let id = store.begin_spool(None).unwrap();
        let mut grant = store.grow(id, 4, 0).unwrap();
        grant.source.write_all(b"data").unwrap();
        let media = store.get(id, "writing").unwrap();
        assert_eq!(media.source.unwrap()[0], 1); // Persisted Btrfs claim.
        drop(grant);
        drop(store);

        let mut store = MediaStorage::open_with_identity(&settings, |_, metadata| {
            Ok(btrfs_observation(metadata, 456))
        })
        .unwrap();
        let mut grant = store.grow(id, 0, 0).unwrap();
        let mut staged = Vec::new();
        grant.source.read_to_end(&mut staged).unwrap();
        assert_eq!(staged, b"data");
        drop(grant);

        for (pool, tree) in [(Pool::Btrfs([43; 16]), 256), (Pool::Btrfs([42; 16]), 257)] {
            let media = store.get(id, "writing").unwrap();
            let file = File::open(store.source_path(&media)).unwrap();
            let mut observed = btrfs_observation(&file.metadata().unwrap(), 456);
            observed.pool = pool;
            observed.tree = tree;
            assert_ne!(
                observed.encode().unwrap().as_slice(),
                media.source.as_deref().unwrap()
            );
        }
        let media = store.get(id, "writing").unwrap();
        let stage = store.source_path(&media);
        fs::rename(&stage, stage.with_extension("saved")).unwrap();
        fs::write(&stage, b"foreign").unwrap();
        assert_eq!(store.grow(id, 0, 0).err(), Some(MediaError::File));
        store.retire_at(id, 1).unwrap();
        assert_eq!(fs::read(stage).unwrap(), b"foreign");
    }

    #[test]
    fn media_open_rejects_missing_birth_time_before_creating_staging() {
        let fixture = Fixture::new();
        let settings = fixture.settings("delivery_routes = [2001]");
        let result = MediaStorage::open_with_identity(&settings, |_, metadata| {
            assert!(metadata.is_dir());
            Ok(FileIdentity {
                birth: None,
                ..btrfs_observation(metadata, 123)
            })
        });
        assert_eq!(result.err(), Some(MediaError::File));
        assert_eq!(
            fs::read_dir(fixture.0.join("recordings")).unwrap().count(),
            0
        );
        assert!(!fixture.0.join("spool").exists());
    }

    #[test]
    fn retirement_returns_unregistered_claims_for_cleanup_outside_the_owner() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let id = store.begin_spool(None).unwrap();
        let media = store.get(id, "writing").unwrap();
        let path = store.source_path(&media);
        let file = File::create(&path).unwrap();
        let claim = observe_identity(&file, &file.metadata().unwrap())
            .unwrap()
            .encode()
            .unwrap();
        store.pending_claims.insert(path.clone(), (file, claim));
        let storage = Mutex::new(store);
        let transition = storage
            .lock()
            .unwrap()
            .select_retirement_file(id, 1, true)
            .unwrap();
        let result = transition.run();
        let cleanup = storage
            .lock()
            .unwrap()
            .finish_maintenance_file(&transition, result)
            .unwrap();
        assert!(!path.exists());
        assert!(cleanup.claims[0].as_ref().unwrap().0.metadata().is_ok());
        assert!(storage.try_lock().unwrap().file_operation_active(id));
        cleanup.run().unwrap();
        drop(transition);
        assert!(!storage.try_lock().unwrap().file_operation_active(id));
    }

    #[test]
    fn media_spool_cap_recovers_after_interrupted_staging_retirement() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        store.spaces[0].lock().unwrap().available_override = Some(512 * 1024 * 1024);
        let first = store.begin_spool(None).unwrap();
        let second = store.begin_spool(None).unwrap();
        let step = 64 * 1024 * 1024;
        store.grow(first, step, 0).unwrap();
        store.grow(first, step, 0).unwrap();
        assert_eq!(store.grow(second, 1, 0).err(), Some(MediaError::Pressure));
        let path = fixture
            .0
            .join("spool")
            .join(format!("media-{}.stage", first.0));
        let saved = path.with_extension("saved");
        fs::rename(&path, &saved).unwrap();
        fs::write(&path, b"foreign replacement").unwrap();
        store
            .storage
            .db
            .execute(
                "UPDATE media SET phase = 'deleting' WHERE id = ?",
                [first.0],
            )
            .unwrap();
        drop(store);

        let mut store = fixture.open();
        assert_eq!(store.writers_after(None).unwrap(), [second]);
        assert_eq!(fs::read(path).unwrap(), b"foreign replacement");
        assert!(saved.exists());
        assert_eq!(store.grow(second, 1, 0).unwrap().source.limit(), 1);
    }

    #[test]
    fn media_install_never_replaces_a_name_created_after_intent() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (part, id) = archive(&mut store);
        let mut grant = store.grow(id, 1, 5).unwrap();
        grant.output.as_mut().unwrap().write_all(b"owned").unwrap();
        drop(grant);
        store.fail_preview(part.incident).unwrap();
        store.prepare_publication(id, 4, &[ROUTE]).unwrap();
        let ready = fixture.0.join("recordings").join(part.archive_name());
        fs::write(&ready, b"foreign").unwrap();
        assert_eq!(store.publish(id, 5, &[]), Err(MediaError::File));
        assert_eq!(fs::read(&ready).unwrap(), b"foreign");
        assert!(store.jobs_after_at(id, None, 1, false).unwrap().is_empty());
        assert_eq!(store.retire_at(id, 1), Err(MediaError::Unavailable));

        let unrelated = store.begin_spool(None).unwrap();
        store.grow(unrelated, 2, 0).unwrap();
        let later = store.begin_spool(None).unwrap();
        let mut preview = store.grow(later, 2, 0).unwrap();
        preview.source.write_all(b"ok").unwrap();
        drop(preview);
        store.prepare_publication(later, 6, &[ROUTE]).unwrap();
        drop(store);

        let mut store = fixture.open();
        assert_eq!(
            store.recovery_failures(),
            [RecoveryFailure {
                media: id,
                error: MediaError::File,
                transition: RecoveryTransition::Publication,
            }]
        );
        assert_eq!(fs::read(&ready).unwrap(), b"foreign");
        assert_eq!(store.grow(unrelated, 0, 0).unwrap().source.limit(), 2);
        let jobs = store.jobs_after_at(later, None, 6, false).unwrap();
        let [(job, ROUTE)] = jobs.as_slice() else {
            panic!("expected the recovered preview job");
        };
        let mut bytes = Vec::new();
        store
            .lease_at(*job, 6)
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"ok");
        assert!(store.jobs_after_at(id, None, 1, false).unwrap().is_empty());
        assert_eq!(store.retire_at(id, 1), Err(MediaError::Unavailable));

        fs::remove_file(&ready).unwrap();
        let storage = Mutex::new(store);
        MediaProducer::new(&storage).publish(id, 5, &[]).unwrap();
        let store = storage.into_inner().unwrap();
        assert_eq!(store.recovery_failures().len(), 0);
        assert_eq!(fs::read(ready).unwrap(), b"owned");
        assert_eq!(store.jobs_after_at(id, None, 5, false).unwrap()[0].1, ROUTE);
    }
}
