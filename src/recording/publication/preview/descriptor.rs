//! Trigger-window preparation over already admitted storage grants.

use std::{
    fs::File,
    io::{self, BufReader, Read, Seek, SeekFrom},
    ops::Range,
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

use super::{
    super::{JournalPrefix, MAX_LINE, PublicationError, SECOND, StageLossReason},
    FRAGMENTS, PREVIEW_AUDIO_WORK_BYTES,
    encode::{DECODE_LIMIT, PCM_LIMIT, PROBE_LIMIT, Work},
    workspace::{JobControl, alias, unnamed},
};
use crate::{config::PREVIEW_SECONDS, orchestrator::SessionId, storage::EventPart};

pub use super::{PreviewFailure, encode::PrepareError};

const MAX_SOURCE_BYTES: u64 = 32 * 1024 * 1024 * (PREVIEW_SECONDS as u64 + 2);
pub(crate) const MAX_JOURNAL_BYTES: u64 = MAX_LINE * (2 * FRAGMENTS as u64 + 1);

/// Preview identity and capture clock, together with the admitted byte ceilings.
/// The storage owner binds this request to a grant before handing it to the engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request {
    pub part: EventPart,
    pub epoch: SessionId,
    pub trigger_ns: i64,
    pub end_ns: i64,
    pub source_bytes: u64,
    pub journal_bytes: u64,
    pub output_bytes: u64,
}

impl Request {
    pub fn validate(self) -> Result<(), PrepareError> {
        if self.trigger_ns < 0
            || self.end_ns.checked_sub(self.trigger_ns) != Some(i64::from(PREVIEW_SECONDS) * SECOND)
            || self.end_ns >= i64::MAX / 2
            || !(1..=MAX_SOURCE_BYTES).contains(&self.source_bytes)
            || !(1..=MAX_JOURNAL_BYTES).contains(&self.journal_bytes)
            || !(1..=MAX_SOURCE_BYTES).contains(&self.output_bytes)
        {
            return Err(PublicationError::InvalidReservation.into());
        }
        Ok(())
    }

    /// Bytes to reserve in addition to the source, journal and final output.
    /// The transient peak includes one generation of output rewrite headroom.
    pub fn transient_charge(self, spool: &File) -> Result<u64, PrepareError> {
        self.validate()?;
        if !spool.metadata()?.is_dir() {
            return Err(PublicationError::InvalidReservation.into());
        }
        let unit = workspace_unit(spool)?;
        transient_charge(self.source_bytes, self.output_bytes, unit)
    }
}

pub(crate) fn workspace_unit(spool: &File) -> Result<u64, PrepareError> {
    let mut info = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: this borrows the live fd and initializes info on success.
    unsafe {
        if libc::fstatvfs(spool.as_raw_fd(), info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error().into());
        }
        let info = info.assume_init();
        Ok(info.f_frsize.max(info.f_bsize))
    }
}

pub(crate) fn transient_charge(source: u64, output: u64, unit: u64) -> Result<u64, PrepareError> {
    let calculate = || {
        // Fragment size alone can be smaller than a filesystem block.
        let round = |bytes: u64| bytes.div_ceil(unit).checked_mul(unit);
        if unit == 0 {
            return None;
        }
        let remux = round(source)?;
        // Each of the two AAC files rounds independently. Their combined
        // ceiling includes the decoder's one-byte overflow allowance.
        let audio = round(PREVIEW_AUDIO_WORK_BYTES)?.checked_add(unit)?;
        let assemble = remux.checked_add(audio)?;
        let encode = remux
            .checked_add(round(PCM_LIMIT)?)?
            .checked_add(round(output)?)?;
        // Both decode outputs can individually reach the child limit.
        let verify = round(DECODE_LIMIT)?.checked_mul(2)?;
        Some(assemble.max(encode).max(verify).max(round(PROBE_LIMIT)?))
    };
    calculate().ok_or(PrepareError::Failed(PreviewFailure::PreparationLimit))
}

/// A file identity registered by the owner at admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    pub device: u64,
    pub inode: u64,
}

impl Identity {
    pub fn of(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        })
    }
}

/// A checked prefix on the source file and the range of intent/commit records
/// on the journal. A seal comes from the same checked owner state.
#[derive(Debug)]
pub struct Prefix {
    pub source_len: u64,
    pub journal_records: Range<u64>,
    pub seal: Option<Seal>,
}

/// Checked completion state from the staging owner.
#[derive(Clone, Copy, Debug)]
pub struct Seal {
    pub end_ns: i64,
    pub loss: Option<StageLossReason>,
}

pub struct ReadClaim {
    pub file: File,
    pub identity: Identity,
}

pub struct WriteClaim {
    pub file: File,
    pub identity: Identity,
}

/// The owner retains admission and exclusive custody for the entire call.
/// Lend close-on-exec descriptors. The source and journal are immutable
/// during preparation. Transfer the sole write handle to an empty output. The owner
/// lock is an already locked open file description, held without LOCK_UN.
/// On failure, a partially written output must be retired or reset by its owner.
pub struct Grant<'a> {
    pub request: Request,
    pub spool: &'a File,
    pub owner_lock: &'a File,
    pub source: ReadClaim,
    pub journal: ReadClaim,
    pub output: WriteClaim,
    pub prefix: Prefix,
    pub transient_bytes: u64,
}

/// Exact independently decoded output. Reads are bounded to the verified length.
#[derive(Debug)]
pub struct PreparedPreview {
    pub(super) file: File,
    pub(super) bytes: u64,
    pub identity: Identity,
    pub selected_ns: Range<i64>,
    pub(crate) crop: Option<crate::diagnostics::PreviewCrop>,
    pub audio: bool,
}

impl PreparedPreview {
    pub fn len(&self) -> u64 {
        self.bytes
    }

    pub fn is_empty(&self) -> bool {
        self.bytes == 0
    }

    pub fn reader(&self) -> io::Result<impl Read + use<>> {
        let file = File::open(alias(&self.file))?;
        if file.metadata()?.len() != self.bytes || Identity::of(&file)? != self.identity {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(file.take(self.bytes))
    }
}

fn check_claim(
    file: &File,
    identity: Identity,
    device: u64,
    ceiling: u64,
    writable: bool,
) -> Result<u64, PrepareError> {
    let meta = file.metadata()?;
    // SAFETY: fcntl only reads flags on a live descriptor.
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error().into());
    }
    let access = flags & libc::O_ACCMODE;
    if !meta.is_file()
        || (meta.dev(), meta.ino()) != (identity.device, identity.inode)
        || identity.device != device
        || flags & (libc::O_PATH | libc::O_APPEND) != 0
        || (writable && (!matches!(access, libc::O_WRONLY | libc::O_RDWR) || meta.len() != 0))
        || (!writable && access != libc::O_RDONLY)
    {
        return Err(PublicationError::Conflict.into());
    }
    if meta.len() > ceiling {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    Ok(meta.len())
}

fn check_cloexec(file: &File) -> Result<(), PrepareError> {
    // SAFETY: fcntl only reads flags on a live descriptor.
    let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) };
    if flags < 0 {
        return Err(io::Error::last_os_error().into());
    }
    if flags & libc::FD_CLOEXEC == 0 {
        return Err(PublicationError::InvalidReservation.into());
    }
    Ok(())
}

/// Replay the checked fragment prefix and prepare one preview. The deadline
/// can shorten the engine's maximum runtime. Cancellation kills and reaps any
/// active writer before the grant can return to its owner.
pub fn prepare(
    request: Request,
    grant: Grant<'_>,
    deadline: Instant,
    cancel: &AtomicBool,
) -> Result<PreparedPreview, PrepareError> {
    prepare_with_cancellation(request, grant, deadline, &|| cancel.load(Ordering::Acquire))
}

pub(crate) fn prepare_with_cancellation(
    request: Request,
    grant: Grant<'_>,
    deadline: Instant,
    cancel: &dyn Fn() -> bool,
) -> Result<PreparedPreview, PrepareError> {
    request.validate()?;
    let control = JobControl::new(deadline, cancel);
    control.check()?;
    let spool_meta = grant.spool.metadata()?;
    if request != grant.request {
        return Err(PublicationError::InvalidReservation.into());
    }
    if grant.transient_bytes < request.transient_charge(grant.spool)? {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    for file in [
        grant.spool,
        grant.owner_lock,
        &grant.source.file,
        &grant.journal.file,
        &grant.output.file,
    ] {
        check_cloexec(file)?;
    }
    let device = spool_meta.dev();
    let owner = Identity::of(grant.owner_lock)?;
    let identities = [
        grant.source.identity,
        grant.journal.identity,
        grant.output.identity,
        owner,
    ];
    if identities
        .iter()
        .enumerate()
        .any(|(i, id)| identities[..i].contains(id))
    {
        return Err(PublicationError::Conflict.into());
    }
    let source_len = check_claim(
        &grant.source.file,
        grant.source.identity,
        device,
        request.source_bytes,
        false,
    )?;
    let journal_len = check_claim(
        &grant.journal.file,
        grant.journal.identity,
        device,
        request.journal_bytes,
        false,
    )?;
    check_claim(
        &grant.output.file,
        grant.output.identity,
        device,
        request.output_bytes,
        true,
    )?;
    let Prefix {
        source_len: checked_len,
        journal_records,
        seal,
    } = grant.prefix;
    if checked_len > source_len
        || journal_records.start > journal_records.end
        || journal_records.end > journal_len
        || seal.is_some_and(|seal| !(request.trigger_ns..=request.end_ns).contains(&seal.end_ns))
    {
        return Err(PublicationError::InvalidJournal.into());
    }

    // Check anonymous scratch and proc-fd access before touching the output.
    {
        let scratch = unnamed(grant.spool).map_err(|error| match error.raw_os_error() {
            Some(libc::EOPNOTSUPP | libc::ENOSYS) => {
                PrepareError::Failed(PreviewFailure::PreparationLimit)
            }
            _ => error.into(),
        })?;
        File::open(alias(&scratch)).map_err(|error| match error.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied => {
                PrepareError::Failed(PreviewFailure::PreparationLimit)
            }
            _ => error.into(),
        })?;
    }
    // Give replay independent offsets even when the owner has read duplicates.
    let source = File::open(alias(&grant.source.file))?;
    let fragments = read_fragments(&grant.journal.file, journal_records, checked_len)?;
    if matches!(
        seal.and_then(|seal| seal.loss),
        Some(StageLossReason::QueueFull | StageLossReason::ReservationFull)
    ) {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    Work::new(grant.spool, grant.owner_lock, control).prepare(
        &fragments,
        source,
        request.trigger_ns..seal.map_or(request.end_ns, |seal| seal.end_ns),
        (request.source_bytes, request.output_bytes),
        grant.output.file,
    )
}

fn read_fragments(
    journal: &File,
    records: Range<u64>,
    source_len: u64,
) -> Result<Vec<super::super::Fragment>, PrepareError> {
    let mut journal = File::open(alias(journal))?;
    journal.seek(SeekFrom::Start(records.start))?;
    let mut prefix = JournalPrefix::read(
        BufReader::new(journal.take(records.end - records.start)),
        source_len,
        FRAGMENTS,
    )?;
    prefix
        .fragments
        .sort_by_key(|fragment| (fragment.start, fragment.offset));
    Ok(prefix.fragments)
}

/// Verify the selector can cover the submitted window from this journal prefix.
pub(crate) fn check_coverage(
    request: Request,
    journal: &File,
    records: Range<u64>,
    source_len: u64,
    end_ns: i64,
    interrupted: bool,
) -> Result<(), PrepareError> {
    use super::super::mp4::PreviewVideo;
    let fragments = read_fragments(journal, records, source_len)?;
    let end_us = request.trigger_ns + (end_ns - request.trigger_ns) / 1_000 * 1_000;
    let video = PreviewVideo::select(&fragments, &(request.trigger_ns..end_us))
        .ok_or(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))?;
    let end = video.source.end_ns.min(end_us);
    if video.first_ns >= end {
        return Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix));
    }
    if !interrupted && end < end_us {
        return Err(PrepareError::Failed(PreviewFailure::IncompleteWindow));
    }
    Ok(())
}
