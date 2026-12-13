//! Offline preparation of leased MP4 media for hosted video delivery.

use std::{
    fmt,
    fs::File,
    io::{self, Read, SeekFrom},
    ops::Range,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::{
            fs::{FileExt, MetadataExt},
            process::CommandExt,
        },
    },
    process::{Child, Command, Stdio},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};

use crate::{
    config::{HOSTED_VIDEO_LIMIT_BYTES, MAX_RECORDING_SECONDS, Settings},
    delivery::{
        Operation, PartDescription, PartRequest, PayloadError, PayloadIo, PreparedPart, SourceKind,
        SourceReader, SourceSpan,
    },
    recording::mp4,
    storage::{
        FileVersion, MediaError, TransferCharge, TransferLane, TransferPlacement,
        TransferReservation, TransferSpool,
    },
};

const SOURCE_LIMIT_US: i64 = MAX_RECORDING_SECONDS as i64 * 1_000_000;
const POLL: Duration = Duration::from_millis(5);
const CLOCK_TOLERANCE_US: i64 = 2;
const QUALITY: [&str; 5] = ["23", "30", "37", "44", "51"];

/// A regular, immutable file held by the caller's authorized media lease.
/// The caller verifies access and keeps the storage lease alive for the
/// lifetime of this borrow and any resulting payload.
pub struct AuthorizedSource<'a> {
    file: &'a File,
    byte_len: Option<u64>,
    recorder_archive: Option<FileVersion>,
}

impl<'a> AuthorizedSource<'a> {
    fn check_version(&self, file: &File) -> Result<(), TransferError> {
        check_source_version(file, self.recorder_archive).map_err(|_| TransferError::SourceFile)
    }

    pub fn from_caller_lease(file: &'a File) -> Self {
        Self {
            file,
            byte_len: None,
            recorder_archive: None,
        }
    }
}

fn check_source_version(file: &File, version: Option<FileVersion>) -> io::Result<()> {
    if let Some(expected) = version
        && FileVersion::read(file)? != expected
    {
        return Err(io::Error::other("recorder source changed"));
    }
    Ok(())
}

/// A caller-reserved, service-owned directory and its available spool budget.
/// The directory must be private (mode 0700 or equivalent), and its filesystem
/// must support Linux unnamed temporary files. One preparation uses it at a time.
pub struct Workspace {
    directory: File,
    bytes: u64,
    files: u32,
    expires_at: Instant,
    cancellation: Cancellation,
    charge: Option<TransferCharge>,
}

impl Workspace {
    pub fn new(
        directory: File,
        bytes: u64,
        files: u32,
        expires_at: Instant,
        cancellation: Cancellation,
    ) -> Self {
        Self {
            directory,
            bytes,
            files,
            expires_at,
            cancellation,
            charge: None,
        }
    }

    pub(crate) fn byte_limit(&self) -> u64 {
        self.bytes
    }

    pub(crate) fn reserved(
        directory: File,
        bytes: u64,
        expires_at: Instant,
        cancellation: Cancellation,
        charge: TransferCharge,
    ) -> Self {
        Self {
            charge: Some(charge),
            ..Self::new(directory, bytes, 1, expires_at, cancellation)
        }
    }
}

#[derive(Clone, Default)]
pub struct Cancellation(Arc<CancelState>);

#[derive(Default)]
struct CancelState {
    cancelled: Mutex<bool>,
    wake: Condvar,
}

impl Cancellation {
    pub fn cancel(&self) {
        *self.0.cancelled.lock().unwrap() = true;
        self.0.wake.notify_all();
    }

    fn check(&self, expires_at: Instant) -> Result<(), TransferError> {
        if *self.0.cancelled.lock().unwrap() {
            Err(TransferError::Cancelled)
        } else if Instant::now() >= expires_at {
            Err(TransferError::Expired)
        } else {
            Ok(())
        }
    }
}

/// Stable caller-assigned media/job identity paired with playback ordinal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PartId {
    pub job: u64,
    pub ordinal: u32,
}

/// Half-open presentation interval relative to the beginning of the source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceInterval {
    pub start: Duration,
    pub end: Duration,
}

/// Persist this before sending and reuse it until delivery is confirmed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Part {
    pub id: PartId,
    pub interval: SourceInterval,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveResume {
    Start,
    Unconfirmed(Part),
    Confirmed(Part),
    /// Continue building a manifest after a description has been persisted.
    Described(Part),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Request {
    Archive {
        job: u64,
        resume: ArchiveResume,
    },
    /// The prepared source is the entire requested preview or manual window.
    Clip {
        job: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Audio {
    Aac,
    VideoOnly,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PayloadKind {
    Original,
    StreamCopy,
    Reencoded,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PayloadInfo {
    pub part: Part,
    /// End of the source on the same presentation timeline as the part.
    pub source_end: Duration,
    pub bytes: u64,
    pub audio: Audio,
    pub kind: PayloadKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Progress {
    Inspecting,
    Preparing { id: PartId, kind: PayloadKind },
    OutputLimit { id: PartId },
    Ready(PayloadInfo),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransferError {
    SourceFile,
    MalformedMedia,
    UnsupportedMedia,
    InvalidPart,
    Workspace,
    WorkspaceLimit,
    ToolUnavailable,
    ToolIo,
    PartDoesNotFit,
    RecordedIntervalDoesNotFit,
    WindowDoesNotFit,
    Cancelled,
    Expired,
    TimedOut,
}

impl fmt::Display for TransferError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{self:?}")
    }
}

impl std::error::Error for TransferError {}

/// Prepare the scheduler's requested part from its verified source claim.
/// The scheduler keeps the source lease until the owning payload is closed.
pub fn prepare_delivery(
    source: SourceReader<'_>,
    request: PartRequest,
    video_max_bytes: u64,
    spool: &TransferSpool,
) -> Result<PreparedPart<DeliveryPayload>, PayloadError> {
    let lane = match source.kind() {
        SourceKind::Preview => TransferLane::Preview,
        SourceKind::Archive => TransferLane::Archive,
    };
    let operation = source.operation().ok_or(PayloadError::Deadline)?;
    operation.check().map_err(|_| PayloadError::Deadline)?;
    let ceiling = video_max_bytes.min(HOSTED_VIDEO_LIMIT_BYTES);
    if ceiling.checked_sub(1) != Some(spool.payload_budget()) {
        return Err(PayloadError::Admission);
    }
    let workspace = spool
        .reserve(lane, operation.deadline(), Cancellation::default())
        .map_err(|error| match error {
            MediaError::Pressure => PayloadError::Admission,
            _ => PayloadError::Io,
        })?;
    let mut part = prepare_hosted(
        source,
        request,
        ceiling,
        &workspace,
        SourceUse::AllowOriginal,
    )?;
    part.payload.open._charge = workspace.charge;
    Ok(part)
}

pub(crate) fn prepare_reserved_delivery(
    source: SourceReader<'_>,
    request: PartRequest,
    video_max_bytes: u64,
    reservation: &TransferReservation,
) -> Result<PreparedPart<DeliveryPayload>, PayloadError> {
    let ceiling = video_max_bytes.min(HOSTED_VIDEO_LIMIT_BYTES);
    let workspace = reservation.workspace().ok_or(PayloadError::Admission)?;
    if ceiling.checked_sub(1) != Some(workspace.byte_limit()) {
        return Err(PayloadError::Admission);
    }
    let expected = match request {
        PartRequest::Regenerate { expected, .. } => Some(expected),
        PartRequest::Describe { .. } => None,
    };
    prepare_hosted(
        source,
        request,
        ceiling,
        workspace,
        SourceUse::Materialize(expected),
    )
}

fn delivery_request(
    source: &SourceReader<'_>,
    request: PartRequest,
) -> Result<Request, PayloadError> {
    let id = source.job();
    let job = u64::try_from(id.number()).map_err(|_| PayloadError::Changed)?;
    let request = match source.kind() {
        SourceKind::Preview => {
            match request {
                PartRequest::Describe {
                    ordinal: 0,
                    previous: None,
                } => {}
                PartRequest::Regenerate { part, .. } if part.job == id && part.ordinal == 0 => {}
                _ => return Err(PayloadError::Changed),
            }
            Request::Clip { job }
        }
        SourceKind::Archive => {
            let part = |ordinal, span: SourceSpan| {
                Ok(Part {
                    id: PartId {
                        job,
                        ordinal: u32::try_from(ordinal).map_err(|_| PayloadError::Changed)?,
                    },
                    interval: SourceInterval {
                        start: Duration::from_micros(span.start),
                        end: Duration::from_micros(span.end),
                    },
                })
            };
            let resume = match request {
                PartRequest::Describe {
                    ordinal: 0,
                    previous: None,
                } => ArchiveResume::Start,
                PartRequest::Describe {
                    ordinal,
                    previous: Some(previous),
                } if ordinal > 0 => ArchiveResume::Described(part(ordinal - 1, previous)?),
                PartRequest::Regenerate {
                    part: target,
                    expected,
                } if target.job == id => {
                    ArchiveResume::Unconfirmed(part(target.ordinal, expected.source)?)
                }
                _ => return Err(PayloadError::Changed),
            };
            Request::Archive { job, resume }
        }
    };
    Ok(request)
}

pub(crate) fn direct_delivery(
    source: SourceReader<'_>,
    request: PartRequest,
    video_max_bytes: u64,
) -> Option<PreparedPart<DeliveryPayload>> {
    let ceiling = video_max_bytes.min(HOSTED_VIDEO_LIMIT_BYTES);
    if source.byte_len() >= ceiling {
        return None;
    }
    let control = Control::Delivery(source.operation()?);
    control.check().ok()?;
    let file = reopen(source.file()?).ok()?;
    let version = source.recorder_archive();
    check_source_version(&file, version).ok()?;
    let media = probe(&file, None, &control).ok()?;
    if !media.deliverable(source.byte_len(), ceiling) {
        return None;
    }
    let request = delivery_request(&source, request).ok()?;
    let selection = select(&media, request, source.byte_len(), source.byte_len()).ok()??;
    if selection.span != media.span {
        return None;
    }
    let info = media.info(
        selection.id,
        selection.span,
        source.byte_len(),
        PayloadKind::Original,
    );
    check_source_version(&file, version).ok()?;
    Some(delivery_part(
        OpenPayload {
            candidate: Candidate {
                file,
                placement: None,
            },
            _directory: None,
            _charge: None,
        },
        info,
        version,
    ))
}

fn prepare_hosted(
    source: SourceReader<'_>,
    request: PartRequest,
    ceiling: u64,
    workspace: &Workspace,
    source_use: SourceUse,
) -> Result<PreparedPart<DeliveryPayload>, PayloadError> {
    let operation = source.operation().ok_or(PayloadError::Deadline)?;
    let request = delivery_request(&source, request)?;
    let verified = AuthorizedSource {
        file: source.file().ok_or(PayloadError::Io)?,
        byte_len: Some(source.byte_len()),
        recorder_archive: source.recorder_archive(),
    };
    let (open, info) = prepare_open(
        &verified,
        workspace,
        request,
        ceiling,
        &Control::Delivery(operation),
        source_use,
        &mut |_| {},
    )
    .map_err(|error| match error {
        TransferError::Cancelled | TransferError::TimedOut | TransferError::Expired => {
            PayloadError::Deadline
        }
        TransferError::InvalidPart => PayloadError::Changed,
        TransferError::WorkspaceLimit => PayloadError::Admission,
        TransferError::PartDoesNotFit
        | TransferError::RecordedIntervalDoesNotFit
        | TransferError::WindowDoesNotFit => PayloadError::Size,
        _ => PayloadError::Io,
    })?
    .ok_or(PayloadError::Changed)?;
    Ok(delivery_part(open, info, verified.recorder_archive))
}

fn delivery_part(
    open: OpenPayload,
    info: PayloadInfo,
    version: Option<FileVersion>,
) -> PreparedPart<DeliveryPayload> {
    let interval = info.part.interval;
    PreparedPart {
        source: SourceSpan {
            start: interval.start.as_micros() as u64,
            end: interval.end.as_micros() as u64,
        },
        last: interval.end == info.source_end,
        payload: DeliveryPayload {
            open,
            info,
            version: version.filter(|_| info.kind == PayloadKind::Original),
            offset: 0,
        },
    }
}

/// Prepares at most one payload. None means the caller confirmed the final
/// archive interval. Release the payload before asking for the next part.
pub fn prepare<'a>(
    settings: &Settings,
    source: AuthorizedSource<'a>,
    workspace: Workspace,
    request: Request,
    mut progress: impl FnMut(Progress),
) -> Result<Option<Payload<'a>>, TransferError> {
    let cancellation = workspace.cancellation.clone();
    let expiry = workspace.expires_at;
    let control = Control::Standalone {
        cancellation: &cancellation,
        expiry,
        timeout: Instant::now()
            + Duration::from_secs(settings.delivery().attempt_timeout_seconds.into()),
    };
    let ceiling = settings
        .delivery()
        .video_max_bytes
        .min(HOSTED_VIDEO_LIMIT_BYTES);
    let Some((mut open, info)) = prepare_open(
        &source,
        &workspace,
        request,
        ceiling,
        &control,
        SourceUse::AllowOriginal,
        &mut progress,
    )?
    else {
        return Ok(None);
    };
    open._charge = workspace.charge;
    let payload = Payload::new(open, info, source, cancellation.clone(), expiry)?;
    progress(Progress::Ready(info));
    control.check()?;
    Ok(Some(payload))
}

enum SourceUse {
    AllowOriginal,
    // Any original that matches the exact send contract was handled by direct admission.
    Materialize(Option<PartDescription>),
}

fn prepare_open(
    source: &AuthorizedSource<'_>,
    workspace: &Workspace,
    request: Request,
    ceiling: u64,
    control: &Control<'_>,
    source_use: SourceUse,
    progress: &mut dyn FnMut(Progress),
) -> Result<Option<(OpenPayload, PayloadInfo)>, TransferError> {
    control.check()?;
    let directory = lock_workspace(&workspace.directory)?;
    let metadata = source
        .file
        .metadata()
        .map_err(|_| TransferError::SourceFile)?;
    // SAFETY: F_GETFL only inspects the open descriptor.
    let flags = unsafe { libc::fcntl(source.file.as_raw_fd(), libc::F_GETFL) };
    if !metadata.is_file()
        || source.byte_len.is_some_and(|bytes| bytes != metadata.len())
        || flags == -1
        || flags & libc::O_PATH != 0
        || flags & libc::O_ACCMODE == libc::O_WRONLY
    {
        return Err(TransferError::SourceFile);
    }
    let source_file = reopen(source.file).map_err(|_| TransferError::SourceFile)?;
    control.check()?;

    source.check_version(&source_file)?;
    progress(Progress::Inspecting);
    let fragmented = match inspect_container(&source_file, control) {
        Ok(()) => false,
        Err(TransferError::MalformedMedia | TransferError::UnsupportedMedia)
            if source.recorder_archive.is_some() =>
        {
            control.check()?;
            inspect_recorder_archive(&source_file, metadata.len(), control)?;
            source.check_version(&source_file)?;
            true
        }
        Err(error) => return Err(error),
    };
    let media = probe_media(&source_file, Some(&directory), control)?;
    let can_borrow = !fragmented
        && matches!(source_use, SourceUse::AllowOriginal)
        && media.deliverable(metadata.len(), ceiling);
    let expected = match source_use {
        SourceUse::AllowOriginal => None,
        SourceUse::Materialize(expected) => expected,
    };
    let limit = workspace.bytes.min(ceiling - 1);
    let planning_limit = if can_borrow { metadata.len() } else { limit };
    let Some(selection) = select(&media, request, metadata.len(), planning_limit)? else {
        return Ok(None);
    };
    let Selection {
        id,
        span,
        flexible,
        failure,
    } = selection;
    let (candidate, info) = if span == media.span && can_borrow {
        (
            Candidate {
                file: source_file,
                placement: None,
            },
            media.info(id, span, metadata.len(), PayloadKind::Original),
        )
    } else {
        if workspace.files == 0 || limit == 0 {
            return Err(TransferError::WorkspaceLimit);
        }
        let mut work = Preparation {
            control,
            source: &source_file,
            media: &media,
            directory: &directory,
            charge: workspace.charge.as_ref(),
            limit,
            ceiling,
            id,
            output_limited: false,
            expected,
            progress,
        };
        match work.part(span, flexible)? {
            Some(part) => part,
            None if failure != TransferError::RecordedIntervalDoesNotFit
                && !media.compatible()
                && !work.output_limited =>
            {
                return Err(TransferError::UnsupportedMedia);
            }
            None => return Err(failure),
        }
    };
    control.check()?;
    source.check_version(source.file)?;
    Ok(Some((
        OpenPayload {
            candidate,
            _directory: Some(directory),
            _charge: None,
        },
        info,
    )))
}

fn reopen(file: &File) -> io::Result<File> {
    // Reopen the descriptor so child seeks and caller reads have separate cursors.
    File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))
}

fn lock_workspace(file: &File) -> Result<File, TransferError> {
    let metadata = file.metadata().map_err(|_| TransferError::Workspace)?;
    // SAFETY: geteuid has no arguments.
    if !metadata.is_dir()
        || metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o077 != 0
    {
        return Err(TransferError::Workspace);
    }
    let directory = reopen(file).map_err(|_| TransferError::Workspace)?;
    // SAFETY: flock operates on the owned descriptor.
    if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        return Err(TransferError::Workspace);
    }
    Ok(directory)
}

/// Holds exactly one opened payload. The workspace lock and any temporary
/// inode are released on cancellation, expiry, explicit release or drop.
pub struct Payload<'a> {
    info: PayloadInfo,
    state: Arc<LeaseState>,
    cancellation: Cancellation,
    expiry: Instant,
    monitor: Option<JoinHandle<()>>,
    _source: AuthorizedSource<'a>,
}

struct LeaseState {
    open: Mutex<Option<OpenPayload>>,
    released: AtomicBool,
}

struct OpenPayload {
    // Drop both descriptors before releasing the storage reservation.
    candidate: Candidate,
    _directory: Option<File>,
    _charge: Option<TransferCharge>,
}

/// An owned descriptor and reservation, read only within the selected length.
/// The scheduler supplies the same operation on every read and seek.
pub struct DeliveryPayload {
    open: OpenPayload,
    info: PayloadInfo,
    version: Option<FileVersion>,
    offset: u64,
}

impl DeliveryPayload {
    pub fn info(&self) -> PayloadInfo {
        self.info
    }
}

impl PayloadIo for DeliveryPayload {
    fn read(&mut self, buf: &mut [u8], operation: &Operation) -> io::Result<usize> {
        operation.check()?;
        check_source_version(&self.open.candidate.file, self.version)?;
        let len = (buf.len() as u64).min(self.info.bytes - self.offset) as usize;
        if len == 0 {
            return Ok(0);
        }
        let result = self
            .open
            .candidate
            .file
            .read_at(&mut buf[..len], self.offset);
        operation.check()?;
        check_source_version(&self.open.candidate.file, self.version)?;
        let count = result?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.offset += count as u64;
        Ok(count)
    }

    fn seek(&mut self, position: SeekFrom, operation: &Operation) -> io::Result<u64> {
        operation.check()?;
        check_source_version(&self.open.candidate.file, self.version)?;
        let offset = match position {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::Current(delta) => self.offset.checked_add_signed(delta),
            SeekFrom::End(delta) => self.info.bytes.checked_add_signed(delta),
        }
        .filter(|&offset| offset <= self.info.bytes)
        .ok_or(io::ErrorKind::InvalidInput)?;
        self.offset = offset;
        Ok(offset)
    }
}

struct Candidate {
    // Remove the allocation credit before closing the descriptor.
    placement: Option<TransferPlacement>,
    file: File,
}

impl<'a> Payload<'a> {
    fn new(
        open: OpenPayload,
        info: PayloadInfo,
        source: AuthorizedSource<'a>,
        cancellation: Cancellation,
        expiry: Instant,
    ) -> Result<Self, TransferError> {
        let state = Arc::new(LeaseState {
            open: Mutex::new(Some(open)),
            released: AtomicBool::new(false),
        });
        let monitor_state = Arc::clone(&state);
        let monitor_cancel = cancellation.clone();
        let monitor = thread::Builder::new()
            .name("transfer-expiry".into())
            .spawn(move || {
                let signal = &monitor_cancel.0;
                let mut cancelled = signal.cancelled.lock().unwrap();
                while !*cancelled && !monitor_state.released.load(Ordering::Acquire) {
                    let remaining = expiry.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    (cancelled, _) = signal.wake.wait_timeout(cancelled, remaining).unwrap();
                }
                drop(cancelled);
                monitor_state.open.lock().unwrap().take();
            })
            .map_err(|_| TransferError::ToolIo)?;
        Ok(Self {
            info,
            state,
            cancellation,
            expiry,
            monitor: Some(monitor),
            _source: source,
        })
    }

    pub fn info(&self) -> PayloadInfo {
        self.info
    }

    pub fn reader(&mut self) -> PayloadReader<'_> {
        PayloadReader {
            state: &self.state,
            cancellation: &self.cancellation,
            expiry: self.expiry,
            offset: 0,
        }
    }

    /// Closes the payload and releases the workspace before returning.
    pub fn release(self) {
        drop(self);
    }
}

impl Drop for Payload<'_> {
    fn drop(&mut self) {
        {
            let _signal = self.cancellation.0.cancelled.lock().unwrap();
            self.state.released.store(true, Ordering::Release);
            self.cancellation.0.wake.notify_all();
        }
        if let Some(monitor) = self.monitor.take() {
            let _ = monitor.join();
        }
    }
}

/// Streams bytes without revealing a path or exporting the underlying file.
pub struct PayloadReader<'a> {
    state: &'a LeaseState,
    cancellation: &'a Cancellation,
    expiry: Instant,
    offset: u64,
}

impl PayloadReader<'_> {
    /// Returns typed cancellation and expiry errors in addition to read failures.
    pub fn read_chunk(&mut self, buffer: &mut [u8]) -> Result<usize, TransferError> {
        self.read_with(|file, offset| file.read_at(buffer, offset))
    }

    fn read_with(
        &mut self,
        read: impl FnOnce(&File, u64) -> io::Result<usize>,
    ) -> Result<usize, TransferError> {
        self.cancellation.check(self.expiry)?;
        let open = self.state.open.lock().unwrap();
        self.cancellation.check(self.expiry)?;
        let file = &open.as_ref().ok_or(TransferError::ToolIo)?.candidate.file;
        let count = read(file, self.offset);
        self.cancellation.check(self.expiry)?;
        let count = count.map_err(|_| TransferError::ToolIo)?;
        self.offset += count as u64;
        Ok(count)
    }
}

impl Read for PayloadReader<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        // Interrupted invites std::io to retry forever after cancellation.
        self.read_chunk(buffer).map_err(io::Error::other)
    }
}

enum Control<'a> {
    Standalone {
        cancellation: &'a Cancellation,
        expiry: Instant,
        timeout: Instant,
    },
    Delivery(&'a Operation),
}

impl Control<'_> {
    fn check(&self) -> Result<(), TransferError> {
        match *self {
            Self::Standalone {
                cancellation,
                expiry,
                timeout,
            } => {
                cancellation.check(expiry)?;
                if Instant::now() >= timeout {
                    return Err(TransferError::TimedOut);
                }
            }
            Self::Delivery(operation) if operation.is_cancelled() => {
                return Err(TransferError::Cancelled);
            }
            Self::Delivery(_) => {}
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Span {
    start: i64,
    end: i64,
}

impl Span {
    fn length(self) -> i64 {
        self.end - self.start
    }

    fn intersection(self, other: Self) -> Option<Self> {
        let span = Self {
            start: self.start.max(other.start),
            end: self.end.min(other.end),
        };
        (span.start < span.end).then_some(span)
    }

    fn relative_to(self, origin: i64) -> Self {
        Self {
            start: self.start - origin,
            end: self.end - origin,
        }
    }

    fn as_source_interval(self, origin: i64) -> SourceInterval {
        let span = self.relative_to(origin);
        SourceInterval {
            start: Duration::from_micros(span.start as u64),
            end: Duration::from_micros(span.end as u64),
        }
    }
}

struct Stream {
    span: Span,
    compatible: bool,
}

struct VideoFrame {
    pts: i64,
    key: bool,
}

struct Media {
    span: Span,
    video: Stream,
    frames: Vec<VideoFrame>,
    audio: Option<AudioStream>,
}

struct AudioStream {
    stream: Stream,
    rate: u32,
    coverage: Vec<Span>,
}

impl AudioStream {
    fn sample_at(&self, micros: i64) -> i64 {
        let scaled = i128::from(micros) * i128::from(self.rate);
        ((scaled + scaled.signum() * 500_000) / 1_000_000) as i64
    }

    fn micros_at(&self, sample: i64) -> i64 {
        let rate = i128::from(self.rate);
        let scaled = i128::from(sample) * 1_000_000;
        ((scaled + scaled.signum() * (rate / 2)) / rate) as i64
    }

    fn record_frame(&mut self, frame: Span) -> Result<(), TransferError> {
        if let Some(last) = self.coverage.last_mut() {
            let gap = frame.start - last.end;
            if gap < -CLOCK_TOLERANCE_US || frame.end <= last.end {
                return Err(TransferError::MalformedMedia);
            }
            if gap <= CLOCK_TOLERANCE_US {
                last.end = frame.end;
                return Ok(());
            }
        }
        if self.coverage.len() == 4096 {
            return Err(TransferError::UnsupportedMedia);
        }
        self.coverage.push(frame);
        Ok(())
    }

    fn in_span(&self, span: Span) -> impl DoubleEndedIterator<Item = Span> + Clone + '_ {
        self.coverage
            .iter()
            .filter_map(move |audio| audio.intersection(span))
            .filter(|audio| self.sample_at(audio.start) < self.sample_at(audio.end))
    }
}

impl Media {
    fn deliverable(&self, bytes: u64, ceiling: u64) -> bool {
        bytes > 0 && bytes < ceiling && self.compatible()
    }

    fn compatible(&self) -> bool {
        self.video.compatible
            && self.frames[0].key
            && self
                .audio
                .as_ref()
                .is_none_or(|audio| audio.stream.compatible)
    }

    fn audio_in(&self, span: Span) -> impl DoubleEndedIterator<Item = Span> + Clone + '_ {
        self.audio.iter().flat_map(move |audio| audio.in_span(span))
    }

    fn info(&self, id: PartId, span: Span, bytes: u64, kind: PayloadKind) -> PayloadInfo {
        PayloadInfo {
            part: Part {
                id,
                interval: span.as_source_interval(self.span.start),
            },
            source_end: Duration::from_micros(self.span.length() as u64),
            bytes,
            audio: if self.audio_in(span).next().is_some() {
                Audio::Aac
            } else {
                Audio::VideoOnly
            },
            kind,
        }
    }

    fn is_boundary(&self, time: i64) -> bool {
        time == self.span.start
            || time == self.span.end
            || self
                .frames
                .binary_search_by_key(&time, |frame| frame.pts)
                .is_ok()
    }
}

struct Selection {
    id: PartId,
    span: Span,
    flexible: bool,
    failure: TransferError,
}

fn select(
    media: &Media,
    request: Request,
    bytes: u64,
    limit: u64,
) -> Result<Option<Selection>, TransferError> {
    let (job, resume) = match request {
        Request::Clip { job } => {
            return Ok(Some(Selection {
                id: PartId { job, ordinal: 0 },
                span: media.span,
                flexible: false,
                failure: TransferError::WindowDoesNotFit,
            }));
        }
        Request::Archive { job, resume } => (job, resume),
    };
    let mut id = PartId { job, ordinal: 0 };
    let mut start = media.span.start;
    if let ArchiveResume::Unconfirmed(part)
    | ArchiveResume::Confirmed(part)
    | ArchiveResume::Described(part) = resume
    {
        let invalid = TransferError::InvalidPart;
        let absolute = |value: Duration| {
            let micros = i64::try_from(value.as_micros()).map_err(|_| invalid)?;
            if !value.subsec_nanos().is_multiple_of(1000) || micros > media.span.length() {
                return Err(invalid);
            }
            Ok(media.span.start + micros)
        };
        let span = Span {
            start: absolute(part.interval.start)?,
            end: absolute(part.interval.end)?,
        };
        if part.id.job != job
            || span.length() <= 0
            || !media.is_boundary(span.start)
            || !media.is_boundary(span.end)
            || (part.id.ordinal == 0) != (span.start == media.span.start)
            || !media
                .frames
                .iter()
                .any(|frame| (span.start..span.end).contains(&frame.pts))
        {
            return Err(invalid);
        }
        if matches!(resume, ArchiveResume::Unconfirmed(_)) {
            return Ok(Some(Selection {
                id: part.id,
                span,
                flexible: false,
                failure: TransferError::RecordedIntervalDoesNotFit,
            }));
        }
        if span.end == media.span.end {
            return Ok(None);
        }
        id.ordinal = part.id.ordinal.checked_add(1).ok_or(invalid)?;
        start = span.end;
    }

    let mut end = media.span.end;
    if bytes > limit && limit > 0 {
        let estimate = (u128::from(limit) * media.span.length() as u128 / u128::from(bytes)) as i64;
        let target = start + estimate;
        if target < end {
            let first = media.frames.partition_point(|frame| frame.pts < start);
            let boundaries = &media.frames[first + 1..];
            end = boundaries
                .iter()
                .rev()
                .find(|frame| frame.pts <= target && frame.key)
                .or_else(|| boundaries.iter().rev().find(|frame| frame.pts <= target))
                .or_else(|| boundaries.first())
                .map_or(end, |frame| frame.pts);
        }
    }
    Ok(Some(Selection {
        id,
        span: Span { start, end },
        flexible: true,
        failure: TransferError::PartDoesNotFit,
    }))
}

struct Preparation<'a, 'b> {
    control: &'a Control<'a>,
    source: &'a File,
    media: &'a Media,
    directory: &'a File,
    charge: Option<&'a TransferCharge>,
    limit: u64,
    ceiling: u64,
    id: PartId,
    output_limited: bool,
    expected: Option<PartDescription>,
    progress: &'b mut dyn FnMut(Progress),
}

impl Preparation<'_, '_> {
    fn part(
        &mut self,
        mut span: Span,
        flexible: bool,
    ) -> Result<Option<(Candidate, PayloadInfo)>, TransferError> {
        for _ in 0..4 {
            let at_keyframe = self
                .media
                .frames
                .iter()
                .find(|frame| frame.pts >= span.start)
                .is_some_and(|frame| frame.key);
            // Seeking into AAC drops the preceding packet's decoder overlap,
            // even when the cut is on an AAC packet boundary. Only copy audio
            // from the original start, with its priming packets intact.
            let keeps_priming = (span.start == self.media.span.start && span.start == 0)
                || self.media.audio_in(span).next().is_none();
            if self.media.compatible()
                && at_keyframe
                && keeps_priming
                && let Some(part) = self.candidate(span, None)?
            {
                return Ok(Some(part));
            }
            for quality in QUALITY {
                if let Some(part) = self.candidate(span, Some(quality))? {
                    return Ok(Some(part));
                }
            }
            if !flexible {
                break;
            }
            let midpoint = span.start + span.length() / 2;
            let index = self
                .media
                .frames
                .partition_point(|frame| frame.pts <= midpoint);
            let Some(frame) = index
                .checked_sub(1)
                .and_then(|index| self.media.frames.get(index))
            else {
                break;
            };
            if frame.pts <= span.start
                || frame.pts >= span.end
                || frame.pts == self.media.frames[0].pts
            {
                break;
            }
            span.end = frame.pts;
        }
        Ok(None)
    }

    fn candidate(
        &mut self,
        span: Span,
        quality: Option<&str>,
    ) -> Result<Option<(Candidate, PayloadInfo)>, TransferError> {
        let kind = if quality.is_some() {
            PayloadKind::Reencoded
        } else {
            PayloadKind::StreamCopy
        };
        (self.progress)(Progress::Preparing { id: self.id, kind });
        self.control.check()?;
        let file = temporary_file(self.directory)?;
        let placement = self
            .charge
            .map(TransferCharge::track)
            .transpose()
            .map_err(|_| TransferError::Workspace)?;
        let output = Candidate { file, placement };
        let file = &output.file;
        let mut command = media_command("ffmpeg", self.source, Some(self.directory))?;
        command.args([
            "-nostdin",
            "-xerror",
            "-filter_threads",
            "1",
            "-copyts",
            "-i",
            "fd:",
        ]);
        let mut audio = self.media.audio_in(span);
        let audio = audio.next().map(|first| Span {
            start: first.start,
            end: audio.next_back().map_or(first.end, |last| last.end),
        });
        command.args(["-map", "0:v:0"]);
        if audio.is_some() {
            command.args(["-map", "0:a:0"]);
        }
        if let Some(quality) = quality {
            let video = format!(
                "settb=AVTB,trim=start_pts={}:end_pts={},setpts=PTS-({}),pad=ceil(iw/2)*2:ceil(ih/2)*2",
                span.start, span.end, span.start,
            );
            command.args([
                "-vf",
                &video,
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-preset",
                "veryfast",
                "-threads",
                "2",
                "-crf",
                quality,
                "-bf",
                "0",
                "-fps_mode",
                "passthrough",
                "-enc_time_base:v",
                "1/1000000",
            ]);
            if let Some((track, audio)) = self.media.audio.as_ref().zip(audio) {
                let rate = track.rate.to_string();
                // Work in sample ticks and set both compensation thresholds
                // below one sample even at the highest supported rate.
                let filter = format!(
                    "asettb=1/{rate},atrim=start_pts={}:end_pts={},asetpts=PTS-({}),aresample=first_pts=0:min_comp=0.000001:min_hard_comp=0.000001",
                    track.sample_at(audio.start),
                    track.sample_at(audio.end),
                    track.sample_at(span.start),
                );
                command.args(["-af", &filter, "-c:a", "aac", "-ar", &rate, "-b:a", "64k"]);
            }
        } else {
            if span.start != 0 {
                command.args(["-ss", &seconds(span.start)]);
            }
            command.args(["-t", &seconds(span.length()), "-c", "copy"]);
        }
        command.args([
            "-map_metadata",
            "-1",
            "-map_chapters",
            "-1",
            "-avoid_negative_ts",
            "disabled",
            "-movie_timescale",
            "1000000",
            "-video_track_timescale",
            "1000000",
            "-f",
            "mp4",
            "-fd",
            "1",
            "fd:",
        ]);
        command.stdout(file.try_clone().map_err(|_| TransferError::ToolIo)?);
        let limit = self
            .expected
            .map_or(self.limit, |part| self.limit.min(part.bytes));
        // SAFETY: the callback does only async-signal-safe work before exec.
        unsafe {
            command.pre_exec(move || {
                let limit = libc::rlimit {
                    rlim_cur: limit,
                    rlim_max: limit,
                };
                if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) != 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let written = run_tool(command, self.control, None, Some(&output))?;
        let metadata = file.metadata().map_err(|_| TransferError::ToolIo)?;
        if let Some(placement) = &output.placement {
            placement.observe(&metadata);
        }
        let bytes = metadata.len();
        if bytes > limit || (!written && bytes == limit) {
            self.output_limited = true;
            (self.progress)(Progress::OutputLimit { id: self.id });
            self.control.check()?;
            return Ok(None);
        }
        if !written || bytes == 0 || self.expected.is_some_and(|part| part.bytes != bytes) {
            return Ok(None);
        }
        let candidate = match probe(file, Some(self.directory), self.control) {
            Ok(candidate) => candidate,
            Err(TransferError::MalformedMedia | TransferError::UnsupportedMedia) => {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        if !candidate.deliverable(bytes, self.ceiling)
            || !candidate.matches(self.media, span, quality.is_some())
        {
            return Ok(None);
        }
        let info = self.media.info(self.id, span, bytes, kind);
        if let Some(expected) = self.expected {
            let interval = info.part.interval;
            let source = SourceSpan {
                start: interval.start.as_micros() as u64,
                end: interval.end.as_micros() as u64,
            };
            if expected.source != source
                || expected.last != (interval.end == info.source_end)
                || expected.sha256 != candidate_digest(file, bytes, self.control)?
            {
                return Ok(None);
            }
        }
        Ok(Some((output, info)))
    }
}

fn candidate_digest(
    file: &File,
    len: u64,
    control: &Control<'_>,
) -> Result<[u8; 32], TransferError> {
    let mut hash = Sha256::new();
    let mut buffer = [0; 16 * 1024];
    let mut offset = 0;
    while offset < len {
        control.check()?;
        let count = buffer.len().min((len - offset) as usize);
        file.read_exact_at(&mut buffer[..count], offset)
            .map_err(|_| TransferError::ToolIo)?;
        hash.update(&buffer[..count]);
        offset += count as u64;
    }
    Ok(hash.finalize().into())
}

fn seconds(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.abs();
    format!("{sign}{}.{:06}", micros / 1_000_000, micros % 1_000_000)
}

fn temporary_file(directory: &File) -> Result<File, TransferError> {
    // SAFETY: the descriptor names the locked private directory. O_EXCL
    // prevents the unnamed inode from being linked into the filesystem.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            c".".as_ptr(),
            libc::O_TMPFILE | libc::O_EXCL | libc::O_CLOEXEC | libc::O_RDWR,
            0o600,
        )
    };
    if fd < 0 {
        return Err(TransferError::Workspace);
    }
    // SAFETY: openat returned a new descriptor owned by this function.
    Ok(unsafe { File::from_raw_fd(fd) })
}

impl Media {
    fn matches(&self, source: &Self, span: Span, encoded: bool) -> bool {
        let Some(video) = source.video.span.intersection(span) else {
            return false;
        };
        if !same_span(
            self.video.span,
            video.relative_to(span.start),
            CLOCK_TOLERANCE_US,
        ) {
            return false;
        }
        let first = source
            .frames
            .partition_point(|frame| frame.pts < span.start);
        let end = source.frames.partition_point(|frame| frame.pts < span.end);
        let expected = &source.frames[first..end];
        if expected.len() != self.frames.len()
            || expected.iter().zip(&self.frames).any(|(original, output)| {
                (original.pts - span.start - output.pts).abs() > CLOCK_TOLERANCE_US
            })
        {
            return false;
        }
        let mut input = source.audio_in(span);
        let Some(first) = input.next() else {
            return self.audio.is_none();
        };
        let Some((input_track, output)) = source.audio.as_ref().zip(self.audio.as_ref()) else {
            return false;
        };
        if input_track.rate != output.rate {
            return false;
        }
        let origin = input_track.sample_at(span.start);
        let expected_sample = |micros| input_track.sample_at(micros) - origin;
        if encoded {
            let end = input.next_back().map_or(first.end, |last| last.end);
            return matches!(output.coverage.as_slice(), [actual]
                if output.sample_at(actual.start) == 0
                    && output.sample_at(actual.end) == expected_sample(end));
        }
        let input = std::iter::once(first).chain(input);
        let count = input.clone().count();
        output.coverage.len() == count
            && output.coverage.iter().zip(input).all(|(&actual, source)| {
                output.sample_at(actual.start) == expected_sample(source.start)
                    && output.sample_at(actual.end) == expected_sample(source.end)
            })
    }
}

fn same_span(actual: Span, expected: Span, tolerance: i64) -> bool {
    (actual.start - expected.start).abs() <= tolerance
        && (actual.end - expected.end).abs() <= tolerance
}

fn media_command(
    program: &str,
    input: &File,
    directory: Option<&File>,
) -> Result<Command, TransferError> {
    let mut command = Command::new(program);
    command.env_clear().env("LC_ALL", "C");
    command.args([
        "-hide_banner",
        "-v",
        "error",
        "-max_alloc",
        "134217728",
        "-max_streams",
        "2",
        "-max_pixels",
        "8294400",
        "-f",
        "mov",
        "-protocol_whitelist",
        "fd",
        "-fd",
        "0",
        "-enable_drefs",
        "0",
        "-use_absolute_path",
        "0",
        "-err_detect",
        "explode",
        "-threads",
        "2",
    ]);
    command.stdin(reopen(input).map_err(|_| TransferError::ToolIo)?);
    if let Some(directory) = directory {
        inherit_workspace_lock(&mut command, directory);
    }
    Ok(command)
}

fn inherit_workspace_lock(command: &mut Command, directory: &File) {
    let fd = directory.as_raw_fd();
    // SAFETY: fcntl is async-signal-safe and the caller keeps the locked
    // directory open through spawn. Only the child's descriptor flags change.
    unsafe {
        command.pre_exec(move || {
            if libc::fcntl(fd, libc::F_SETFD, 0) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

type ProbeLine<'a> = dyn FnMut(&str) -> Result<(), TransferError> + 'a;

fn run_tool(
    mut command: Command,
    control: &Control,
    mut line: Option<&mut ProbeLine<'_>>,
    output: Option<&Candidate>,
) -> Result<bool, TransferError> {
    control.check()?;
    command.stderr(Stdio::piped());
    if line.is_some() {
        command.stdout(Stdio::piped());
    }
    let mut child = Running(command.spawn().map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            TransferError::ToolUnavailable
        } else {
            TransferError::ToolIo
        }
    })?);
    let mut stdout = child.0.stdout.take();
    let mut stderr = child.0.stderr.take();
    for fd in stdout
        .iter()
        .map(AsRawFd::as_raw_fd)
        .chain(stderr.iter().map(AsRawFd::as_raw_fd))
    {
        // SAFETY: these are owned pipe ends exclusively read by this loop.
        if unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) } == -1 {
            return Err(TransferError::ToolIo);
        }
    }
    let mut buffer = [0; 8192];
    let mut pending = Vec::new();
    let mut diagnostics = false;
    let mut next_observation = Instant::now();
    loop {
        control.check()?;
        if let Some(output) = output
            && let Some(placement) = &output.placement
            && Instant::now() >= next_observation
        {
            if let Ok(metadata) = output.file.metadata() {
                placement.observe(&metadata);
            }
            next_observation = Instant::now() + Duration::from_millis(50);
        }
        let mut active = false;
        if let Some(pipe) = &mut stdout {
            match read_pipe(pipe, &mut buffer)? {
                Some(0) => stdout = None,
                Some(count) => {
                    active = true;
                    for piece in buffer[..count].split_inclusive(|&byte| byte == b'\n') {
                        if pending.len() + piece.len() > 16_384 {
                            return Err(TransferError::MalformedMedia);
                        }
                        pending.extend_from_slice(piece);
                        if piece.ends_with(b"\n") {
                            let text = std::str::from_utf8(&pending)
                                .map_err(|_| TransferError::MalformedMedia)?;
                            line.as_mut().unwrap()(text.trim_end_matches(['\r', '\n']))?;
                            pending.clear();
                        }
                    }
                }
                None => {}
            }
        }
        if let Some(pipe) = &mut stderr {
            match read_pipe(pipe, &mut buffer)? {
                Some(0) => stderr = None,
                Some(_) => {
                    // Drain without retaining potentially private diagnostics.
                    diagnostics = true;
                    active = true;
                }
                None => {}
            }
        }
        if stdout.is_none()
            && stderr.is_none()
            && let Some(status) = child.0.try_wait().map_err(|_| TransferError::ToolIo)?
        {
            control.check()?;
            return Ok(status.success() && !diagnostics && pending.is_empty());
        }
        if !active {
            thread::sleep(POLL);
        }
    }
}

fn read_pipe(pipe: &mut impl Read, buffer: &mut [u8]) -> Result<Option<usize>, TransferError> {
    match pipe.read(buffer) {
        Ok(count) => Ok(Some(count)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(None)
        }
        Err(_) => Err(TransferError::ToolIo),
    }
}

fn probe(file: &File, directory: Option<&File>, control: &Control) -> Result<Media, TransferError> {
    inspect_container(file, control)?;
    probe_media(file, directory, control)
}

fn probe_media(
    file: &File,
    directory: Option<&File>,
    control: &Control,
) -> Result<Media, TransferError> {
    let mut command = media_command("ffprobe", file, directory)?;
    command.args([
        "-show_entries",
        "stream=codec_name,codec_type,start_time,duration,sample_rate,channels,width,height:stream_disposition=attached_pic:format_tags=major_brand",
        "-of", "compact", "fd:",
    ]);
    let mut video = None;
    let mut audio = None;
    let mut mp4 = false;
    let success = run_tool(
        command,
        control,
        Some(&mut |line| {
            let field = |key| probe_field(line, key);
            if line.starts_with("format|") {
                mp4 = field("tag:major_brand").is_some_and(|brand| {
                    matches!(
                        brand,
                        "isom" | "mp41" | "mp42" | "avc1" | "M4V " | "dash" | "cmfc" | "cmfs"
                    ) || matches!(brand.as_bytes(), [b'i', b's', b'o', b'2'..=b'9'])
                });
            }
            if !line.starts_with("stream|") {
                return Ok(());
            }
            let codec = field("codec_name").ok_or(TransferError::UnsupportedMedia)?;
            let start = timestamp(field("start_time"))?;
            let length = timestamp(field("duration"))?;
            if !(1..=SOURCE_LIMIT_US).contains(&length) {
                return Err(TransferError::UnsupportedMedia);
            }
            let span = Span {
                start,
                end: start + length,
            };
            match field("codec_type") {
                Some("video")
                    if video.is_none() && field("disposition:attached_pic") == Some("0") =>
                {
                    let width = number(field("width"))?;
                    let height = number(field("height"))?;
                    if !(1..=4096).contains(&width)
                        || !(1..=4096).contains(&height)
                        || width * height > 3840 * 2160
                    {
                        return Err(TransferError::UnsupportedMedia);
                    }
                    video = Some(Stream {
                        span,
                        compatible: codec == "h264",
                    });
                }
                Some("audio") if audio.is_none() => {
                    let rate = number(field("sample_rate"))?;
                    let channels = number(field("channels"))?;
                    if !(8_000..=96_000).contains(&rate) || !(1..=8).contains(&channels) {
                        return Err(TransferError::UnsupportedMedia);
                    }
                    audio = Some(AudioStream {
                        stream: Stream {
                            span,
                            compatible: codec == "aac",
                        },
                        rate,
                        coverage: Vec::new(),
                    });
                }
                _ => return Err(TransferError::UnsupportedMedia),
            }
            Ok(())
        }),
        None,
    )?;
    if !success {
        return Err(TransferError::MalformedMedia);
    }
    let video = video
        .filter(|_| mp4)
        .ok_or(TransferError::UnsupportedMedia)?;
    let span = audio.as_ref().map_or(video.span, |audio| Span {
        start: video.span.start.min(audio.stream.span.start),
        end: video.span.end.max(audio.stream.span.end),
    });
    if span.length() > SOURCE_LIMIT_US {
        return Err(TransferError::UnsupportedMedia);
    }
    let frames = decode(file, directory, control, &video, audio.as_mut())?;
    Ok(Media {
        span,
        video,
        frames,
        audio,
    })
}

fn decode(
    file: &File,
    directory: Option<&File>,
    control: &Control,
    video: &Stream,
    mut audio: Option<&mut AudioStream>,
) -> Result<Vec<VideoFrame>, TransferError> {
    let mut command = media_command("ffprobe", file, directory)?;
    command.args([
        "-show_frames", "-show_entries",
        "frame=media_type,key_frame,best_effort_timestamp_time,pkt_duration_time,duration_time,nb_samples",
        "-of", "compact", "fd:",
    ]);
    let malformed = TransferError::MalformedMedia;
    let mut frames = Vec::<VideoFrame>::new();
    let mut video_end = None;
    let mut audio_frames = 0;
    let success = run_tool(
        command,
        control,
        Some(&mut |line| {
            if !line.starts_with("frame|") {
                return Ok(());
            }
            let field = |key| probe_field(line, key);
            let pts = timestamp(field("best_effort_timestamp_time"))?;
            match field("media_type") {
                Some("video") => {
                    video_end = record_video_frame(
                        &mut frames,
                        video.span,
                        video_end,
                        pts,
                        field("duration_time").or_else(|| field("pkt_duration_time")),
                        field("key_frame") == Some("1"),
                    )?;
                }
                Some("audio") => {
                    let audio = audio.as_deref_mut().ok_or(malformed)?;
                    audio_frames += 1;
                    if audio_frames > 3_600_000 {
                        return Err(TransferError::UnsupportedMedia);
                    }
                    let samples = i64::from(number(field("nb_samples"))?);
                    if samples == 0 || samples > i64::from(audio.rate) {
                        return Err(malformed);
                    }
                    let start = audio.sample_at(pts);
                    let decoded = Span {
                        start: audio.micros_at(start),
                        end: audio.micros_at(start + samples),
                    };
                    // Edit lists can hide priming and the final padded AAC samples.
                    if let Some(frame) = decoded.intersection(audio.stream.span) {
                        audio.record_frame(frame)?;
                    }
                }
                _ => return Err(malformed),
            }
            Ok(())
        }),
        None,
    )?;
    if !success
        || frames.is_empty()
        || audio.is_some_and(
            |audio| match (audio.coverage.first(), audio.coverage.last()) {
                (Some(first), Some(last)) => {
                    audio.sample_at(first.start) != audio.sample_at(audio.stream.span.start)
                        || audio.sample_at(last.end) != audio.sample_at(audio.stream.span.end)
                }
                _ => true,
            },
        )
    {
        return Err(malformed);
    }
    verify_video_end(file, control, video.span, video_end, || {
        raw_video_tail_matches(file, directory, control, video.span, &frames)
    })?;
    Ok(frames)
}

fn verify_video_end(
    file: &File,
    control: &Control,
    span: Span,
    decoded_end: Option<i64>,
    raw_tail_matches: impl FnOnce() -> Result<bool, TransferError>,
) -> Result<(), TransferError> {
    if decoded_end.is_some_and(|end| (end - span.end).abs() <= CLOCK_TOLERANCE_US) {
        return Ok(());
    }
    // FFprobe can shorten or omit the final duration after a leading edit.
    if span.start > 0
        && match decoded_end {
            Some(end) => (end - span.length()).abs() <= CLOCK_TOLERANCE_US,
            None => has_leading_video_edit(file, control)?,
        }
        && raw_tail_matches()?
    {
        return Ok(());
    }
    Err(TransferError::MalformedMedia)
}

fn has_leading_video_edit(file: &File, control: &Control) -> Result<bool, TransferError> {
    let len = file.metadata().map_err(|_| TransferError::ToolIo)?.len();
    let movie = find_box(file, 0..len, control, b"moov")?;
    let mut video_edit = None;
    visit_boxes(file, movie, control, |kind, track| {
        if &kind != b"trak" {
            return Ok(());
        }
        let media = find_box(file, track.clone(), control, b"mdia")?;
        let handler = find_box(file, media, control, b"hdlr")?;
        if handler.end - handler.start < 12 {
            return Err(TransferError::MalformedMedia);
        }
        let mut kind = [0; 4];
        file.read_exact_at(&mut kind, handler.start + 8)
            .map_err(|_| TransferError::MalformedMedia)?;
        if &kind == b"vide" {
            if video_edit.is_some() {
                return Err(TransferError::MalformedMedia);
            }
            let mut leading = None;
            visit_boxes(file, track, control, |kind, range| {
                if &kind == b"edts" {
                    if leading.is_some() {
                        return Err(TransferError::MalformedMedia);
                    }
                    let edit = find_box(file, range, control, b"elst")?;
                    leading = Some(leading_empty_edit(file, edit)?);
                }
                Ok(())
            })?;
            video_edit = Some(leading.unwrap_or(false));
        }
        Ok(())
    })?;
    Ok(video_edit.unwrap_or(false))
}

fn leading_empty_edit(file: &File, range: Range<u64>) -> Result<bool, TransferError> {
    let mut bytes = [0; 48];
    let len = range.end - range.start;
    if len != 32 && len != 48 {
        return Ok(false);
    }
    file.read_exact_at(&mut bytes[..len as usize], range.start)
        .map_err(|_| TransferError::MalformedMedia)?;
    let width = match (&bytes[..8], len) {
        ([0, 0, 0, 0, 0, 0, 0, 2], 32) => 4,
        ([1, 0, 0, 0, 0, 0, 0, 2], 48) => 8,
        _ => return Ok(false),
    };
    let (first, second) = bytes[8..len as usize].split_at(2 * width + 4);
    let unit_rate = [0, 1, 0, 0];
    Ok(first[..width].iter().any(|&byte| byte != 0)
        && first[width..2 * width].iter().all(|&byte| byte == 255)
        && first[2 * width..] == unit_rate
        && second[..width].iter().any(|&byte| byte != 0)
        && second[width] < 128
        && second[2 * width..] == unit_rate)
}

fn record_video_frame(
    frames: &mut Vec<VideoFrame>,
    span: Span,
    previous_end: Option<i64>,
    pts: i64,
    duration: Option<&str>,
    key: bool,
) -> Result<Option<i64>, TransferError> {
    let malformed = TransferError::MalformedMedia;
    if frames.len() >= 360_000 {
        return Err(TransferError::UnsupportedMedia);
    }
    if previous_end.is_none() && !frames.is_empty()
        || frames.is_empty() && (pts - span.start).abs() > CLOCK_TOLERANCE_US
        || frames.last().is_some_and(|frame| frame.pts >= pts)
        || pts >= span.end
    {
        return Err(malformed);
    }
    let end = match duration {
        None | Some("N/A") => None,
        duration => {
            let duration = timestamp(duration)?;
            if duration <= 0 {
                return Err(malformed);
            }
            Some(pts + duration)
        }
    };
    frames.push(VideoFrame { pts, key });
    Ok(end)
}

fn raw_video_tail_matches(
    file: &File,
    directory: Option<&File>,
    control: &Control,
    span: Span,
    frames: &[VideoFrame],
) -> Result<bool, TransferError> {
    let mut command = media_command("ffprobe", file, directory)?;
    command.args([
        "-ignore_editlist",
        "1",
        "-select_streams",
        "v:0",
        "-show_packets",
        "-show_entries",
        "packet=pts_time,duration_time",
        "-of",
        "compact",
        "fd:",
    ]);
    let mut tail: Option<(i64, i64)> = None;
    let success = run_tool(
        command,
        control,
        Some(&mut |line| {
            if line.starts_with("packet|") {
                let (at, end) = raw_packet_span(line)?;
                if tail.is_none_or(|(last, _)| at > last) {
                    tail = Some((at, end));
                }
            }
            Ok(())
        }),
        None,
    )?;
    Ok(success
        && tail
            .zip(frames.last())
            .is_some_and(|(packet, last)| raw_packet_matches(packet, span, last.pts)))
}

fn raw_packet_span(line: &str) -> Result<(i64, i64), TransferError> {
    let at = timestamp(probe_field(line, "pts_time"))?;
    let duration = timestamp(probe_field(line, "duration_time"))?;
    if duration <= 0 {
        return Err(TransferError::MalformedMedia);
    }
    Ok((at, at + duration))
}

fn raw_packet_matches((at, end): (i64, i64), span: Span, last_pts: i64) -> bool {
    (at + span.start - last_pts).abs() <= CLOCK_TOLERANCE_US
        && (end - span.length()).abs() <= CLOCK_TOLERANCE_US
}

fn probe_field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split('|')
        .skip(1)
        .filter_map(|field| field.split_once('='))
        .find_map(|(name, value)| (name == key).then_some(value))
}

fn number(value: Option<&str>) -> Result<u32, TransferError> {
    value
        .and_then(|number| number.parse().ok())
        .ok_or(TransferError::MalformedMedia)
}

fn timestamp(value: Option<&str>) -> Result<i64, TransferError> {
    let malformed = TransferError::MalformedMedia;
    let value = value.ok_or(malformed)?;
    let (sign, value) = value
        .strip_prefix('-')
        .map_or((1, value), |value| (-1, value));
    let (whole, fraction) = value.split_once('.').ok_or(malformed)?;
    if fraction.len() != 6 || !fraction.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(malformed);
    }
    let whole = i64::from(number(Some(whole))?);
    let fraction = i64::from(number(Some(fraction))?);
    Ok(sign * (whole * 1_000_000 + fraction))
}

fn inspect_container(file: &File, control: &Control) -> Result<(), TransferError> {
    let len = file.metadata().map_err(|_| TransferError::ToolIo)?.len();
    let mut header = false;
    let mut data = false;
    let mut movie = false;
    let mut tracks = 0;
    visit_boxes(file, 0..len, control, |kind, range| {
        match &kind {
            b"ftyp" if !header && range.end - range.start >= 8 => header = true,
            b"mdat" if !range.is_empty() => data = true,
            b"moov" if !movie => {
                movie = true;
                let mut track_ranges = Vec::new();
                visit_boxes(file, range, control, |kind, range| {
                    match &kind {
                        b"trak" => {
                            if track_ranges.len() == 2 {
                                return Err(TransferError::UnsupportedMedia);
                            }
                            track_ranges.push(range);
                        }
                        b"mvex" => return Err(TransferError::UnsupportedMedia),
                        _ => {}
                    }
                    Ok(())
                })?;
                tracks = track_ranges.len();
                for track in track_ranges {
                    inspect_track(file, control, track)?;
                }
            }
            b"moof" => return Err(TransferError::UnsupportedMedia),
            b"ftyp" | b"moov" => return Err(TransferError::MalformedMedia),
            _ => {}
        }
        Ok(())
    })?;
    if !header || !data || tracks == 0 {
        return Err(TransferError::MalformedMedia);
    }
    Ok(())
}

fn inspect_recorder_archive(file: &File, len: u64, control: &Control) -> Result<(), TransferError> {
    let malformed = TransferError::MalformedMedia;
    let mut header = [0; 32];
    if len < header.len() as u64 {
        return Err(malformed);
    }
    file.read_exact_at(&mut header, 0)
        .map_err(|_| TransferError::ToolIo)?;
    if &header[..8] != b"\0\0\0\x18ftyp"
        || &header[8..24] != mp4::ARCHIVE_FILE_TYPE
        || &header[28..] != b"moov"
    {
        return Err(malformed);
    }
    let movie_end = 24 + u64::from(u32::from_be_bytes(header[24..28].try_into().unwrap()));
    // Two codec descriptions, including the writer's bounded SPS and PPS.
    if !(32..len).contains(&movie_end) || movie_end > 256 * 1024 {
        return Err(malformed);
    }
    let mut tracks = 0;
    let mut timing = [None; 2];
    let mut movie_duration = None;
    let mut extensions = None;
    visit_boxes(file, 32..movie_end, control, |kind, range| {
        match &kind {
            b"mvhd" if movie_duration.is_none() => {
                require_box_len(&range, 100)?;
                let mut header = [0; 20];
                file.read_exact_at(&mut header, range.start)
                    .map_err(|_| TransferError::ToolIo)?;
                if header[..12] != [0; 12]
                    || u32::from_be_bytes(header[12..16].try_into().unwrap()) != mp4::MOVIE_CLOCK
                    || header[16..] == [0; 4]
                {
                    return Err(malformed);
                }
                movie_duration = Some(u32::from_be_bytes(header[16..20].try_into().unwrap()));
            }
            b"trak" if tracks < 2 => {
                tracks += 1;
                timing[usize::from(tracks - 1)] =
                    Some(inspect_recorder_track(file, control, range, tracks)?);
            }
            b"mvex" if extensions.is_none() => extensions = Some(range),
            _ => return Err(malformed),
        }
        Ok(())
    })?;
    let mut defaults = 0;
    let mut fragment_duration = None;
    visit_boxes(
        file,
        extensions.ok_or(malformed)?,
        control,
        |kind, range| {
            match &kind {
                b"mehd" if fragment_duration.is_none() => {
                    require_box_len(&range, 8)?;
                    let mut header = [0; 8];
                    file.read_exact_at(&mut header, range.start)
                        .map_err(|_| TransferError::ToolIo)?;
                    if header[..4] != [0; 4] || header[4..] == [0; 4] {
                        return Err(malformed);
                    }
                    fragment_duration = Some(u32::from_be_bytes(header[4..8].try_into().unwrap()));
                }
                b"trex" if defaults < tracks => {
                    defaults += 1;
                    let mut expected = [0; 24];
                    expected[7] = defaults;
                    expected[11] = 1;
                    require_box_bytes(file, range, &expected)?;
                }
                _ => return Err(malformed),
            }
            Ok(())
        },
    )?;
    let movie_duration = movie_duration.ok_or(malformed)?;
    if fragment_duration != Some(movie_duration) || tracks == 0 || tracks != defaults {
        return Err(malformed);
    }
    let Control::Delivery(operation) = control else {
        return Err(malformed);
    };
    let tables = mp4::sample_tables(file, len, operation.deadline(), || operation.is_cancelled());
    control.check()?;
    let tables = tables.map_err(|error| match error.kind() {
        io::ErrorKind::InvalidData => malformed,
        io::ErrorKind::TimedOut => TransferError::TimedOut,
        _ => TransferError::ToolIo,
    })?;
    let mut longest_track = 0;
    for (track, samples) in timing.into_iter().zip(tables) {
        match track {
            Some(track) if samples.count > 0 && track.matches_endpoint(samples.end) => {
                longest_track = longest_track.max(track.movie_duration);
            }
            None if samples.count == 0 => {}
            _ => return Err(malformed),
        }
    }
    // The writer rounds each endpoint up to nanoseconds before choosing
    // the longest track. Rounding again to whole microseconds gives the
    // same result as rounding that track directly to movie ticks.
    if longest_track != i64::from(movie_duration) {
        return Err(malformed);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RecorderTrackTiming {
    rate: i64,
    media_duration: i64,
    movie_duration: i64,
    edit_delay: i64,
}

impl RecorderTrackTiming {
    fn matches_endpoint(self, end: i64) -> bool {
        if end != self.media_duration {
            return false;
        }
        let movie_clock = i64::from(mp4::MOVIE_CLOCK);
        // The movie clock is finer than the track clock, so the rounded
        // edit delay identifies exactly one track tick.
        let lead = mp4::scale(self.edit_delay, self.rate, movie_clock);
        mp4::scale(lead, movie_clock, self.rate) == self.edit_delay
            && mp4::ceil_scale(end + lead, movie_clock, self.rate) == self.movie_duration
    }
}

fn inspect_recorder_track(
    file: &File,
    control: &Control,
    track: Range<u64>,
    id: u8,
) -> Result<RecorderTrackTiming, TransferError> {
    let malformed = TransferError::MalformedMedia;
    let mut children = [None, None, None];
    let mut next = 0;
    visit_boxes(file, track, control, |kind, range| {
        let slot = match &kind {
            b"tkhd" if next == 0 => 0,
            b"edts" if next == 1 => 1,
            b"mdia" if matches!(next, 1 | 2) => 2,
            _ => return Err(malformed),
        };
        children[slot] = Some(range);
        next = slot + 1;
        Ok(())
    })?;
    let [Some(track_header), edit, Some(media)] = children else {
        return Err(malformed);
    };
    require_box_len(&track_header, 84)?;
    let mut prefix = [0; 24];
    file.read_exact_at(&mut prefix, track_header.start)
        .map_err(|_| TransferError::ToolIo)?;
    let duration = u32::from_be_bytes(prefix[20..24].try_into().unwrap());
    if prefix[..16] != [0, 0, 0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, id]
        || prefix[16..20] != [0; 4]
        || duration == 0
    {
        return Err(malformed);
    }
    let edit_delay = if let Some(edit) = edit {
        let [list] = recorder_children(file, control, edit, [b"elst"])?;
        require_box_len(&list, 32)?;
        let mut bytes = [0; 32];
        file.read_exact_at(&mut bytes, list.start)
            .map_err(|_| TransferError::ToolIo)?;
        let delay = u32::from_be_bytes(bytes[8..12].try_into().unwrap());
        let playback = u32::from_be_bytes(bytes[20..24].try_into().unwrap());
        if bytes[..8] != [0, 0, 0, 0, 0, 0, 0, 2]
            || bytes[12..20] != [255, 255, 255, 255, 0, 1, 0, 0]
            || bytes[24..] != [0, 0, 0, 0, 0, 1, 0, 0]
            || delay == 0
            || playback == 0
            || delay.checked_add(playback) != Some(duration)
        {
            return Err(malformed);
        }
        i64::from(delay)
    } else {
        0
    };
    let [mdhd, handler, info] =
        recorder_children(file, control, media, [b"mdhd", b"hdlr", b"minf"])?;
    let mut header = [0; 24];
    require_box_len(&mdhd, header.len())?;
    file.read_exact_at(&mut header, mdhd.start)
        .map_err(|_| TransferError::ToolIo)?;
    let rate = u32::from_be_bytes(header[12..16].try_into().unwrap());
    if header[..12] != [0; 12]
        || header[16..20] == [0; 4]
        || header[20..] != [0x55, 0xc4, 0, 0]
        || if id == 1 {
            rate != 90_000
        } else {
            !matches!(rate, 16_000 | 32_000 | 44_100 | 48_000)
        }
    {
        return Err(malformed);
    }
    let (info_kind, info_bytes): (&[u8; 4], &[u8]) = if id == 1 {
        (b"vmhd", &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0])
    } else {
        (b"smhd", &[0; 8])
    };
    let [info_header, references, samples] =
        recorder_children(file, control, info, [info_kind, b"dinf", b"stbl"])?;
    require_box_bytes(file, info_header, info_bytes)?;
    let [reference] = recorder_children(file, control, references, [b"dref"])?;
    require_local_reference(file, reference)?;

    let mut prefix = [0; 25];
    require_box_len(&handler, prefix.len())?;
    file.read_exact_at(&mut prefix, handler.start)
        .map_err(|_| TransferError::ToolIo)?;
    let kind = if id == 1 { b"vide" } else { b"soun" };
    if prefix[..8] != [0; 8] || &prefix[8..12] != kind || prefix[12..] != [0; 13] {
        return Err(malformed);
    }
    let mut seen = 0;
    visit_boxes(file, samples, control, |kind, range| {
        let slot = match &kind {
            b"stsd" => {
                let (entries, count) = sample_table(file, range.clone())?;
                if count != 1 {
                    return Err(malformed);
                }
                let entry = find_box(
                    file,
                    entries.clone(),
                    control,
                    if id == 1 {
                        mp4::VIDEO_SAMPLE_ENTRY
                    } else {
                        mp4::AUDIO_SAMPLE_ENTRY
                    },
                )?;
                if entry.start != entries.start + 8 || entry.end != entries.end {
                    return Err(malformed);
                }
                inspect_sample_descriptions(file, control, range)?;
                inspect_recorder_codec(file, control, entry, id, rate)?;
                0
            }
            b"stts" => {
                require_box_bytes(file, range, &[0; 8])?;
                1
            }
            b"stsc" => {
                require_box_bytes(file, range, &[0; 8])?;
                2
            }
            b"stco" => {
                require_box_bytes(file, range, &[0; 8])?;
                3
            }
            b"stsz" => {
                require_box_bytes(file, range, &[0; 12])?;
                4
            }
            _ => return Err(malformed),
        };
        let bit = 1 << slot;
        if seen & bit != 0 {
            return Err(malformed);
        }
        seen |= bit;
        Ok(())
    })?;
    if seen != 0b11111 {
        return Err(malformed);
    }
    Ok(RecorderTrackTiming {
        rate: i64::from(rate),
        media_duration: i64::from(u32::from_be_bytes(header[16..20].try_into().unwrap())),
        movie_duration: i64::from(duration),
        edit_delay,
    })
}

fn recorder_children<const N: usize>(
    file: &File,
    control: &Control,
    parent: Range<u64>,
    expected: [&[u8; 4]; N],
) -> Result<[Range<u64>; N], TransferError> {
    let malformed = TransferError::MalformedMedia;
    let mut children = std::array::from_fn(|_| 0..0);
    let mut next = 0;
    visit_boxes(file, parent, control, |kind, range| {
        if expected.get(next).copied() != Some(&kind) {
            return Err(malformed);
        }
        children[next] = range;
        next += 1;
        Ok(())
    })?;
    if next != N {
        return Err(malformed);
    }
    Ok(children)
}

fn require_box_len(range: &Range<u64>, len: usize) -> Result<(), TransferError> {
    if range.end - range.start != len as u64 {
        return Err(TransferError::MalformedMedia);
    }
    Ok(())
}

fn inspect_recorder_codec(
    file: &File,
    control: &Control,
    entry: Range<u64>,
    id: u8,
    rate: u32,
) -> Result<(), TransferError> {
    let malformed = TransferError::MalformedMedia;
    let (prefix, name) = if id == 1 {
        (78, b"avcC")
    } else {
        (28, b"esds")
    };
    if entry.end - entry.start < prefix + 8 {
        return Err(malformed);
    }
    if id == 2 {
        let mut expected = [0; 28];
        expected[7] = 1; // Local data reference.
        expected[17] = 1; // Mono.
        expected[19] = 16; // Sample size.
        expected[24..28].copy_from_slice(&(rate << 16).to_be_bytes());
        require_box_bytes(file, entry.start..entry.start + prefix, &expected)?;
    }
    let children = entry.start + prefix..entry.end;
    let config = find_box(file, children.clone(), control, name)?;
    if config.start != children.start + 8 || config.end != children.end {
        return Err(malformed);
    }
    if id == 2 {
        let index = match rate {
            48_000 => 3,
            44_100 => 4,
            32_000 => 5,
            16_000 => 8,
            _ => return Err(malformed),
        };
        let mut expected = [0; 31];
        expected[4..13].copy_from_slice(&[3, 25, 0, 2, 0, 4, 17, 0x40, 0x15]);
        expected[24..26].copy_from_slice(&[5, 2]);
        expected[26..28].copy_from_slice(&((2u16 << 11) | (index << 7) | (1 << 3)).to_be_bytes());
        expected[28..].copy_from_slice(&[6, 1, 2]);
        return require_box_bytes(file, config, &expected);
    }
    let mut prefix = [0; 9];
    if config.end - config.start < 13 {
        return Err(malformed);
    }
    file.read_exact_at(&mut prefix, config.start)
        .map_err(|_| TransferError::ToolIo)?;
    let sps_len = u64::from(u16::from_be_bytes([prefix[6], prefix[7]]));
    let pps_offset = config.start + 8 + sps_len;
    if prefix[0] != 1
        || prefix[4..6] != [0xff, 0xe1]
        || prefix[8] & 31 != 7
        || sps_len < 4
        || pps_offset + 4 > config.end
    {
        return Err(malformed);
    }
    let mut pps = [0; 4];
    file.read_exact_at(&mut pps, pps_offset)
        .map_err(|_| TransferError::ToolIo)?;
    let pps_len = u64::from(u16::from_be_bytes([pps[1], pps[2]]));
    if pps[0] != 1 || pps[3] & 31 != 8 || pps_offset + 3 + pps_len != config.end {
        return Err(malformed);
    }
    Ok(())
}

fn require_box_bytes(file: &File, range: Range<u64>, expected: &[u8]) -> Result<(), TransferError> {
    let mut bytes = [0; 32];
    require_box_len(&range, expected.len())?;
    let bytes = &mut bytes[..expected.len()];
    file.read_exact_at(bytes, range.start)
        .map_err(|_| TransferError::ToolIo)?;
    if bytes != expected {
        return Err(TransferError::MalformedMedia);
    }
    Ok(())
}

fn inspect_track(file: &File, control: &Control, range: Range<u64>) -> Result<(), TransferError> {
    let media = find_box(file, range, control, b"mdia")?;
    let samples = local_sample_table(file, control, media)?;
    let descriptions = find_box(file, samples.clone(), control, b"stsd")?;
    let count = inspect_sample_descriptions(file, control, descriptions)?;
    let chunks = find_box(file, samples, control, b"stsc")?;
    inspect_sample_to_chunk(file, control, chunks, count)
}

fn local_sample_table(
    file: &File,
    control: &Control,
    media: Range<u64>,
) -> Result<Range<u64>, TransferError> {
    let info = find_box(file, media, control, b"minf")?;
    let references = find_box(file, info.clone(), control, b"dinf")?;
    let range = find_box(file, references, control, b"dref")?;
    require_local_reference(file, range)?;
    find_box(file, info, control, b"stbl")
}

fn require_local_reference(file: &File, range: Range<u64>) -> Result<(), TransferError> {
    // A data reference must be the single self-contained URL entry. Refuse
    // external sample storage even if a decoder happens to ignore the URL.
    const LOCAL_REFERENCE: &[u8] = b"\0\0\0\0\0\0\0\x01\0\0\0\x0curl \0\0\0\x01";
    let mut reference = [0; LOCAL_REFERENCE.len()];
    if range.end - range.start != reference.len() as u64 {
        return Err(TransferError::UnsupportedMedia);
    }
    file.read_exact_at(&mut reference, range.start)
        .map_err(|_| TransferError::ToolIo)?;
    if reference != LOCAL_REFERENCE {
        return Err(TransferError::UnsupportedMedia);
    }
    Ok(())
}

fn find_box(
    file: &File,
    range: Range<u64>,
    control: &Control,
    name: &[u8; 4],
) -> Result<Range<u64>, TransferError> {
    let mut found = None;
    visit_boxes(file, range, control, |kind, range| {
        if &kind == name && found.replace(range).is_some() {
            return Err(TransferError::MalformedMedia);
        }
        Ok(())
    })?;
    found.ok_or(TransferError::MalformedMedia)
}

fn inspect_sample_descriptions(
    file: &File,
    control: &Control,
    range: Range<u64>,
) -> Result<u32, TransferError> {
    let malformed = TransferError::MalformedMedia;
    let (entries, expected) = sample_table(file, range)?;
    let mut count = 0;
    visit_boxes(file, entries, control, |_, entry| {
        // Every SampleEntry starts with six reserved bytes and a one-based
        // data_reference_index. Only the single local entry is supported.
        if entry.end - entry.start < 8 {
            return Err(malformed);
        }
        let mut sample_entry = [0; 8];
        file.read_exact_at(&mut sample_entry, entry.start)
            .map_err(|_| TransferError::ToolIo)?;
        if sample_entry != [0, 0, 0, 0, 0, 0, 0, 1] {
            return Err(malformed);
        }
        count += 1;
        Ok(())
    })?;
    if count == 0 || count != expected {
        return Err(malformed);
    }
    Ok(count)
}

fn inspect_sample_to_chunk(
    file: &File,
    control: &Control,
    range: Range<u64>,
    descriptions: u32,
) -> Result<(), TransferError> {
    const ENTRY_BYTES: u64 = 12;
    let malformed = TransferError::MalformedMedia;
    let (entries, count) = sample_table(file, range)?;
    if count == 0 || entries.end - entries.start != u64::from(count) * ENTRY_BYTES {
        return Err(malformed);
    }
    if count > 3_600_000 {
        return Err(TransferError::UnsupportedMedia);
    }
    let mut previous = 0;
    for index in 0..count {
        control.check()?;
        let mut entry = [0; ENTRY_BYTES as usize];
        file.read_exact_at(&mut entry, entries.start + u64::from(index) * ENTRY_BYTES)
            .map_err(|_| TransferError::ToolIo)?;
        let chunk = u32::from_be_bytes(entry[..4].try_into().unwrap());
        let samples = u32::from_be_bytes(entry[4..8].try_into().unwrap());
        let description = u32::from_be_bytes(entry[8..].try_into().unwrap());
        if (index == 0 && chunk != 1)
            || chunk <= previous
            || samples == 0
            || !(1..=descriptions).contains(&description)
        {
            return Err(malformed);
        }
        previous = chunk;
    }
    Ok(())
}

fn sample_table(file: &File, range: Range<u64>) -> Result<(Range<u64>, u32), TransferError> {
    let malformed = TransferError::MalformedMedia;
    let mut header = [0; 8];
    if range.end - range.start < 8 {
        return Err(malformed);
    }
    file.read_exact_at(&mut header, range.start)
        .map_err(|_| TransferError::ToolIo)?;
    if header[..4] != [0; 4] {
        return Err(malformed);
    }
    let count = u32::from_be_bytes(header[4..].try_into().unwrap());
    Ok((range.start + 8..range.end, count))
}

fn visit_boxes(
    file: &File,
    range: Range<u64>,
    control: &Control,
    mut visit: impl FnMut([u8; 4], Range<u64>) -> Result<(), TransferError>,
) -> Result<(), TransferError> {
    let malformed = TransferError::MalformedMedia;
    let mut at = range.start;
    for _ in 0..32_768 {
        control.check()?;
        if at == range.end {
            return Ok(());
        }
        if range.end - at < 8 {
            return Err(malformed);
        }
        let mut header = [0; 8];
        file.read_exact_at(&mut header, at)
            .map_err(|_| TransferError::ToolIo)?;
        let kind = header[4..].try_into().unwrap();
        let size = u32::from_be_bytes(header[..4].try_into().unwrap());
        let (size, header_len) = match size {
            0 => (range.end - at, 8),
            1 if range.end - at >= 16 => {
                file.read_exact_at(&mut header, at + 8)
                    .map_err(|_| TransferError::ToolIo)?;
                (u64::from_be_bytes(header), 16)
            }
            1 => return Err(malformed),
            size => (u64::from(size), 8),
        };
        if size < header_len || size > range.end - at {
            return Err(malformed);
        }
        visit(kind, at + header_len..at + size)?;
        at += size;
    }
    Err(TransferError::UnsupportedMedia)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{MediaError, MediaStorage, StorageError, TransferLane};
    use std::{fs, os::unix::fs::DirBuilderExt, path::Path, sync::mpsc};

    #[test]
    fn missing_video_tail_requires_both_edit_and_raw_packet_proof() {
        fn atom(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
            [
                &((8 + payload.len()) as u32).to_be_bytes()[..],
                kind,
                payload,
            ]
            .concat()
        }

        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let file = temporary_file(&File::open(target).unwrap()).unwrap();
        let operation = Operation::new(Instant::now() + Duration::from_secs(5), None);
        let control = Control::Delivery(&operation);
        let span = Span {
            start: 10_000,
            end: 100_000,
        };
        let last_pts = 99_000;
        let valid_packet = "packet|pts_time=0.089000|duration_time=0.001000";
        let verify = |line| {
            verify_video_end(&file, &control, span, None, || {
                Ok(raw_packet_matches(raw_packet_span(line)?, span, last_pts))
            })
        };
        let media = atom(b"mdia", &atom(b"hdlr", b"\0\0\0\0\0\0\0\0vide"));
        let mut edit = [0; 32];
        edit[7] = 2;
        edit[8..12].copy_from_slice(&10_000u32.to_be_bytes());
        edit[12..16].copy_from_slice(&(-1i32).to_be_bytes());
        edit[17] = 1;
        edit[20..24].copy_from_slice(&90_000u32.to_be_bytes());
        edit[29] = 1;
        let write_movie = |edit_box: &[u8]| {
            let movie = atom(b"moov", &atom(b"trak", &[&media[..], edit_box].concat()));
            file.set_len(movie.len() as u64).unwrap();
            file.write_all_at(&movie, 0).unwrap();
        };
        let malformed = Err(TransferError::MalformedMedia);
        write_movie(&[]);
        assert_eq!(verify(valid_packet), malformed);
        write_movie(&atom(b"edts", &atom(b"elst", &edit)));
        assert_eq!(verify(valid_packet), Ok(()));
        for line in [
            "packet|pts_time=0.089000",
            "packet|pts_time=0.089000|duration_time=N/A",
            "packet|pts_time=0.089000|duration_time=0.000000",
            "packet|pts_time=0.089000|duration_time=-0.001000",
            "packet|pts_time=0.089003|duration_time=0.000997",
            "packet|pts_time=0.089000|duration_time=0.001003",
        ] {
            assert_eq!(verify(line), malformed, "{line}");
        }
        edit[12..16].fill(0);
        write_movie(&atom(b"edts", &atom(b"elst", &edit)));
        assert_eq!(verify(valid_packet), malformed);
    }

    #[test]
    fn decoded_video_rejects_missing_invalid_and_nonmonotone_interior_timing() {
        let span = Span {
            start: 10_000,
            end: 100_000,
        };
        let malformed = TransferError::MalformedMedia;
        for duration in [None, Some("N/A")] {
            let mut frames = Vec::new();
            let missing =
                record_video_frame(&mut frames, span, None, span.start, duration, true).unwrap();
            assert_eq!(missing, None);
            assert_eq!(
                record_video_frame(&mut frames, span, missing, 40_000, Some("0.030000"), false),
                Err(malformed)
            );
        }
        let mut frames = Vec::new();
        let end = record_video_frame(&mut frames, span, None, span.start, Some("0.030000"), true)
            .unwrap();
        for duration in ["0.000000", "-0.030000", "0.+00001", "invalid"] {
            assert_eq!(
                record_video_frame(&mut frames, span, end, 40_000, Some(duration), false),
                Err(malformed)
            );
        }
        for pts in [9_999, 10_000, 100_000] {
            assert_eq!(
                record_video_frame(&mut frames, span, end, pts, Some("0.030000"), false),
                Err(malformed)
            );
        }
    }

    #[test]
    fn positive_shortened_video_tail_requires_raw_packet_proof() {
        let file = parser_fixture();
        let operation = Operation::new(Instant::now() + Duration::from_secs(3), None);
        let control = Control::Delivery(&operation);
        let span = Span {
            start: 10_000,
            end: 1_010_000,
        };
        let last_pts = 943_333;
        // Edited decoding reported a positive 56,667 μs tail. The raw
        // packet must account for the additional 10,000 μs of presentation.
        let decoded_end = Some(1_000_000);
        let verify = |line| {
            verify_video_end(&file, &control, span, decoded_end, || {
                Ok(raw_packet_matches(raw_packet_span(line)?, span, last_pts))
            })
        };
        assert_eq!(
            verify("packet|pts_time=0.933333|duration_time=0.066667"),
            Ok(())
        );
        assert_eq!(
            verify("packet|pts_time=0.933333|duration_time=0.056667"),
            Err(TransferError::MalformedMedia)
        );
    }

    fn parser_fixture() -> File {
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        loop {
            let path = target.join(format!(
                "transfer-parser-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&path)
            {
                Ok(file) => {
                    fs::remove_file(path).unwrap();
                    return file;
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("create parser fixture: {error}"),
            }
        }
    }

    #[test]
    fn recorder_source_version_rejects_same_length_mutation() {
        let file = parser_fixture();
        file.write_all_at(b"original", 0).unwrap();
        let lease = AuthorizedSource {
            file: &file,
            byte_len: Some(8),
            recorder_archive: Some(crate::storage::FileVersion::read(&file).unwrap()),
        };
        let reopened = reopen(&file).unwrap();
        assert_eq!(lease.check_version(&reopened), Ok(()));
        let modified = file.metadata().unwrap().modified().unwrap();
        file.write_all_at(b"modified", 0).unwrap();
        file.set_modified(modified - Duration::from_secs(2))
            .unwrap();
        assert_eq!(
            lease.check_version(&reopened),
            Err(TransferError::SourceFile)
        );
    }

    #[test]
    fn borrowed_recorder_payload_rejects_mutation_after_fingerprinting() {
        let file = parser_fixture();
        file.write_all_at(b"original", 0).unwrap();
        let version = FileVersion::read(&file).unwrap();
        let mut payload = delivery_part(
            OpenPayload {
                candidate: Candidate {
                    placement: None,
                    file: reopen(&file).unwrap(),
                },
                _directory: None,
                _charge: None,
            },
            PayloadInfo {
                part: Part {
                    id: PartId { job: 1, ordinal: 0 },
                    interval: SourceInterval {
                        start: Duration::ZERO,
                        end: Duration::from_secs(1),
                    },
                },
                source_end: Duration::from_secs(1),
                bytes: 8,
                audio: Audio::VideoOnly,
                kind: PayloadKind::Original,
            },
            Some(version),
        )
        .payload;
        let operation = Operation::new(Instant::now() + Duration::from_secs(3), None);
        let mut bytes = [0; 8];
        assert_eq!(payload.read(&mut bytes, &operation).unwrap(), bytes.len());
        assert_eq!(bytes, *b"original");
        payload.seek(SeekFrom::Start(0), &operation).unwrap();

        let modified = file.metadata().unwrap().modified().unwrap();
        file.write_all_at(b"modified", 0).unwrap();
        file.set_modified(modified - Duration::from_secs(2))
            .unwrap();
        assert!(payload.read(&mut bytes, &operation).is_err());
        assert_eq!(bytes, *b"original");
    }

    #[test]
    fn recorder_archive_rejects_noncanonical_track_children() {
        let mut track = mp4::structural_video_track();
        let file = parser_fixture();
        let operation = Operation::new(Instant::now() + Duration::from_secs(3), None);
        let control = Control::Delivery(&operation);
        let media_start = 8 + 8 + 84;
        track[36..40].copy_from_slice(&1_000_100u32.to_be_bytes());
        let mut edit = Vec::from(&b"\0\0\0\x30edts\0\0\0\x28elst"[..]);
        for word in [0u32, 2, 100, u32::MAX, 0x10000, 1_000_000, 0, 0x10000] {
            edit.extend_from_slice(&word.to_be_bytes());
        }
        let mut invalid_edit = edit.clone();
        invalid_edit[43] = 1; // The second edit must start at media time zero.
        let mut shortened_edit = edit.clone();
        shortened_edit[36..40].copy_from_slice(&999_999u32.to_be_bytes());
        let duplicate = [edit.as_slice(), edit.as_slice()].concat();
        for (extra, expected) in [
            (edit.as_slice(), Ok(())),
            (&duplicate, Err(TransferError::MalformedMedia)),
            (&invalid_edit, Err(TransferError::MalformedMedia)),
            (b"\0\0\0\x08free", Err(TransferError::MalformedMedia)),
        ] {
            let bytes = [&track[8..media_start], extra, &track[media_start..]].concat();
            file.write_all_at(&bytes, 0).unwrap();
            assert_eq!(
                inspect_recorder_track(&file, &control, 0..bytes.len() as u64, 1).map(|_| ()),
                expected
            );
        }

        // Keep the edit and movie duration mutually consistent while
        // shortening playback relative to the verified media endpoint.
        track[36..40].copy_from_slice(&1_000_099u32.to_be_bytes());
        let bytes = [
            &track[8..media_start],
            &shortened_edit,
            &track[media_start..],
        ]
        .concat();
        file.write_all_at(&bytes, 0).unwrap();
        let timing = inspect_recorder_track(&file, &control, 0..bytes.len() as u64, 1).unwrap();
        assert!(!timing.matches_endpoint(90_000));
    }

    #[test]
    fn recorder_archive_rejects_invalid_fragment_tables_and_nonlocal_references() {
        fn atom(kind: &[u8; 4], parts: &[&[u8]]) -> Vec<u8> {
            let size = 8 + parts.iter().map(|part| part.len() as u32).sum::<u32>();
            let mut bytes = size.to_be_bytes().to_vec();
            bytes.extend_from_slice(kind);
            for part in parts {
                bytes.extend_from_slice(part);
            }
            bytes
        }

        let track = mp4::structural_video_track();
        let mut trex = [0; 24];
        trex[7] = 1;
        trex[11] = 1;
        let mut mvhd = [0; 100];
        mvhd[12..16].copy_from_slice(&1_000_000u32.to_be_bytes());
        mvhd[16..20].copy_from_slice(&1_000_000u32.to_be_bytes());
        let moov = atom(
            b"moov",
            &[
                &atom(b"mvhd", &[&mvhd]),
                &track,
                &atom(
                    b"mvex",
                    &[
                        &atom(b"mehd", &[&[0, 0, 0, 0, 0, 15, 66, 64]]),
                        &atom(b"trex", &[&trex]),
                    ],
                ),
            ],
        );

        let mut trun = [0; 24];
        trun[2] = 7;
        trun[3] = 1;
        trun[7] = 1;
        trun[12..16].copy_from_slice(&90_000u32.to_be_bytes());
        trun[19] = 3;
        trun[20] = 2; // Sync sample at the beginning of the video run.
        let moof = |trun: &[u8]| {
            atom(
                b"moof",
                &[
                    &atom(b"mfhd", &[&[0, 0, 0, 0, 0, 0, 0, 1]]),
                    &atom(
                        b"traf",
                        &[
                            &atom(b"tfhd", &[&[0, 2, 0, 0, 0, 0, 0, 1]]),
                            &atom(b"tfdt", &[&[1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]]),
                            &atom(b"trun", &[trun]),
                        ],
                    ),
                ],
            )
        };
        let offset = moof(&trun).len() as u32 + 8;
        trun[8..12].copy_from_slice(&offset.to_be_bytes());

        let valid = [
            atom(b"ftyp", &[b"iso6\0\0\0\0iso6mp41"]),
            moov,
            moof(&trun),
            atom(b"mdat", &[b"abc"]),
        ]
        .concat();
        let operation = Operation::new(Instant::now() + Duration::from_secs(3), None);
        let control = Control::Delivery(&operation);
        let file = parser_fixture();
        file.write_all_at(&valid, 0).unwrap();
        assert_eq!(
            inspect_recorder_archive(&file, valid.len() as u64, &control),
            Ok(())
        );
        assert_eq!(
            inspect_container(&file, &control),
            Err(TransferError::UnsupportedMedia)
        );
        for (box_type, offset, value) in [
            (b"mfhd", 11, 2),   // Incorrect sequence number.
            (b"tfhd", 11, 2),   // Undeclared track.
            (b"trex", 11, 2),   // Mismatched track defaults.
            (b"trun", 11, 2),   // Count disagrees with table.
            (b"trun", 15, 0),   // Incorrect data offset.
            (b"trun", 23, 4),   // Sizes exceed mdat.
            (b"trun", 23, 0),   // Empty sample.
            (b"trun", 24, 0),   // Missing sync sample flag.
            (b"url ", 7, 0),    // External data reference.
            (b"avc3", 11, 2),   // Nonlocal sample description reference.
            (b"mdhd", 0, b'x'), // Missing media header.
            (b"mdhd", 23, 0),   // Media duration contradicts the fragment.
            (b"tkhd", 27, 0),   // Track duration contradicts the fragment.
            (b"mvhd", 23, 0),   // Movie header disagrees with fragment defaults.
            (b"mehd", 11, 0),   // Fragment defaults disagree with movie header.
            (b"avcC", 4, 0),    // Invalid AVC configuration version.
            (b"stco", 11, 1),   // Nonempty initial mapping.
        ] {
            let at = valid
                .windows(4)
                .rposition(|bytes| bytes == box_type)
                .unwrap()
                + offset;
            file.write_all_at(&[value], at as u64).unwrap();
            assert!(
                inspect_recorder_archive(&file, valid.len() as u64, &control).is_err(),
                "accepted invalid {}",
                String::from_utf8_lossy(box_type)
            );
            file.write_all_at(&valid[at..at + 1], at as u64).unwrap();
        }
        for (kind, offset) in [(b"mvhd", 23), (b"mehd", 11)] {
            let at = valid.windows(4).rposition(|bytes| bytes == kind).unwrap() + offset;
            file.write_all_at(&[0], at as u64).unwrap();
        }
        assert_eq!(
            inspect_recorder_archive(&file, valid.len() as u64, &control),
            Err(TransferError::MalformedMedia)
        );
    }

    #[test]
    fn recorder_archive_rejects_incompatible_audio_sample_entry() {
        let rate = 48_000;
        let entry = mp4::structural_audio_sample_entry(rate);
        let file = parser_fixture();
        let operation = Operation::new(Instant::now() + Duration::from_secs(3), None);
        let control = Control::Delivery(&operation);
        let inspect = || inspect_recorder_codec(&file, &control, 8..entry.len() as u64, 2, rate);
        file.write_all_at(&entry, 0).unwrap();
        assert_eq!(inspect(), Ok(()));
        for (offset, value) in [(9, 1), (17, 2), (19, 8), (25, 0)] {
            file.write_all_at(&[value], 8 + offset).unwrap();
            assert_eq!(inspect(), Err(TransferError::MalformedMedia));
            file.write_all_at(&[entry[8 + offset as usize]], 8 + offset)
                .unwrap();
        }
    }

    fn fixture_settings(path: &Path) -> Settings {
        Settings::parse(
            &include_str!("../config.example.toml")
                .replace("/data/", &format!("{}/", path.display()))
                .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                .replace("delivery_routes = []", "delivery_routes = [2001]")
                .replace(
                    "min_archive_free_bytes = 10000000000",
                    "min_archive_free_bytes = 1",
                ),
        )
        .unwrap()
    }

    #[test]
    fn transfer_spool_recovery_waits_for_child_with_candidate() {
        use std::io::Write;

        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        let path = target.join(format!("transfer-child-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        let settings = fixture_settings(&path);
        drop(MediaStorage::open(&settings).unwrap());
        let root = path.join("spool/transfer-workspaces");
        let slot = root.join("slot-1");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&slot)
            .unwrap();
        let directory = lock_workspace(&File::open(&slot).unwrap()).unwrap();
        let name = slot.join("candidate");
        let output = File::create(&name).unwrap();
        fs::remove_file(name).unwrap();
        let mut command = Command::new("/bin/sh");
        command
            .args([
                "-c",
                "read -r line && printf '%s' \"$line\" >&1 && printf done >&2",
            ])
            .stdin(Stdio::piped())
            .stdout(output)
            .stderr(Stdio::piped());
        inherit_workspace_lock(&mut command, &directory);
        let mut child = Running(command.spawn().unwrap());
        drop((directory, command));

        assert!(fs::read_dir(&slot).unwrap().next().is_none());
        assert_eq!(
            MediaStorage::open(&settings).err(),
            Some(MediaError::State(StorageError::Busy))
        );
        assert!(slot.is_dir());
        child
            .0
            .stdin
            .take()
            .unwrap()
            .write_all(b"write after reopen\n")
            .unwrap();
        assert!(child.0.wait().unwrap().success());
        let mut confirmation = String::new();
        child
            .0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut confirmation)
            .unwrap();
        assert_eq!(confirmation, "done");
        drop(MediaStorage::open(&settings).unwrap());
        assert!(!slot.exists());
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn cancellation_and_expiry_wait_for_an_in_flight_read() {
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let path = target.join(format!("transfer-read-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        let settings = fixture_settings(&path);
        let storage = MediaStorage::open(&settings).unwrap();
        let spool = storage.transfer_spool();
        let slot = path.join("spool/transfer-workspaces/slot-0");
        let source = File::create(path.join("source")).unwrap();
        for error in [TransferError::Cancelled, TransferError::Expired] {
            let cancellation = Cancellation::default();
            let expiry = Instant::now()
                + if error == TransferError::Expired {
                    Duration::from_millis(350)
                } else {
                    Duration::from_secs(5)
                };
            let workspace = spool
                .reserve(TransferLane::Preview, expiry, cancellation.clone())
                .unwrap();
            let locked = lock_workspace(&workspace.directory).unwrap();
            let candidate = slot.join("payload");
            let file = File::options()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&candidate)
                .unwrap();
            fs::remove_file(candidate).unwrap();
            file.write_at(b"x", 0).unwrap();
            let info = PayloadInfo {
                part: Part {
                    id: PartId { job: 1, ordinal: 0 },
                    interval: SourceInterval {
                        start: Duration::ZERO,
                        end: Duration::from_secs(1),
                    },
                },
                source_end: Duration::from_secs(1),
                bytes: 1,
                audio: Audio::VideoOnly,
                kind: PayloadKind::Reencoded,
            };
            let mut payload = Payload::new(
                OpenPayload {
                    candidate: Candidate {
                        file,
                        placement: None,
                    },
                    _directory: Some(locked),
                    _charge: workspace.charge,
                },
                info,
                AuthorizedSource::from_caller_lease(&source),
                cancellation.clone(),
                expiry,
            )
            .unwrap();
            drop(workspace.directory);

            let state = Arc::clone(&payload.state);
            let mut queued = PayloadReader {
                state: &state,
                cancellation: &cancellation,
                expiry,
                offset: 0,
            };
            let (entered_tx, entered_rx) = mpsc::channel();
            let (resume_tx, resume_rx) = mpsc::channel();
            thread::scope(|scope| {
                let payload = &mut payload;
                let active = scope.spawn(move || {
                    payload.reader().read_with(|file, offset| {
                        entered_tx.send(()).unwrap();
                        resume_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                        if error == TransferError::Expired {
                            return Err(io::Error::other("synthetic read failure"));
                        }
                        file.read_at(&mut [0], offset)
                    })
                });
                entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
                if error == TransferError::Cancelled {
                    cancellation.cancel();
                } else {
                    thread::sleep(expiry.saturating_duration_since(Instant::now()));
                }
                assert_eq!(queued.read_chunk(&mut [0]), Err(error));
                assert_eq!(
                    lock_workspace(&File::open(&slot).unwrap()).err(),
                    Some(TransferError::Workspace)
                );
                assert_eq!(
                    spool
                        .reserve(TransferLane::Preview, expiry, Cancellation::default())
                        .err(),
                    Some(MediaError::Pressure)
                );
                resume_tx.send(()).unwrap();
                assert_eq!(active.join().unwrap(), Err(error));
            });

            let deadline = Instant::now() + Duration::from_secs(2);
            while state.open.lock().unwrap().is_some() {
                assert!(Instant::now() < deadline);
                thread::sleep(POLL);
            }
            assert!(!slot.exists());
            drop(
                spool
                    .reserve(
                        TransferLane::Preview,
                        Instant::now() + Duration::from_secs(5),
                        Cancellation::default(),
                    )
                    .unwrap(),
            );
            assert_eq!(queued.read_chunk(&mut [0]), Err(error));
        }
        drop((spool, storage));
        fs::remove_dir_all(path).unwrap();
    }
}
