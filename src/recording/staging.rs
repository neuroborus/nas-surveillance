//! Durable staging of closed capture units inside a caller-owned reservation.

use std::{
    collections::HashSet,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    ops::Range,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use super::{RecordingMonitor, ns, playable_end};
use crate::{
    camera::{Codec, MediaLease, UnitInfo},
    encoding::nanos,
    orchestrator::{RecordingId, SessionId},
    storage::{
        ArchiveParent, JournalWriter, MediaError, MediaProducer, MediaStorage, MediaWriter,
        PreviewCustody, RecordingAllocation, RecordingGrant, RecordingLimits, RecordingStart,
    },
};

const MAX_QUEUE_SLOTS: usize = 1024;
// Covers one hour of AAC at the highest supported rate, plus one GOP per second.
const MAX_FRAGMENTS: usize = 200_000;
/// Retry interval while neither the stop nor its journal fence is durable.
const FENCE_RETRY: Duration = Duration::from_millis(10);
pub(super) const SEAL_ALLOWANCE: u64 = 256;
type WriterResult = Result<Option<StageLoss>, StageError>;
/// `None` when the rollover was reserved but its successor writer was not.
pub(crate) type ArchiveLinkReply = Receiver<Result<Option<ReservedSuccessor>, MediaError>>;

/// One exclusive, durably allocated pending-part slot. The caller budgets
/// concurrent slots and owns the reservation until it reclaims the part.
/// The existing event directory and its parents must be operator-controlled
/// and remain in place. Both names are single components within it.
#[derive(Debug, Clone)]
pub struct PartReservation {
    pub incident_id: u64,
    pub part_id: u64,
    pub event_directory: PathBuf,
    pub staging_name: String,
    pub publication_name: String,
    /// Logical staging bytes, including the journal and seal.
    /// Filesystem overhead belongs to the caller.
    pub staged_bytes: u64,
    /// Reserved allowance for the output and any publication records that
    /// spill beyond the staging allowance.
    pub publication_bytes: u64,
    pub fragment_limit: usize,
    /// Number of waiting leases, in addition to the one being copied.
    pub queue_slots: usize,
}

impl PartReservation {
    pub(super) fn journal_header(&self, start: i64, trigger: i64, audio: bool) -> String {
        self.layout().header(start, trigger, audio)
    }

    pub(super) fn layout(&self) -> JournalLayout {
        JournalLayout {
            incident: self.incident_id,
            part: self.part_id,
            name: self.publication_name.clone(),
            staged_bytes: self.staged_bytes,
            output_bytes: self.publication_bytes,
            fragment_limit: self.fragment_limit,
        }
    }
}

/// Admission parameters for the storage-owned stager.
pub struct ArchiveStageRequest {
    pub start: RecordingStart,
    pub limits: RecordingLimits,
    pub now_ms: i64,
    pub queue_slots: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveStageError {
    Stage(StageError),
    Storage(MediaError),
}

impl fmt::Display for ArchiveStageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stage(error) => error.fmt(formatter),
            Self::Storage(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for ArchiveStageError {}

impl From<StageError> for ArchiveStageError {
    fn from(error: StageError) -> Self {
        Self::Stage(error)
    }
}

impl From<MediaError> for ArchiveStageError {
    fn from(error: MediaError) -> Self {
        Self::Storage(error)
    }
}

/// Ingress facts an archive start copies from bounded history, so storage
/// preparation can run on its owner while ingress keeps retaining leases.
#[derive(Clone, Copy)]
pub(crate) struct ArchiveIngress {
    session: SessionId,
    pre_roll_ns: i64,
    audio: bool,
}

impl ArchiveIngress {
    pub(crate) fn of(monitor: &RecordingMonitor) -> Self {
        Self {
            session: monitor.session,
            pre_roll_ns: monitor.history.pre_roll_ns,
            audio: monitor.history.audio,
        }
    }

    /// The same window as [`RecordingMonitor::pre_roll_window`].
    pub(crate) fn pre_roll_start(&self, trigger: Duration) -> i64 {
        (ns(trigger) - self.pre_roll_ns).max(0)
    }
}

/// A successor allocation with its writer slot reserved off ingress.
pub(crate) struct ReservedSuccessor {
    allocation: RecordingAllocation,
    live_preview: bool,
    ticket: Arc<()>,
}

impl ReservedSuccessor {
    fn reserve(
        producer: &MediaProducer<'_>,
        allocation: RecordingAllocation,
    ) -> Result<Self, MediaError> {
        Ok(Self {
            allocation,
            live_preview: producer.has_live_preview(allocation.part.incident)?,
            ticket: producer.reserve_successor_writer(allocation.media)?,
        })
    }
}

struct ArchiveStage {
    allocation: RecordingAllocation,
    limits: RecordingLimits,
    video_ends: Vec<i64>,
    committed: Arc<AtomicBool>,
    // Writer completions consumed by ingress without storage access.
    initialized: Arc<AtomicBool>,
    committed_source: Arc<AtomicBool>,
    stopped: Arc<OnceLock<ArchiveIntake>>,
    seal: SyncSender<ArchiveSeal>,
    result: Receiver<Result<(), ArchiveStageError>>,
}

pub(crate) enum PreviewCollection {
    Pending,
    Complete,
    Cancelled,
    Full(i64),
}

pub(crate) struct ArchiveClosure {
    pub storage: Arc<Mutex<MediaStorage>>,
    pub cap_ns: i64,
    pub closed_ms: i64,
    pub requested_stop: Option<i64>,
    pub preview_mark_failed: bool,
}

#[derive(Clone, Copy)]
enum ArchiveIntake {
    Cancelled,
    Failed(StageError),
    Loss(StageLoss),
}

struct ArchiveSeal {
    end: i64,
    loss: Option<StageLoss>,
    closure: Option<ArchiveClosure>,
}

pub(crate) struct PendingArchiveSeal {
    committed: Arc<AtomicBool>,
    worker: JoinHandle<WriterResult>,
    result: Receiver<Result<(), ArchiveStageError>>,
}

impl PendingArchiveSeal {
    pub(crate) fn finished(&self) -> bool {
        self.worker.is_finished()
    }

    pub(crate) fn committed(&self) -> bool {
        self.committed.load(Ordering::Acquire)
    }

    pub(crate) fn wait(self) -> Result<(), ArchiveStageError> {
        self.worker.join().map_err(|_| StageError::Worker)??;
        self.result.recv().map_err(|_| StageError::Worker)?
    }
}

pub(super) fn archive_layout(
    allocation: RecordingAllocation,
    limits: RecordingLimits,
) -> JournalLayout {
    JournalLayout {
        incident: allocation.part.incident.get() as u64,
        part: allocation.part.id.get() as u64,
        name: allocation
            .part
            .archive_name()
            .to_string_lossy()
            .into_owned(),
        staged_bytes: limits.source + limits.journal_fragments + limits.journal_terminal,
        output_bytes: limits.output,
        fragment_limit: MAX_FRAGMENTS,
    }
}

pub(super) struct JournalLayout {
    pub incident: u64,
    pub part: u64,
    pub name: String,
    pub staged_bytes: u64,
    pub output_bytes: u64,
    pub fragment_limit: usize,
}

impl JournalLayout {
    pub(super) fn header(&self, start: i64, trigger: i64, audio: bool) -> String {
        format!(
            "part 1 {} {} {start} {trigger} {} {} {} {} {}\n",
            self.incident,
            self.part,
            u8::from(audio),
            self.name,
            self.staged_bytes,
            self.output_bytes,
            self.fragment_limit,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageError {
    InvalidReservation,
    WrongSession,
    InvalidWindow,
    PendingCoverage,
    UncertainCommit,
    Io,
    Worker,
}

impl fmt::Display for StageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidReservation => "invalid or occupied recording reservation",
            Self::WrongSession => "recording and capture belong to different sessions",
            Self::InvalidWindow => "recording selection moved backwards",
            Self::PendingCoverage => "recording endpoint has not settled",
            Self::UncertainCommit => "recording journal requires recovery before sealing",
            Self::Io => "recording staging I/O failed",
            Self::Worker => "recording staging worker failed",
        })
    }
}

impl std::error::Error for StageError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StageLossReason {
    QueueFull,
    ReservationFull,
    Revoked,
    Read,
    Write,
}

impl StageLossReason {
    fn journal_name(self) -> &'static str {
        match self {
            Self::QueueFull => "queue-full",
            Self::ReservationFull => "reservation-full",
            Self::Revoked => "revoked",
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageLoss {
    /// First fragment affected. Coverage after this point must be derived
    /// from committed fragments and the selected window.
    pub unit: UnitInfo,
    pub reason: StageLossReason,
}

#[derive(Debug)]
pub struct SealedPart {
    pub reservation: PartReservation,
    /// Compare this window against committed per-track coverage to account
    /// for missing capture or staging, even if the writer itself succeeded.
    pub selected_ns: Range<i64>,
    pub loss: Option<StageLoss>,
}

/// Selects whole closed units for one recording effect and offers them to
/// a single writer. Saturation stops admission for this part. Capture and
/// monitor polling may continue while the writer drains its accepted prefix.
pub struct PartStager {
    reservation: Option<PartReservation>,
    archive: Option<ArchiveStage>,
    recording: RecordingId,
    start_ns: i64,
    strict_start: bool,
    through_ns: i64,
    collected_through_ns: i64,
    sender: Option<SyncSender<StageInput>>,
    worker: Option<JoinHandle<WriterResult>>,
    worker_error: Option<StageError>,
    loss: Option<StageLoss>,
    submitted: HashSet<u64>,
    charged: u64,
    offset: u64,
    journal_used: u64,
}

impl PartStager {
    /// Run on the caller's recording-start effect. The reservation and
    /// selection start are durable before this returns.
    pub fn start(
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
        reservation: PartReservation,
    ) -> Result<Self, StageError> {
        Self::start_with_commit_observer(recording, monitor, trigger, reservation, |_| {})
    }

    /// Observe durable commits on the staging writer in synthetic fixtures.
    #[doc(hidden)]
    pub fn start_with_commit_observer(
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
        reservation: PartReservation,
        committed: impl FnMut(UnitInfo) + Send + 'static,
    ) -> Result<Self, StageError> {
        if recording.session() != monitor.session {
            return Err(StageError::WrongSession);
        }
        let start_ns = monitor.pre_roll_window(trigger).start;
        let trigger_ns = ns(trigger);
        let header = reservation.journal_header(start_ns, trigger_ns, monitor.history.audio);
        let charged = header.len() as u64 + SEAL_ALLOWANCE;
        validate(&reservation, charged)?;
        let directory = reservation.event_directory.join(&reservation.staging_name);
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .map_err(|error| {
                if error.kind() == io::ErrorKind::AlreadyExists {
                    StageError::InvalidReservation
                } else {
                    StageError::Io
                }
            })?;
        let result = (|| {
            let mut journal = create(&directory.join("journal"))?;
            let media = create(&directory.join("media"))?;
            File::open(&directory)?.sync_all()?;
            File::open(&reservation.event_directory)?.sync_all()?;
            durable_append(&mut journal, header.as_bytes())?;
            let (sender, receiver) = mpsc::sync_channel(reservation.queue_slots);
            let worker = thread::Builder::new()
                .name("recording-stage".into())
                .spawn(move || write_fragments(receiver, journal, media, committed))
                .map_err(|_| StageError::Worker)?;
            Ok(Self {
                reservation: Some(reservation),
                archive: None,
                recording,
                start_ns,
                strict_start: false,
                through_ns: trigger_ns,
                collected_through_ns: i64::MIN,
                sender: Some(sender),
                worker: Some(worker),
                worker_error: None,
                loss: None,
                submitted: HashSet::new(),
                charged,
                offset: 0,
                journal_used: 0,
            })
        })();
        if result.is_err() {
            // This start created the directory exclusively and has no writer.
            let _ = fs::remove_dir_all(&directory);
        }
        result
    }

    /// Admit and stage a recording directly into storage's bounded files.
    /// Use the allocation to rediscover an interrupted or sealed recording.
    pub fn start_archive(
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
        producer: &MediaProducer<'_>,
        request: ArchiveStageRequest,
    ) -> Result<Self, ArchiveStageError> {
        Self::start_archive_observed(
            recording,
            ArchiveIngress::of(monitor),
            trigger,
            producer,
            request,
            false,
            |_| {},
        )
    }

    pub(crate) fn start_archive_observed(
        recording: RecordingId,
        ingress: ArchiveIngress,
        trigger: Duration,
        producer: &MediaProducer<'_>,
        request: ArchiveStageRequest,
        rollover: bool,
        admitted: impl FnOnce(RecordingAllocation),
    ) -> Result<Self, ArchiveStageError> {
        let start = ingress.pre_roll_start(trigger);
        Self::validate_archive_start(recording, ingress, start, ns(trigger), &request)?;
        let allocation = if rollover {
            producer.reserve_service_handoff(request.start, request.limits, request.now_ms)?
        } else {
            producer.reserve_handoff(request.start, request.limits, request.now_ms)?
        };
        admitted(allocation);
        Self::open_archive(
            recording,
            ingress.audio,
            start..ns(trigger),
            false,
            producer,
            request,
            allocation,
        )
    }

    pub(crate) fn start_archive_successor(
        recording: RecordingId,
        ingress: ArchiveIngress,
        floor: i64,
        storage: Arc<Mutex<MediaStorage>>,
        request: ArchiveStageRequest,
        (allocation, confirmed): (RecordingAllocation, Option<Receiver<()>>),
        eligible: impl Fn() -> bool + Send + 'static,
    ) -> Result<Self, ArchiveStageError> {
        Self::validate_archive_start(recording, ingress, floor, floor, &request)?;
        if !eligible() {
            return Err(MediaError::Unavailable.into());
        }
        let successor = ReservedSuccessor::reserve(&MediaProducer::new(&storage), allocation)?;
        Self::spawn_successor(
            recording,
            ingress,
            floor,
            storage,
            request,
            (successor, confirmed),
            eligible,
        )
    }

    /// Start a rollover successor that the outgoing staging writer reserved,
    /// without taking the storage lock on the calling thread.
    pub(crate) fn start_reserved_successor(
        recording: RecordingId,
        ingress: ArchiveIngress,
        floor: i64,
        storage: Arc<Mutex<MediaStorage>>,
        request: ArchiveStageRequest,
        successor: ReservedSuccessor,
        eligible: impl Fn() -> bool + Send + 'static,
    ) -> Result<Self, ArchiveStageError> {
        Self::validate_archive_start(recording, ingress, floor, floor, &request)?;
        if !eligible() {
            return Err(MediaError::Unavailable.into());
        }
        Self::spawn_successor(
            recording,
            ingress,
            floor,
            storage,
            request,
            (successor, None),
            eligible,
        )
    }

    fn spawn_successor(
        recording: RecordingId,
        ingress: ArchiveIngress,
        floor: i64,
        storage: Arc<Mutex<MediaStorage>>,
        request: ArchiveStageRequest,
        (successor, confirmed): (ReservedSuccessor, Option<Receiver<()>>),
        eligible: impl Fn() -> bool + Send + 'static,
    ) -> Result<Self, ArchiveStageError> {
        let ReservedSuccessor {
            allocation,
            live_preview,
            ticket,
        } = successor;
        Self::spawn_archive(
            recording,
            floor..floor,
            true,
            ingress.audio,
            request,
            (allocation, None, live_preview),
            move |header| {
                if confirmed.is_some_and(|gate| gate.recv().is_err()) {
                    return Err((ArchiveIntake::Cancelled, ticket));
                }
                let grant = MediaProducer::new(&storage).open_successor_writer(
                    allocation.media,
                    &ticket,
                    || !eligible(),
                );
                match grant {
                    Ok(grant) => Self::initialize_archive(grant, header, || {})
                        .map_err(|_| (ArchiveIntake::Failed(StageError::Io), ticket)),
                    Err(MediaError::Unavailable) if !eligible() => {
                        Err((ArchiveIntake::Cancelled, ticket))
                    }
                    Err(_) => Err((ArchiveIntake::Failed(StageError::Io), ticket)),
                }
            },
        )
    }

    fn validate_archive_start(
        recording: RecordingId,
        ingress: ArchiveIngress,
        start: i64,
        trigger: i64,
        request: &ArchiveStageRequest,
    ) -> Result<(), StageError> {
        if recording.session() != ingress.session {
            return Err(StageError::WrongSession);
        }
        if !(start..i64::MAX / 2).contains(&trigger)
            || !(1..=MAX_QUEUE_SLOTS).contains(&request.queue_slots)
            || request.limits.journal_fragments < 512
        {
            return Err(StageError::InvalidReservation);
        }
        if let RecordingStart::OwnedPreview(preview) = request.start
            && (preview.epoch != recording.session() || preview.trigger_ns != trigger)
        {
            return Err(StageError::InvalidReservation);
        }
        Ok(())
    }

    fn open_archive(
        recording: RecordingId,
        audio: bool,
        window: Range<i64>,
        strict_start: bool,
        producer: &MediaProducer<'_>,
        request: ArchiveStageRequest,
        allocation: RecordingAllocation,
    ) -> Result<Self, ArchiveStageError> {
        let header =
            archive_layout(allocation, request.limits).header(window.start, window.end, audio);
        let grant = Self::initialize_archive(
            producer.open_handoff_writer(allocation.media)?,
            &header,
            || {
                #[cfg(test)]
                if let Some(stall) = producer.take_journal_sync_stall() {
                    stall();
                }
            },
        )?;
        let live_preview = matches!(request.start, RecordingStart::OwnedPreview(request)
            if matches!(request.custody, PreviewCustody::Live { .. }));
        Self::spawn_archive(
            recording,
            window,
            strict_start,
            audio,
            request,
            (allocation, producer.diagnostic_trace(), live_preview),
            move |_| Ok(grant),
        )
    }

    fn initialize_archive(
        mut grant: RecordingGrant,
        header: &str,
        before_sync: impl FnOnce(),
    ) -> Result<RecordingGrant, MediaError> {
        let (_, _, journal) = grant.files();
        journal.write_all(header.as_bytes())?;
        before_sync();
        journal.sync_all()?;
        grant.commit_prefixes()?;
        Ok(grant)
    }

    fn spawn_archive(
        recording: RecordingId,
        window: Range<i64>,
        strict_start: bool,
        audio: bool,
        request: ArchiveStageRequest,
        (allocation, diagnostic, live_preview): (
            RecordingAllocation,
            Option<Arc<crate::diagnostics::Trace>>,
            bool,
        ),
        initialize: impl FnOnce(&str) -> Result<RecordingGrant, (ArchiveIntake, Arc<()>)>
        + Send
        + 'static,
    ) -> Result<Self, ArchiveStageError> {
        let (start_ns, trigger_ns) = (window.start, window.end);
        let header = archive_layout(allocation, request.limits).header(start_ns, trigger_ns, audio);
        let journal_used = header.len() as u64;
        let (sender, receiver) = mpsc::sync_channel(request.queue_slots);
        let (seal, sealing) = mpsc::sync_channel::<ArchiveSeal>(1);
        let (report, result) = mpsc::sync_channel(1);
        let committed = Arc::new(AtomicBool::new(false));
        let writer_committed = Arc::clone(&committed);
        let stopped = Arc::new(OnceLock::new());
        let writer_stopped = Arc::clone(&stopped);
        let initialized = Arc::new(AtomicBool::new(false));
        let writer_initialized = Arc::clone(&initialized);
        let committed_source = Arc::new(AtomicBool::new(false));
        let writer_source = Arc::clone(&committed_source);
        let worker = thread::Builder::new()
            .name("recording-stage".into())
            .spawn(move || {
                let (mut grant, _ticket, init_error) = match initialize(&header) {
                    Ok(grant) => {
                        writer_initialized.store(true, Ordering::Release);
                        (Some(grant), None, None)
                    }
                    Err((outcome, ticket)) => {
                        let _ = writer_stopped.set(outcome);
                        let error = match outcome {
                            ArchiveIntake::Cancelled => None,
                            ArchiveIntake::Failed(error) => Some(error),
                            ArchiveIntake::Loss(_) => unreachable!("initialization has no media"),
                        };
                        (None, Some(ticket), error)
                    }
                };
                let (loss, write_error) = if let Some(grant) = &mut grant {
                    let result = write_archive_fragments(
                        &receiver,
                        grant,
                        live_preview,
                        &writer_stopped,
                        |info, coverage| {
                            if info.bytes != 0 {
                                writer_source.store(true, Ordering::Release);
                            }
                            if let Some(trace) = &diagnostic {
                                trace.committed(allocation, info, coverage);
                            }
                        },
                    );
                    writer_committed.store(grant.has_committed_source(), Ordering::Release);
                    match result {
                        Ok(loss) => (loss, None),
                        Err(error) => {
                            // Report the failure now, but keep the grant for
                            // the stop below and leave the suffix unsealed.
                            let _ = writer_stopped.set(ArchiveIntake::Failed(error));
                            (None, Some(error))
                        }
                    }
                } else {
                    (None, None)
                };
                drop(receiver);
                if let Ok(seal) = sealing.recv() {
                    let sealed = (|| {
                        let preview_mark_failed = seal
                            .closure
                            .as_ref()
                            .is_some_and(|closure| closure.preview_mark_failed);
                        if let Some(closure) = seal.closure {
                            let producer = MediaProducer::new(&closure.storage);
                            let close = || {
                                producer.set_handoff_closure(
                                    allocation.media,
                                    closure.cap_ns,
                                    closure.closed_ms,
                                    closure.requested_stop,
                                )
                            };
                            if let Err(error) = close() {
                                let (Some(stop), Some(grant)) =
                                    (closure.requested_stop, &mut grant)
                                else {
                                    return Err(error.into());
                                };
                                // Hold the grant until the stop or its journal
                                // fence is durable, also through a graceful
                                // teardown, whose join stays pending while
                                // neither is writable. Forced termination is
                                // left to crash recovery.
                                loop {
                                    match grant.fence_handoff_stop(stop) {
                                        Ok(()) => return Err(error.into()),
                                        Err(_) => thread::sleep(FENCE_RETRY),
                                    }
                                    if close().is_ok() {
                                        break;
                                    }
                                }
                            }
                        }
                        if write_error.is_none()
                            && let Some(grant) = &mut grant
                        {
                            let record = seal_record(seal.end, loss.or(seal.loss));
                            grant.seal_handoff(record.as_bytes())?;
                        }
                        if preview_mark_failed {
                            return Err(MediaError::File.into());
                        }
                        init_error
                            .or(write_error)
                            .map_or(Ok(()), |error| Err(error.into()))
                    })();
                    drop(grant);
                    let _ = report.send(sealed);
                }
                write_error.map_or(Ok(loss), Err)
            })
            .map_err(|_| StageError::Worker)?;
        Ok(Self {
            reservation: None,
            archive: Some(ArchiveStage {
                allocation,
                limits: request.limits,
                video_ends: Vec::new(),
                committed,
                initialized,
                committed_source,
                stopped,
                seal,
                result,
            }),
            recording,
            start_ns,
            strict_start,
            through_ns: trigger_ns,
            collected_through_ns: i64::MIN,
            sender: Some(sender),
            worker: Some(worker),
            worker_error: None,
            loss: None,
            submitted: HashSet::new(),
            charged: 0,
            offset: 0,
            journal_used,
        })
    }

    pub fn archive_allocation(&self) -> Option<RecordingAllocation> {
        self.archive.as_ref().map(|stage| stage.allocation)
    }

    /// `Some(true)` once the writer established storage and its journal
    /// header, `Some(false)` if initialization stopped, `None` while pending.
    pub(crate) fn archive_ready(&self) -> Option<bool> {
        let stage = self.archive.as_ref()?;
        if stage.initialized.load(Ordering::Acquire) {
            Some(true)
        } else {
            stage.stopped.get().map(|_| false)
        }
    }

    /// Whether the writer durably committed source media for this part.
    pub(crate) fn committed_source(&self) -> bool {
        self.archive
            .as_ref()
            .is_some_and(|stage| stage.committed_source.load(Ordering::Acquire))
    }

    // A queued GOP can end after a refused AAC packet. Resume at an earlier
    // closed boundary so that packet still intersects the successor window.
    pub(crate) fn pressure_cut(&self, refused_at: i64) -> i64 {
        self.archive
            .as_ref()
            .expect("archive stage")
            .video_ends
            .iter()
            .copied()
            .filter(|&end| end <= refused_at)
            .max()
            .unwrap_or(self.start_ns)
    }

    /// Offer newly settled units up to the requested media time. Call while
    /// polling the monitor and pass the stabilization timestamp as the last
    /// selection boundary for a normal stop. Whole units may straddle either
    /// boundary. No archive I/O or media copies run on the collecting thread.
    pub fn collect(
        &mut self,
        monitor: &RecordingMonitor,
        through: Duration,
    ) -> Result<Option<StageLoss>, StageError> {
        self.collect_before(monitor, through, i64::MAX, false)
    }

    pub(crate) fn archive_intake_cancelled(&self) -> bool {
        matches!(self.archive_intake(), Some(ArchiveIntake::Cancelled))
    }

    fn archive_intake(&self) -> Option<ArchiveIntake> {
        self.archive
            .as_ref()
            .and_then(|stage| stage.stopped.get())
            .copied()
    }

    fn stopped_collection(
        &mut self,
        stopped: ArchiveIntake,
    ) -> Result<Option<StageLoss>, StageError> {
        self.collected_through_ns = self.through_ns;
        match stopped {
            ArchiveIntake::Cancelled => Ok(None),
            ArchiveIntake::Failed(error) => Err(error),
            ArchiveIntake::Loss(loss) => {
                self.loss = Some(loss);
                Ok(Some(loss))
            }
        }
    }

    pub(crate) fn collect_before(
        &mut self,
        monitor: &RecordingMonitor,
        through: Duration,
        before: i64,
        retry_on_full: bool,
    ) -> Result<Option<StageLoss>, StageError> {
        if monitor.session != self.recording.session() {
            return Err(StageError::WrongSession);
        }
        self.select_through(through)?;
        if let Some(stopped) = self.archive_intake() {
            return self.stopped_collection(stopped);
        }
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
        {
            self.join_writer()?;
        }
        if let Some(error) = self.worker_error {
            return Err(error);
        }
        if self.loss.is_some() {
            return Ok(self.loss);
        }
        let through = self.through_ns.min(monitor.history.settled_through_ns);
        for unit in monitor.retained() {
            let info = unit.lease.info();
            let start = info.timing.presentation_ns;
            if start >= through.min(before) {
                break;
            }
            // Keep the adjacent priming unit, when present, for the first
            // playable AAC packet. It contributes no coverage of its own.
            let intersects = match info.codec {
                Codec::H264 { format, .. } if self.strict_start => {
                    super::mp4::gop_at_or_after(start, format.frames_per_second, self.start_ns)
                }
                Codec::AacLc {
                    format, priming, ..
                } if priming > 0 => {
                    let duration = nanos(i64::from(priming), i64::from(format.sample_rate_hz));
                    start + duration >= self.start_ns
                }
                _ => playable_end(info) > self.start_ns,
            };
            if !intersects {
                continue;
            }
            let key = unit.lease.session_ordinal();
            if self.submitted.contains(&key) {
                continue;
            }
            let range = unit.coverage.clone().unwrap_or_default();
            let intent = intent_record(info, self.offset, range.start, range.end);
            let commit = format!("commit {}\n", self.offset);
            let journal_bytes = (intent.len() + commit.len()) as u64;
            let charge = info.bytes + journal_bytes;
            let full = if let Some(reservation) = &self.reservation {
                charge > reservation.staged_bytes - self.charged
                    || self.submitted.len() == reservation.fragment_limit
            } else {
                let limits = self.archive.as_ref().unwrap().limits;
                info.bytes > limits.source - self.offset
                    || journal_bytes > limits.journal_fragments - self.journal_used
                    || self.submitted.len() == MAX_FRAGMENTS
            };
            if full {
                self.loss = Some(StageLoss {
                    unit: info,
                    reason: StageLossReason::ReservationFull,
                });
                break;
            }
            let fragment = Fragment {
                lease: Arc::clone(&unit.lease),
                coverage: range,
                intent,
                commit,
            };
            let Some(sender) = &self.sender else {
                return Err(StageError::Worker);
            };
            match sender.try_send(StageInput::Media(fragment)) {
                Ok(()) => {
                    if let Some(archive) = &mut self.archive
                        && let Codec::H264 { format, frames, .. } = info.codec
                    {
                        let end = super::mp4::gop_end(start, format.frames_per_second, frames);
                        archive.video_ends.push(end);
                    }
                    self.submitted.insert(key);
                    self.charged += charge;
                    self.offset += info.bytes;
                    self.journal_used += journal_bytes;
                }
                Err(TrySendError::Full(_)) => {
                    if let Some(stopped) = self.archive_intake() {
                        return self.stopped_collection(stopped);
                    }
                    let loss = StageLoss {
                        unit: info,
                        reason: StageLossReason::QueueFull,
                    };
                    if retry_on_full {
                        // Keep the unit eligible in bounded capture history
                        // while the writer drains its queue.
                        return Ok(Some(loss));
                    }
                    self.loss = Some(loss);
                    break;
                }
                Err(TrySendError::Disconnected(_)) => {
                    if let Some(stopped) = self.archive_intake() {
                        return self.stopped_collection(stopped);
                    }
                    if self.archive.is_some() {
                        return Err(StageError::Worker);
                    }
                    self.join_writer()?;
                    break;
                }
            }
        }
        if let Some(stopped) = self.archive_intake() {
            return self.stopped_collection(stopped);
        }
        if self.loss.is_none() && !monitor.capture.leases_revoked() {
            self.collected_through_ns = through.min(before);
        }
        Ok(self.loss)
    }

    #[cfg(test)]
    pub(crate) fn exhaust_journal(&mut self) {
        self.archive
            .as_mut()
            .expect("archive stager")
            .limits
            .journal_fragments = self.journal_used;
    }

    pub(crate) fn reservation_full(&self) -> bool {
        self.loss
            .is_some_and(|loss| loss.reason == StageLossReason::ReservationFull)
    }

    /// Keep a quiet archive's guarded writer feeding the preview window.
    /// The caller still seals the original at its fixed archive endpoint.
    pub(crate) fn collect_preview_window(
        &mut self,
        monitor: &RecordingMonitor,
        through: Duration,
        stopped: bool,
    ) -> Result<PreviewCollection, StageError> {
        let target = ns(through).max(self.through_ns);
        let through = Duration::from_nanos(target as u64);
        let loss = self.collect_before(monitor, through, i64::MAX, !stopped)?;
        match loss {
            _ if self.archive_intake_cancelled() => Ok(PreviewCollection::Cancelled),
            Some(loss) if !stopped && loss.reason == StageLossReason::ReservationFull => Ok(
                PreviewCollection::Full(self.pressure_cut(loss.unit.timing.presentation_ns)),
            ),
            Some(loss) if stopped || loss.reason != StageLossReason::QueueFull => {
                Err(StageError::InvalidWindow)
            }
            _ if self.collected_through(target) => Ok(PreviewCollection::Complete),
            _ => Ok(PreviewCollection::Pending),
        }
    }

    pub(crate) fn prepare_rollover(
        &self,
        storage: Arc<Mutex<MediaStorage>>,
        parent: ArchiveParent,
        now_ms: i64,
        limits: RecordingLimits,
        eligible: impl Fn() -> bool + Send + 'static,
    ) -> Result<Option<ArchiveLinkReply>, StageError> {
        if self.archive.is_none() {
            return Err(StageError::InvalidReservation);
        }
        let (reply, result) = mpsc::sync_channel(1);
        let work = StageInput::Link(LinkRequest {
            storage,
            parent,
            now_ms,
            limits,
            eligible: Box::new(eligible),
            reply,
        });
        match self
            .sender
            .as_ref()
            .ok_or(StageError::Worker)?
            .try_send(work)
        {
            Ok(()) => Ok(Some(result)),
            Err(TrySendError::Full(_)) => Ok(None),
            Err(TrySendError::Disconnected(_)) => Err(StageError::Worker),
        }
    }

    /// During normal finalization keep polling and collecting at the fixed
    /// stabilization timestamp until it settles or the writer reports loss.
    pub fn ready_to_seal(&self) -> bool {
        self.collected_through_ns == self.through_ns || self.loss.is_some()
    }

    pub(crate) fn collected_through(&self, end_ns: i64) -> bool {
        self.loss.is_none()
            && self.archive_intake().is_none()
            && self.collected_through_ns >= end_ns
    }

    /// Seal the last collected selection after normal-stop readiness.
    pub fn seal(self) -> Result<SealedPart, StageError> {
        if !self.ready_to_seal() {
            return Err(StageError::PendingCoverage);
        }
        self.finish()
    }

    /// Seal the accepted prefix when capture cannot supply further coverage.
    pub fn seal_interrupted(mut self, through: Duration) -> Result<SealedPart, StageError> {
        self.select_through(through)?;
        self.finish()
    }

    /// Seal storage-owned staging. For source interruption give the known
    /// endpoint, or leave the stager unsealed for interrupted replay.
    pub fn seal_archive(
        mut self,
        interrupted_through: Option<Duration>,
    ) -> Result<RecordingAllocation, ArchiveStageError> {
        if self.archive.is_none() {
            return Err(StageError::InvalidReservation.into());
        }
        if let Some(through) = interrupted_through {
            self.select_through(through)?;
        } else if !self.ready_to_seal() {
            return Err(StageError::PendingCoverage.into());
        }
        let allocation = self
            .archive_allocation()
            .ok_or(StageError::InvalidReservation)?;
        let cut = self.through_ns;
        self.close_archive(cut, None)?.wait()?;
        Ok(allocation)
    }

    pub(crate) fn close_archive(
        mut self,
        cut: i64,
        closure: Option<ArchiveClosure>,
    ) -> Result<PendingArchiveSeal, ArchiveStageError> {
        let end = cut.max(self.start_ns);
        let archive = self.archive.take().ok_or(StageError::InvalidReservation)?;
        let worker = self.worker.take().ok_or(StageError::Worker)?;
        let _ = archive.seal.send(ArchiveSeal {
            end,
            loss: self.loss,
            closure,
        });
        self.sender.take();
        Ok(PendingArchiveSeal {
            worker,
            result: archive.result,
            committed: archive.committed,
        })
    }

    pub(crate) fn abandon_archive(mut self) -> PendingArchiveSeal {
        let archive = self.archive.take().expect("archive stage");
        self.sender.take();
        PendingArchiveSeal {
            worker: self.worker.take().expect("archive staging worker"),
            result: archive.result,
            committed: archive.committed,
        }
    }

    fn finish(mut self) -> Result<SealedPart, StageError> {
        self.join_writer()?;
        let reservation = self
            .reservation
            .take()
            .ok_or(StageError::InvalidReservation)?;
        let directory = reservation.event_directory.join(&reservation.staging_name);
        let record = seal_record(self.through_ns, self.loss);
        let temporary = directory.join("seal.tmp");
        durable_append(&mut create(&temporary)?, record.as_bytes())?;
        fs::rename(temporary, directory.join("seal"))?;
        File::open(directory)?.sync_all()?;
        Ok(SealedPart {
            reservation,
            selected_ns: self.start_ns..self.through_ns,
            loss: self.loss,
        })
    }

    fn select_through(&mut self, through: Duration) -> Result<(), StageError> {
        let through_ns = ns(through);
        if through_ns < self.through_ns {
            return Err(StageError::InvalidWindow);
        }
        self.through_ns = through_ns;
        Ok(())
    }

    fn join_writer(&mut self) -> Result<(), StageError> {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            match worker.join() {
                Ok(Ok(Some(loss))) => self.loss = Some(loss),
                Ok(Ok(None)) => {}
                Ok(Err(error)) => self.worker_error = Some(error),
                Err(_) => self.worker_error = Some(StageError::Worker),
            }
        }
        self.worker_error.map_or(Ok(()), Err)
    }
}

fn seal_record(end: i64, loss: Option<StageLoss>) -> String {
    let mut record = format!("end {end}\n");
    if let Some(loss) = loss {
        use fmt::Write as _;
        writeln!(
            record,
            "loss {} {} {} {}",
            loss.reason.journal_name(),
            if matches!(loss.unit.codec, Codec::H264 { .. }) {
                "video"
            } else {
                "audio"
            },
            loss.unit.timing.presentation_ns,
            playable_end(loss.unit)
        )
        .expect("formatting into a string");
    }
    debug_assert!(record.len() as u64 <= SEAL_ALLOWANCE);
    record
}

impl Drop for PartStager {
    fn drop(&mut self) {
        self.archive.take();
        let _ = self.join_writer();
    }
}

impl From<io::Error> for StageError {
    fn from(_: io::Error) -> Self {
        Self::Io
    }
}

pub(super) fn validate_bounds(reservation: &PartReservation) -> Result<(), StageError> {
    let name = |name: &str| {
        !matches!(name, "" | "." | "..")
            && name.len() <= 128
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
    };
    if reservation.incident_id == 0
        || reservation.part_id == 0
        || !name(&reservation.staging_name)
        || !name(&reservation.publication_name)
        || reservation.staging_name == reservation.publication_name
        || !(1..=MAX_QUEUE_SLOTS).contains(&reservation.queue_slots)
        || !(1..=MAX_FRAGMENTS).contains(&reservation.fragment_limit)
        || reservation.publication_bytes == 0
        || !reservation.event_directory.is_absolute()
        || reservation
            .event_directory
            .as_os_str()
            .as_encoded_bytes()
            .len()
            >= 4096
    {
        return Err(StageError::InvalidReservation);
    }
    Ok(())
}

pub(super) fn validate_location(reservation: &PartReservation) -> Result<(), StageError> {
    validate_bounds(reservation)?;
    if fs::canonicalize(&reservation.event_directory)? != reservation.event_directory
        || !reservation.event_directory.is_dir()
    {
        return Err(StageError::InvalidReservation);
    }
    Ok(())
}

pub(super) fn cleanup_name(reservation: &PartReservation) -> String {
    // '~' is outside the reservation alphabet, including in base journals.
    format!(".reclaim~{}", reservation.staging_name)
}

fn validate(reservation: &PartReservation, charged: u64) -> Result<(), StageError> {
    validate_location(reservation)?;
    if charged > reservation.staged_bytes
        || reservation
            .event_directory
            .join(cleanup_name(reservation))
            .symlink_metadata()
            .is_ok()
    {
        return Err(StageError::InvalidReservation);
    }
    match fs::symlink_metadata(
        reservation
            .event_directory
            .join(&reservation.publication_name),
    ) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Ok(_) => Err(StageError::InvalidReservation),
        Err(error) => Err(error.into()),
    }
}

pub(super) fn create(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

struct Fragment {
    lease: Arc<MediaLease>,
    coverage: std::ops::Range<i64>,
    intent: String,
    commit: String,
}

enum StageInput {
    Media(Fragment),
    Link(LinkRequest),
}

struct LinkRequest {
    storage: Arc<Mutex<MediaStorage>>,
    parent: ArchiveParent,
    now_ms: i64,
    limits: RecordingLimits,
    eligible: Box<dyn Fn() -> bool + Send>,
    reply: SyncSender<Result<Option<ReservedSuccessor>, MediaError>>,
}

impl LinkRequest {
    fn run(self) {
        let producer = MediaProducer::new(&self.storage);
        // A successor writer that cannot be reserved defers to the capacity
        // retry, as a failed successor start does.
        let result = producer
            .prepare_rollover(self.parent)
            .and_then(|()| {
                producer.reserve_rollover_if(self.parent, self.limits, self.now_ms, self.eligible)
            })
            .map(|next| ReservedSuccessor::reserve(&producer, next).ok());
        let _ = self.reply.send(result);
    }
}

// The journal is versioned by the part header. Each complete newline-
// terminated intent gives the media offset and length, clock and codec
// metadata, and the credited coverage span. Only a matching complete commit
// grants coverage. An unmatched intent describes an interrupted fragment.
fn intent_record(unit: UnitInfo, offset: u64, start: i64, end: i64) -> String {
    use fmt::Write as _;
    let timing = unit.timing;
    let mut record = format!(
        "intent {offset} {} {} {} {} {} {start} {end}",
        unit.bytes,
        timing.generation,
        timing.presentation_ns,
        timing.decode_ns,
        ns(timing.playable_duration),
    );
    match unit.codec {
        Codec::H264 { format, frames, .. } => writeln!(
            record,
            " h264-idr {} {} {} {frames}",
            format.width, format.height, format.frames_per_second
        ),
        Codec::AacLc {
            format,
            samples,
            priming,
            padding,
        } => writeln!(
            record,
            " aac-lc {} {samples} {priming} {padding}",
            format.sample_rate_hz
        ),
    }
    .expect("formatting into a string");
    record
}

pub(super) trait StageFile: Write {
    fn sync(&self) -> io::Result<()>;
}

impl StageFile for File {
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}

impl StageFile for MediaWriter {
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}

impl StageFile for JournalWriter {
    fn sync(&self) -> io::Result<()> {
        self.sync_all()
    }
}

fn durable_append(file: &mut impl StageFile, data: &[u8]) -> io::Result<()> {
    file.write_all(data)?;
    file.sync()
}

fn write_fragments(
    receiver: Receiver<StageInput>,
    mut journal: File,
    mut media: File,
    mut committed: impl FnMut(UnitInfo),
) -> WriterResult {
    let mut buffer = [0; 64 * 1024];
    for input in receiver {
        let StageInput::Media(fragment) = input else {
            return Err(StageError::InvalidReservation);
        };
        let info = fragment.lease.info();
        let write = write_fragment(
            &mut journal,
            &mut media,
            &fragment.intent,
            &fragment.commit,
            |media| {
                copy_media(media, info.bytes, &mut buffer, |offset, bytes| {
                    fragment.lease.read_at(offset, bytes)
                })
            },
            File::sync_all,
        )?;
        if let Some(reason) = write {
            return Ok(Some(StageLoss { unit: info, reason }));
        }
        drop(fragment);
        committed(info);
    }
    Ok(None)
}

pub(super) fn write_fragment<J: StageFile, S: StageFile>(
    journal: &mut J,
    media: &mut S,
    intent: &str,
    commit: &str,
    copy: impl FnOnce(&mut S) -> Result<(), StageLossReason>,
    sync_commit: impl FnOnce(&J) -> io::Result<()>,
) -> Result<Option<StageLossReason>, StageError> {
    if durable_append(journal, intent.as_bytes()).is_err() {
        return Ok(Some(StageLossReason::Write));
    }
    // Leave the durable intent in place if a lease or write fails midway.
    if let Err(reason) = copy(media) {
        return Ok(Some(reason));
    }
    if media.sync().is_err() {
        return Ok(Some(StageLossReason::Write));
    }
    // The full line may survive an error here. Leave the part unsealed
    // so recovery can use the journal without a conflicting loss record.
    journal
        .write_all(commit.as_bytes())
        .and_then(|()| sync_commit(journal))
        .map_err(|_| StageError::UncertainCommit)?;
    Ok(None)
}

fn write_archive_fragments(
    receiver: &Receiver<StageInput>,
    grant: &mut RecordingGrant,
    live_preview: bool,
    stopped: &OnceLock<ArchiveIntake>,
    committed: impl Fn(UnitInfo, std::ops::Range<i64>),
) -> WriterResult {
    let mut buffer = [0; 64 * 1024];
    let mut pending = None;
    let mut writer_loss = None;
    while let Ok(input) = pending.take().map_or_else(|| receiver.recv(), Ok) {
        let fragment = match input {
            StageInput::Media(fragment) => fragment,
            StageInput::Link(request) => {
                request.run();
                continue;
            }
        };
        if writer_loss.is_some() {
            // Drop queued media after a clean loss, but keep accepting links
            // until the collector closes the part at its chosen cut.
            continue;
        }
        if live_preview {
            // Keep link effects ordered with the checkpoint that precedes
            // them. One append guard can settle a bounded group of packets.
            const LIVE_BATCH: usize = 8;
            let mut fragments = Vec::with_capacity(LIVE_BATCH);
            fragments.push(fragment);
            for _ in 1..LIVE_BATCH {
                match receiver.try_recv() {
                    Ok(StageInput::Media(fragment)) => fragments.push(fragment),
                    Ok(link) => {
                        pending = Some(link);
                        break;
                    }
                    Err(_) => break,
                }
            }
            let loss = grant
                .append_live_fragments(fragments.iter().map(|fragment| {
                    (
                        fragment.lease.info().bytes,
                        fragment.intent.as_bytes(),
                        fragment.commit.as_bytes(),
                        |offset: u64, bytes: &mut [u8]| fragment.lease.read_at(offset, bytes),
                    )
                }))
                .map_err(|_| StageError::UncertainCommit)?;
            if let Some(reason) = loss {
                // A failed batch leaves every fragment in it uncommitted.
                let loss = StageLoss {
                    unit: fragments[0].lease.info(),
                    reason,
                };
                let _ = stopped.set(ArchiveIntake::Loss(loss));
                writer_loss = Some(loss);
                continue;
            }
            for fragment in fragments {
                committed(fragment.lease.info(), fragment.coverage);
            }
            continue;
        }

        let info = fragment.lease.info();
        let (source, _, journal) = grant.files();
        let loss = write_fragment(
            journal,
            source,
            &fragment.intent,
            &fragment.commit,
            |source| {
                copy_media(source, info.bytes, &mut buffer, |offset, bytes| {
                    fragment.lease.read_at(offset, bytes)
                })
            },
            StageFile::sync,
        )?;
        if let Some(reason) = loss {
            return Ok(Some(StageLoss { unit: info, reason }));
        }
        grant
            .commit_prefixes()
            .map_err(|_| StageError::UncertainCommit)?;
        committed(info, fragment.coverage);
    }
    Ok(writer_loss)
}

fn copy_media(
    media: &mut impl Write,
    len: u64,
    buffer: &mut [u8],
    mut read_at: impl FnMut(u64, &mut [u8]) -> io::Result<usize>,
) -> Result<(), StageLossReason> {
    let mut offset = 0;
    while offset < len {
        let size = (len - offset).min(buffer.len() as u64) as usize;
        let count = read_at(offset, &mut buffer[..size]).map_err(|error| {
            if error.kind() == io::ErrorKind::BrokenPipe {
                StageLossReason::Revoked
            } else {
                StageLossReason::Read
            }
        })?;
        if count == 0 {
            return Err(StageLossReason::Read);
        }
        media
            .write_all(&buffer[..count])
            .map_err(|_| StageLossReason::Write)?;
        offset += count as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

    fn test_directory() -> PathBuf {
        let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "stage-test-{}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
        fs::create_dir_all(&directory).unwrap();
        directory
    }

    fn recording_id() -> RecordingId {
        use crate::orchestrator::{
            DesiredState, EffectOutcome, MediaCompletion, MediaEffect, Orchestrator,
        };

        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, &[])
        else {
            panic!("expected acquisition");
        };
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
            panic!("expected start");
        };
        recording
    }

    fn test_settings(directory: &Path) -> crate::config::Settings {
        crate::config::Settings::parse(
            &include_str!("../../config.example.toml")
                .replace("/data/", &format!("{}/", directory.display()))
                .replace(
                    "min_archive_free_bytes = 10000000000",
                    "min_archive_free_bytes = 1",
                )
                .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                .replace("delivery_routes = []", "delivery_routes = [2001]"),
        )
        .unwrap()
    }

    fn request(start: RecordingStart) -> ArchiveStageRequest {
        ArchiveStageRequest {
            start,
            limits: RecordingLimits {
                source: 4096,
                output: 4096,
                journal_fragments: 512,
                journal_terminal: SEAL_ALLOWANCE,
            },
            now_ms: 1,
            queue_slots: 1,
        }
    }

    #[test]
    fn live_batch_reservation_loss_seals_with_the_requested_stop() {
        let directory = test_directory();
        let settings = test_settings(&directory);
        let storage = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
        let producer = MediaProducer::new(&storage);
        let first = request(RecordingStart::Incident { triggered_at_ms: 1 });
        let allocation = producer
            .reserve_handoff(first.start, first.limits, 1)
            .unwrap();
        let grant = producer.open_handoff_writer(allocation.media).unwrap();
        let limits = first.limits;
        let recording = recording_id();
        let mut monitor =
            RecordingMonitor::for_ingress(recording.session(), &settings, Duration::ZERO);
        let mut stage = PartStager::spawn_archive(
            recording,
            0..0,
            false,
            true,
            first,
            (allocation, None, true),
            move |header| Ok(PartStager::initialize_archive(grant, header, || {}).unwrap()),
        )
        .unwrap();
        monitor.history.settled_through_ns = 100;
        stage
            .collect_before(&monitor, Duration::from_nanos(100), 50, true)
            .unwrap();
        assert!(stage.collected_through(50));
        assert!(!stage.collected_through(100));
        assert!(
            stage
                .sender
                .as_ref()
                .unwrap()
                .send(StageInput::Media(Fragment {
                    lease: Arc::new(MediaLease::empty_fixture()),
                    coverage: 0..0,
                    intent: "x".repeat(513),
                    commit: "commit 0\n".into(),
                }))
                .is_ok()
        );
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let loss = loop {
            if let Some(loss) = stage.collect(&monitor, Duration::from_nanos(100)).unwrap() {
                break loss;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "writer did not report loss"
            );
            thread::yield_now();
        };
        assert_eq!(
            loss,
            StageLoss {
                unit: MediaLease::empty_fixture().info(),
                reason: StageLossReason::ReservationFull,
            }
        );
        assert!(stage.ready_to_seal());
        assert!(!stage.collected_through(100));
        let cut = stage.pressure_cut(loss.unit.timing.presentation_ns);
        let link = stage
            .prepare_rollover(
                Arc::clone(&storage),
                ArchiveParent { allocation, cut },
                2,
                limits,
                || true,
            )
            .unwrap()
            .unwrap();
        assert!(matches!(
            link.recv_timeout(Duration::from_secs(2)).unwrap(),
            Ok(_) | Err(MediaError::Pressure)
        ));
        assert_eq!(
            producer.rollover(allocation.media).unwrap().unwrap().cut,
            cut
        );
        stage
            .close_archive(
                100,
                Some(ArchiveClosure {
                    storage: Arc::clone(&storage),
                    cap_ns: 1000,
                    closed_ms: 2,
                    requested_stop: Some(100),
                    preview_mark_failed: false,
                }),
            )
            .unwrap()
            .wait()
            .unwrap();

        assert_eq!(
            producer.requested_recording_stop(allocation.media).unwrap(),
            Some(100)
        );
        let handoff = producer.begin_handoff(allocation.media).unwrap();
        let inputs = handoff.inputs().unwrap().unwrap();
        assert_eq!(inputs.source_end, 0);
        assert_eq!(
            inputs.seal.as_deref(),
            Some("end 100\nloss reservation-full audio 0 0\n")
        );
        drop(handoff);
        producer
            .rollover_outcome(allocation.media, cut, true)
            .unwrap();
        let parent = ArchiveParent { allocation, cut };
        let (next, floor) = producer.rollover_admission(parent).unwrap().unwrap();
        let (confirm, gate) = mpsc::channel();
        let start = |gate, moving: Arc<AtomicBool>| {
            PartStager::start_archive_successor(
                recording,
                ArchiveIngress::of(&monitor),
                floor,
                Arc::clone(&storage),
                request(RecordingStart::Successor(next.part.incident)),
                (next, gate),
                move || moving.load(Ordering::Acquire),
            )
            .unwrap()
        };
        let moving = Arc::new(AtomicBool::new(true));
        let pending = start(Some(gate), Arc::clone(&moving));
        drop(confirm);
        let _ = pending.abandon_archive().wait();
        assert_eq!(
            producer.rollover_admission(parent).unwrap(),
            Some((next, floor))
        );

        let motion = Arc::clone(&moving);
        storage
            .lock()
            .unwrap()
            .stall_next_successor_init(move || motion.store(false, Ordering::Release));
        let mut tail = start(None, moving);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !tail.archive_intake_cancelled() {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        let end = Duration::from_secs(u64::from(crate::config::PREVIEW_SECONDS));
        monitor.history.settled_through_ns = ns(end);
        assert!(matches!(
            tail.collect_preview_window(&monitor, end, false),
            Ok(PreviewCollection::Cancelled)
        ));
        tail.close_archive(ns(end), None).unwrap().wait().unwrap();
        assert!(producer.reserve_successor_writer(next.media).is_ok());
        drop(storage);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn fragment_failure_holds_the_grant_until_the_requested_stop_is_fenced() {
        let directory = test_directory();
        let settings = test_settings(&directory);
        let storage = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
        let producer = MediaProducer::new(&storage);
        let first = request(RecordingStart::Incident { triggered_at_ms: 1 });
        let allocation = producer
            .reserve_handoff(first.start, first.limits, 1)
            .unwrap();
        let media = allocation.media;
        let grant = producer.open_handoff_writer(media).unwrap();
        let recording = recording_id();
        let monitor = RecordingMonitor::for_ingress(recording.session(), &settings, Duration::ZERO);
        let mut stage = PartStager::spawn_archive(
            recording,
            0..0,
            false,
            true,
            first,
            (allocation, None, false),
            move |header| Ok(PartStager::initialize_archive(grant, header, || {}).unwrap()),
        )
        .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while stage.archive_ready() != Some(true) {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        let db = rusqlite::Connection::open(directory.join("state/surveillance.db")).unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        // Reject the prefix commit after the fragment, then both the durable
        // stop and its fallback closure.
        db.execute_batch(
            "CREATE TRIGGER reject_prefix BEFORE UPDATE OF replay_source_bytes ON media
             BEGIN SELECT RAISE(FAIL, 'refuse prefix'); END;
             CREATE TRIGGER reject_stop BEFORE UPDATE OF recording_stop_ns ON media
             BEGIN SELECT RAISE(FAIL, 'refuse stop'); END;",
        )
        .unwrap();
        storage.lock().unwrap().fail_stop_fences(usize::MAX);
        stage
            .sender
            .as_ref()
            .unwrap()
            .send(StageInput::Media(Fragment {
                lease: Arc::new(MediaLease::empty_fixture()),
                coverage: 0..0,
                intent: "intent 0\n".into(),
                commit: "commit 0\n".into(),
            }))
            .unwrap();
        // The failure is reported while the writer still holds its grant.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while stage.collect(&monitor, Duration::ZERO) != Err(StageError::UncertainCommit) {
            assert!(std::time::Instant::now() < deadline);
            thread::yield_now();
        }
        assert!(storage.lock().unwrap().writer_held(media));

        let seal = stage
            .close_archive(
                100,
                Some(ArchiveClosure {
                    storage: Arc::clone(&storage),
                    cap_ns: 1000,
                    closed_ms: 2,
                    requested_stop: Some(100),
                    preview_mark_failed: false,
                }),
            )
            .unwrap();
        let sealed = || -> i64 {
            db.query_row("SELECT seal_bytes FROM media", [], |row| row.get(0))
                .unwrap()
        };
        /// Clears the fence fault on every exit, so a failed assertion
        /// does not leave the scoped teardown retrying forever.
        struct ClearFenceFault<'a>(&'a Mutex<MediaStorage>);

        impl Drop for ClearFenceFault<'_> {
            fn drop(&mut self) {
                self.0
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .fail_stop_fences(0);
            }
        }

        thread::scope(|scope| {
            let teardown = scope.spawn(|| seal.wait());
            let fault = ClearFenceFault(&storage);
            // Graceful teardown stays pending with the grant held while
            // neither the stop nor its journal fence is writable.
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while storage.lock().unwrap().stop_fence_faults() == usize::MAX {
                assert!(std::time::Instant::now() < deadline);
                thread::yield_now();
            }
            assert!(!teardown.is_finished());
            assert!(storage.lock().unwrap().writer_held(media));
            drop(fault);
            // The fenced writer keeps its write failure and stays unsealed.
            assert!(teardown.join().unwrap().is_err());
        });
        assert!(!storage.lock().unwrap().writer_held(media));
        assert_eq!(sealed(), 0);
        // Restart restores the journaled stop as the replay fence.
        drop(storage);
        db.execute_batch("DROP TRIGGER reject_prefix; DROP TRIGGER reject_stop;")
            .unwrap();
        let storage = MediaStorage::open(&settings).unwrap();
        assert!(storage.has_pending_rollover_stops());
        drop(storage);
        fs::remove_dir_all(directory).unwrap();
    }

    #[test]
    fn revoked_mid_fragment_leaves_a_durable_intent_and_no_commit() {
        let directory = test_directory();
        let journal_path = directory.join("journal");
        let media_path = directory.join("media");
        let mut journal = create(&journal_path).unwrap();
        let mut media = create(&media_path).unwrap();

        write_fragment(
            &mut journal,
            &mut media,
            "intent 0\n",
            "commit 0\n",
            |media| media.write_all(&[1, 2]).map_err(|_| StageLossReason::Write),
            File::sync_all,
        )
        .unwrap();
        let result = write_fragment(
            &mut journal,
            &mut media,
            "intent 2\n",
            "commit 2\n",
            |media| {
                copy_media(media, 2, &mut [0], |offset, bytes| match offset {
                    0 => {
                        assert_eq!(
                            fs::read_to_string(&journal_path).unwrap(),
                            "intent 0\ncommit 0\nintent 2\n"
                        );
                        assert_eq!(fs::metadata(&media_path).unwrap().len(), 2);
                        bytes[0] = 3;
                        Ok(1)
                    }
                    _ => Err(io::Error::from(io::ErrorKind::BrokenPipe)),
                })
            },
            File::sync_all,
        );
        assert_eq!(result, Ok(Some(StageLossReason::Revoked)));
        drop((journal, media));
        assert_eq!(
            fs::read_to_string(journal_path).unwrap(),
            "intent 0\ncommit 0\nintent 2\n"
        );
        assert_eq!(fs::read(media_path).unwrap(), [1, 2, 3]);
        fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn visible_commit_with_failed_sync_leaves_the_part_unsealed() {
        let directory = test_directory();
        let stage_directory = directory.join("stage");
        fs::create_dir(&stage_directory).unwrap();
        let journal_path = stage_directory.join("journal");
        let mut journal = create(&journal_path).unwrap();
        let mut media = create(&stage_directory.join("media")).unwrap();
        let worker = thread::spawn(move || {
            write_fragment(
                &mut journal,
                &mut media,
                "intent 0\n",
                "commit 0\n",
                |media| media.write_all(&[1, 2]).map_err(|_| StageLossReason::Write),
                |_| {
                    assert_eq!(
                        fs::read_to_string(journal_path).unwrap(),
                        "intent 0\ncommit 0\n"
                    );
                    Err(io::Error::other("injected commit sync failure"))
                },
            )?;
            Ok(None)
        });

        let recording = recording_id();
        let mut stage = PartStager {
            archive: None,
            reservation: Some(PartReservation {
                incident_id: 1,
                part_id: 1,
                event_directory: directory.clone(),
                staging_name: "stage".into(),
                publication_name: "part.mp4".into(),
                staged_bytes: 4096,
                publication_bytes: 4096,
                fragment_limit: 1,
                queue_slots: 1,
            }),
            recording,
            start_ns: 0,
            strict_start: false,
            through_ns: 1,
            collected_through_ns: 1,
            sender: None,
            worker: Some(worker),
            worker_error: None,
            loss: None,
            submitted: HashSet::new(),
            charged: 0,
            offset: 0,
            journal_used: 0,
        };
        assert_eq!(stage.join_writer(), Err(StageError::UncertainCommit));
        assert!(matches!(stage.seal(), Err(StageError::UncertainCommit)));
        assert!(!stage_directory.join("seal").exists());
        assert!(!stage_directory.join("seal.tmp").exists());
        fs::remove_dir_all(directory).unwrap();
    }
}
