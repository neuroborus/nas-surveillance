//! Runtime coordinator and transport-neutral control for the surveillance service.

#[path = "service/runtime.rs"]
mod archive_runtime;
mod events;
mod manual;
mod recording;
mod workers;

pub mod runtime {
    //! Transport-neutral checked archive lifecycle.
    pub use super::archive_runtime::{
        ArchiveRuntime as CheckedArchiveRuntime, BoundInterface, InterfaceError, RuntimeError,
        StartupCancellation,
    };

    pub(crate) use super::archive_runtime::{ADMITTED, STOP};
}

pub use events::{
    DeliveryAttempt, DeliveryCommand, DeliveryOutcome, EventAvailability, EventCommand, EventError,
    EventMedia, EventMediaKind, EventNotification, EventReply, EventSummary, FinalizedRecording,
    MediaHandle, ReadyEvent, RecordingSummary,
};

pub use crate::storage::EventReader;

pub use manual::{
    ManualAttempt, ManualAudio, ManualCommand, ManualError, ManualHandle, ManualKind, ManualMedia,
    ManualRead, ManualReply,
};

#[cfg(test)]
mod tests;

use std::{
    collections::VecDeque,
    fs::File,
    io,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle, Thread},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::{
    camera::{
        CameraNoticeEvent, Capture, CaptureError, CaptureStatus, EventKind, Gap, LeaseDrain,
        MediaLease, Source, SourceFailure, TrackState, TrackStatus,
    },
    config::Settings,
    delivery::DeliveryHandle,
    detection::{Detector, Transition},
    orchestrator::{
        ActualState, AdapterAvailability, Command, ControlOrigin, ControlResult, Denial,
        DesiredState, EffectOutcome, IntentCompletion, IntentWrite, MediaCompletion, MediaEffect,
        MediaFailure, Orchestrator, RecordingId, RecordingWriteError, RetryId, RouteId, SessionId,
        Status, authorize_origin,
    },
    storage::{
        Incident, IncidentId, MediaError, MediaStorage, PolicyObserver, StartupAdmission, Storage,
        StorageError,
    },
};
use events::{EventRequest, Events};
use manual::Manual;
use workers::{
    RecordOperation, RecordReport, ServiceStorage, SourceMode, SourceOperation, SourceOwner,
    SourceReport, SourceSession, Worker, worker,
};

const INGRESS: usize = 16;
const REPLIES: usize = 32;
const MEDIA_BATCH: usize = 32;
const IDLE_CAMERA_NOTICE_GRACE: Duration = Duration::from_secs(3);
pub(crate) const POLL: Duration = Duration::from_millis(5);
const IDLE_POLL: Duration = Duration::from_millis(50);
const WORKER_RETRY: Duration = Duration::from_millis(100);
const STOP_FLUSH_RETRY_WINDOW: Duration = Duration::from_secs(1);
const STATUS_REFRESH: Duration = Duration::from_secs(1);

/// Paired clocks for one continuous capture session.
#[derive(Clone, Copy)]
pub struct CaptureEpoch {
    sampled_at: Instant,
    elapsed_at_sample: Duration,
    wall: Option<SystemTime>,
}

impl CaptureEpoch {
    fn sample(elapsed: Duration) -> Self {
        Self {
            sampled_at: Instant::now(),
            elapsed_at_sample: elapsed,
            wall: SystemTime::now().checked_sub(elapsed),
        }
    }

    /// Current monotonic time relative to the capture epoch.
    pub fn elapsed(self) -> Duration {
        self.elapsed_at_sample
            .saturating_add(self.sampled_at.elapsed())
    }

    /// Map a media timestamp to nonnegative Unix milliseconds.
    pub fn unix_ms(self, at: Duration) -> Option<i64> {
        unix_ms(self.wall?.checked_add(at)?)
    }
}

fn unix_ms(time: SystemTime) -> Option<i64> {
    i64::try_from(time.duration_since(UNIX_EPOCH).ok()?.as_millis()).ok()
}

/// Latest detector sample that the recorder may select through.
#[derive(Default)]
pub struct SelectionClock {
    through: AtomicU64,
    generation: AtomicU64,
    audio_running: AtomicBool,
    camera_loss: Mutex<Option<(u64, Duration)>>,
    active: AtomicBool,
    activity: AtomicU64,
    deferred_parent: Mutex<Option<DeferredRollover>>,
    confirmation: Mutex<Option<(u64, Duration, Duration)>>,
}

struct DeferredRollover {
    parent: crate::storage::MediaId,
    generation: u64,
    activity: u64,
}

impl SelectionClock {
    pub fn through(&self) -> Duration {
        Duration::from_nanos(self.through.load(Ordering::Acquire))
    }

    fn camera_lost(&self, generation: u64, at: Duration) {
        let mut loss = self.camera_loss.lock().expect("camera loss");
        if loss.is_none_or(|(previous, saved)| {
            generation > previous || (generation == previous && at < saved)
        }) {
            *loss = Some((generation, at));
        }
    }

    fn observe_camera(
        &self,
        previous: Option<TrackStatus>,
        camera: TrackStatus,
        elapsed: impl FnOnce() -> Duration,
    ) {
        if matches!(
            camera.state,
            TrackState::Reopening | TrackState::Exhausted | TrackState::Stopped
        ) && previous.is_some_and(|previous| {
            previous.generation == camera.generation && previous.state == TrackState::Running
        }) {
            self.camera_lost(camera.generation, elapsed());
        }
    }

    fn camera_loss_at(&self, generation: u64) -> Option<Duration> {
        self.camera_loss
            .lock()
            .expect("camera loss")
            .filter(|(lost, _)| *lost == generation)
            .map(|(_, at)| at)
    }

    fn camera_current(&self, generation: u64) -> bool {
        self.generation.load(Ordering::Acquire) == generation
            && self.camera_loss_at(generation).is_none()
    }

    fn advance(&self, through: Duration) {
        self.through.store(
            u64::try_from(through.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Release,
        );
    }
}

/// Inputs to the recorder arrive in publication order on one worker. The
/// recorder owns any bounded pre-roll, timestamp ordering, and gap handling.
pub trait Recorder: Send + 'static {
    /// Initialize the history before the first lease from this session.
    fn begin_session(
        &mut self,
        _session: SessionId,
        _epoch: CaptureEpoch,
        _video_wait: Duration,
        _selection: Arc<SelectionClock>,
    ) {
    }

    /// Poll independent writer progress, including when input has paused.
    fn poll(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        Ok(RecorderInput::Buffered)
    }

    /// Set the fixed boundary for a normal seal or an interrupted drain.
    fn prepare_seal(&mut self, _through: Duration, _interrupted: bool) {}

    /// A recorder can wait for already scheduled capture through the cut.
    fn seal_ready(&self) -> bool {
        true
    }

    /// Report actual active-recording writes, buffering, or a write failure.
    /// On failure the worker stops feeding that recording and requests a seal.
    fn observe(
        &mut self,
        session: SessionId,
        unit: MediaLease,
    ) -> Result<RecorderInput, RecordingWriteError>;
    /// Clean up partial resources before returning failure or cancellation.
    /// Honor cancellation promptly. A start that wins the race is finalized.
    /// Admit against bounded local recording capacity.
    fn start(
        &mut self,
        recording: RecordingId,
        triggered_at: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart;
    #[doc(hidden)]
    fn start_successor(
        &mut self,
        _: RecordingId,
        _: Duration,
        _: crate::storage::RecordingAllocation,
        _: Duration,
        _: &AtomicBool,
    ) -> RecorderStart {
        RecorderStart::Failed
    }
    /// Begin a start without blocking ingress. `None` leaves it pending on
    /// the recorder's archive owner until [`Recorder::poll_start`] settles it.
    #[doc(hidden)]
    fn begin_start(
        &mut self,
        recording: RecordingId,
        triggered_at: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        Some(self.start(recording, triggered_at, cancelled))
    }
    #[doc(hidden)]
    fn begin_successor(
        &mut self,
        recording: RecordingId,
        triggered_at: Duration,
        parent: crate::storage::RecordingAllocation,
        cut: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        Some(self.start_successor(recording, triggered_at, parent, cut, cancelled))
    }
    /// Advance a pending start. Cancellation retires it with its custody.
    #[doc(hidden)]
    fn poll_start(&mut self, _cancelled: bool) -> StartProgress {
        StartProgress::Settled(RecorderStart::Failed)
    }
    /// Open the initialization gate after the coordinator confirmed the retry.
    #[doc(hidden)]
    fn confirm_start(&mut self) {}
    /// Begin finalization. `None` leaves the durable stop pending on the
    /// archive owner until [`Recorder::poll_finalize`] settles it.
    #[doc(hidden)]
    fn begin_finalize(&mut self, recording: RecordingId) -> Option<EffectOutcome> {
        Some(self.finalize(recording))
    }
    /// Advance a pending finalization. Stopping lets a durable stop that
    /// cannot be saved give up instead of retrying.
    #[doc(hidden)]
    fn poll_finalize(&mut self, _stopping: bool) -> Option<EffectOutcome> {
        Some(EffectOutcome::Failed)
    }
    /// Report the finalized recording's last write outcome without further
    /// archive work.
    #[doc(hidden)]
    fn take_final_progress(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        self.poll()
    }
    /// Wake the recorder worker when pending archive work completes.
    #[doc(hidden)]
    fn wake_on_completion(&mut self, _waker: std::task::Waker) {}
    #[doc(hidden)]
    fn take_rollover(&mut self) -> Option<RecorderRollover> {
        None
    }

    /// Check promptly whether admission can be retried after a capacity rejection.
    /// The worker polls this while waiting and stops at release or the next start.
    fn capacity_available(&mut self, session: SessionId) -> bool;
    /// Seal and close even on failure. Store any publishable part in the
    /// durable backlog consumed by the publication port. A recorder that
    /// detaches the seal reports its outcome through `take_seal_settlement`.
    fn finalize(&mut self, recording: RecordingId) -> EffectOutcome;
    #[doc(hidden)]
    fn take_seal_settlement(&mut self) -> Option<(RecordingId, bool, EffectOutcome)> {
        None
    }
    /// Clear all buffers and leases for this acquisition before returning.
    fn release(&mut self, session: SessionId);
    /// Retire an admission superseded before the coordinator accepted it.
    fn discard(&mut self, recording: RecordingId) -> EffectOutcome {
        self.finalize(recording)
    }
}

#[doc(hidden)]
pub enum RecorderRollover {
    Capacity {
        parent: crate::storage::RecordingAllocation,
        cut: Duration,
        generation: u64,
        activity: u64,
    },
    Requalify,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecorderStart {
    Started,
    CapacityRejected,
    Failed,
    Cancelled,
}

/// Progress of a start left pending on the recorder's archive owner.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartProgress {
    Pending,
    /// A gated successor retry waits for the coordinator before its writer
    /// initializes storage.
    AwaitingConfirmation,
    Settled(RecorderStart),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecorderInput {
    /// Accepted without completing a write to the active recording output.
    Buffered,
    /// Successfully wrote media to the active recording output.
    Written,
}

/// The publication worker handles bounded durable handoff and reports archive
/// and delivery state. Operations must return promptly on shutdown cancellation.
/// Actual transfers belong to the downstream delivery owner.
pub trait Publication: Send + 'static {
    /// Attempt one part from the recorder's durable backlog, including parts
    /// left by a previous service instance. Accept idempotently and retire
    /// the item only after taking durable responsibility for it.
    fn publish_next(&mut self, shutdown: &AtomicBool) -> PublicationProgress;
    fn status(&mut self, shutdown: &AtomicBool) -> PublicationStatus;

    /// A bounded ready snapshot. Outer None means the snapshot is still
    /// unknown. Some(None) establishes that no ready event was found.
    fn last_ready_event(&mut self, _shutdown: &AtomicBool) -> Option<Option<Incident>> {
        None
    }

    /// Take one preview-ready or finalized-recording transition. Preview
    /// readiness can be reported while the recorder is still active.
    fn take_ready_event(&mut self, _shutdown: &AtomicBool) -> Option<ReadyEvent> {
        None
    }

    /// Revisions offered to automatic recipients. Durable delivery owners can
    /// retain a metadata notice while withholding the corresponding handle.
    fn automatic_availability(&self, availability: EventAvailability) -> EventAvailability {
        availability
    }

    /// Check publication state without opening media. Keep finalized duration
    /// available as metadata even when the corresponding output is absent.
    fn event_availability(
        &mut self,
        _event: IncidentId,
        _shutdown: &AtomicBool,
    ) -> EventAvailability {
        EventAvailability::default()
    }

    /// Open a read-only file only if this exact published revision is still
    /// available. The file pins that output across subsequent archive changes.
    fn open_event_media(
        &mut self,
        _media: EventMedia,
        _shutdown: &AtomicBool,
    ) -> io::Result<Option<File>> {
        Ok(None)
    }

    /// Open the exact revision with any lifetime guard required by its storage.
    /// Return `WouldBlock` when transient contention prevents opening it.
    fn open_event_reader(
        &mut self,
        media: EventMedia,
        shutdown: &AtomicBool,
    ) -> io::Result<Option<EventReader>> {
        self.open_event_media(media, shutdown)
            .map(|file| file.map(EventReader::from))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationProgress {
    Idle,
    Accepted,
    /// Handoff could not finish. Preserve the part for another attempt.
    Retry,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PublicationStatus {
    pub archive_free_bytes: Option<u64>,
    pub pending_deliveries: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingStatus {
    Idle,
    Starting,
    Active,
    Sealing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceStatus {
    pub lifecycle: Status,
    pub camera: TrackState,
    pub microphone: TrackState,
    pub recording: RecordingStatus,
    pub publication: PublicationStatus,
    pub last_event: Option<Incident>,
    /// Elapsed since video readiness for the latest successful initial seed.
    pub calibration: Option<Duration>,
    pub uptime: Duration,
    pub shutting_down: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reply {
    Denied(Denial),
    Busy,
    Status(ServiceStatus),
    Acknowledged(DesiredState),
    WriteFailed(StorageError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoutedReply<T = Reply> {
    pub requester: ControlOrigin,
    pub result: T,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    Busy,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pressure {
    Control,
    Capture,
    RecorderHandoff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notice {
    Started,
    ShuttingDown,
    Stopped,
    MediaFailed(MediaFailure),
    MediaRecovered,
    RecordingWriteFailed(RecordingWriteError),
    RecordingWriteRecovered,
    TrackFailed(Source, SourceFailure),
    CameraTimestampRejected,
    CameraEncoderFallback,
    SourceOpenFailed(CaptureError),
    TrackRecovered(Source),
    IntentFailed(StorageError),
    Pressure(Pressure),
    RecorderMediaDropped(Source),
    PublicationFailed,
    PublicationRecovered,
}

impl Notice {
    fn same_kind(self, other: Self) -> bool {
        match (self, other) {
            (Self::TrackFailed(a, _), Self::TrackFailed(b, _))
            | (Self::TrackRecovered(a), Self::TrackRecovered(b)) => a == b,
            (Self::Pressure(a), Self::Pressure(b)) => a == b,
            (Self::RecorderMediaDropped(a), Self::RecorderMediaDropped(b)) => a == b,
            (Self::MediaFailed(a), Self::MediaFailed(b)) => a == b,
            _ => std::mem::discriminant(&self) == std::mem::discriminant(&other),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Notification {
    pub destination: RouteId,
    pub notice: Notice,
    pub occurrences: u64,
}

struct Signals {
    shutdown: AtomicBool,
    startup_pending: AtomicBool,
    coordinator_failed: AtomicBool,
    failures: Mutex<archive_runtime::Failures>,
    runtime: OnceLock<Thread>,
    checked_admission: Option<StartupAdmission>,
    delivery_stop: Mutex<Option<DeliveryHandle>>,
    #[cfg(test)]
    before_manual_handoff: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    available: AtomicBool,
    replies: AtomicUsize,
    requester_revocations: Vec<(ControlOrigin, Arc<AtomicBool>)>,
    event_handles: events::HandleIssuer,
    notices: Mutex<VecDeque<DestinationNotices>>,
}

struct DestinationNotices {
    route: RouteId,
    identity: Arc<()>,
    next_order: u64,
    pending: VecDeque<QueuedNotice<Notification>>,
    events: VecDeque<QueuedNotice<EventNotification>>,
}

struct QueuedNotice<T> {
    // Keep publication order when an unstarted handoff returns to its queue.
    order: u64,
    value: T,
}

impl<T> QueuedNotice<T> {
    fn insert(self, queue: &mut VecDeque<Self>) {
        let index = queue.partition_point(|entry| entry.order < self.order);
        queue.insert(index, self);
    }
}

impl DestinationNotices {
    fn new(route: RouteId) -> Self {
        Self {
            route,
            identity: Arc::default(),
            next_order: 0,
            pending: VecDeque::new(),
            events: VecDeque::new(),
        }
    }

    fn stamp<T>(&mut self, value: T) -> QueuedNotice<T> {
        let order = self.next_order;
        self.next_order = order.checked_add(1).expect("notice order exhausted");
        QueuedNotice { order, value }
    }

    fn queue_health(&mut self, mut entry: QueuedNotice<Notification>) {
        let previous = self
            .pending
            .iter()
            .position(|queued| queued.value.notice.same_kind(entry.value.notice))
            .and_then(|index| self.pending.remove(index));
        if let Some(mut previous) = previous {
            if previous.order > entry.order {
                std::mem::swap(&mut previous, &mut entry);
            }
            entry.value.occurrences = entry
                .value
                .occurrences
                .saturating_add(previous.value.occurrences);
        }
        entry.insert(&mut self.pending);
    }

    fn queue_event(&mut self, entry: QueuedNotice<EventNotification>) {
        entry.insert(&mut self.events);
        if self.events.len() > events::EVENT_NOTICES {
            self.events.pop_front();
        }
    }
}

pub(crate) enum AutomaticNotice {
    Health(Notification),
    Event(EventNotification),
}

impl AutomaticNotice {
    pub(crate) fn destination(&self) -> RouteId {
        match self {
            Self::Health(notice) => notice.destination,
            Self::Event(notice) => notice.destination,
        }
    }
}

pub(crate) struct NoticeHandoff {
    pub(crate) notice: AutomaticNotice,
    queue: Arc<()>,
    order: u64,
}

impl Signals {
    fn authorize_requester(&self, origin: ControlOrigin) -> Result<(), Denial> {
        authorize_origin(origin, |_, _| {
            self.revocation(origin)
                .is_some_and(|flag| !flag.load(Ordering::Acquire))
        })
    }

    fn record_failure(&self, error: runtime::RuntimeError) {
        self.failures.lock().unwrap().record(error);
        if let Some(runtime) = self.runtime.get() {
            runtime.unpark();
        }
    }

    fn fail_coordinator(&self) {
        if !self.coordinator_failed.swap(true, Ordering::AcqRel) {
            self.record_failure(runtime::RuntimeError::WorkerStopped("coordinator"));
        }
    }

    fn revocation(&self, origin: ControlOrigin) -> Option<&Arc<AtomicBool>> {
        self.requester_revocations
            .iter()
            .find_map(|(pair, flag)| (*pair == origin).then_some(flag))
    }

    fn new(routes: &[RouteId], origins: &[(crate::orchestrator::ActorId, RouteId)]) -> Self {
        Self {
            shutdown: AtomicBool::new(false),
            startup_pending: AtomicBool::new(false),
            coordinator_failed: AtomicBool::new(false),
            failures: Mutex::default(),
            runtime: OnceLock::new(),
            checked_admission: None,
            delivery_stop: Mutex::new(None),
            #[cfg(test)]
            before_manual_handoff: Mutex::new(None),
            available: AtomicBool::new(false),
            replies: AtomicUsize::new(0),
            requester_revocations: origins
                .iter()
                .map(|&(actor, route)| {
                    (
                        ControlOrigin {
                            actor: Some(actor),
                            route: Some(route),
                        },
                        Arc::new(AtomicBool::new(false)),
                    )
                })
                .collect(),
            event_handles: events::HandleIssuer::new(),
            notices: Mutex::new(
                routes
                    .iter()
                    .copied()
                    .map(DestinationNotices::new)
                    .collect(),
            ),
        }
    }

    fn allows_automatic_delivery(&self, route: RouteId) -> bool {
        self.notices
            .lock()
            .unwrap()
            .iter()
            .any(|destination| destination.route == route)
    }

    fn replace_notice_routes(&self, routes: &[RouteId]) {
        let mut destinations = self.notices.lock().unwrap();
        destinations.retain(|destination| routes.contains(&destination.route));
        for &route in routes {
            if !destinations
                .iter()
                .any(|destination| destination.route == route)
            {
                destinations.push_back(DestinationNotices::new(route));
            }
        }
    }

    fn notify(&self, notice: Notice, occurrences: u64) {
        for destination in &mut *self.notices.lock().unwrap() {
            let entry = destination.stamp(Notification {
                destination: destination.route,
                notice,
                occurrences,
            });
            destination.queue_health(entry);
        }
    }

    fn take_notification(
        &self,
        verified_private: Option<&[RouteId]>,
    ) -> Option<(QueuedNotice<Notification>, Arc<()>)> {
        let mut notices = self.notices.lock().unwrap();
        let index = notices.iter().position(|destination| {
            !destination.pending.is_empty()
                && verified_private.is_none_or(|routes| routes.contains(&destination.route))
        })?;
        let mut destination = notices.remove(index)?;
        let result = destination
            .pending
            .pop_front()
            .map(|notice| (notice, destination.identity.clone()));
        notices.push_back(destination);
        result
    }
}

struct ReplySlot(Arc<Signals>);

impl Drop for ReplySlot {
    fn drop(&mut self) {
        self.0.replies.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A private, single-result mailbox bound to the submitted requester.
/// Dropping it releases reply capacity. An already accepted intent is settled
/// even if its requester stops waiting.
pub struct RequestTicket<T = Reply> {
    result: Receiver<RoutedReply<T>>,
    slot: Option<ReplySlot>,
}

impl<T> RequestTicket<T> {
    pub fn try_recv(&mut self) -> Result<RoutedReply<T>, mpsc::TryRecvError> {
        let result = self.result.try_recv();
        if !matches!(result, Err(mpsc::TryRecvError::Empty)) {
            self.slot.take();
        }
        result
    }

    pub fn wait(self, timeout: Duration) -> Result<RoutedReply<T>, RecvTimeoutError> {
        self.result.recv_timeout(timeout)
    }
}

enum Request {
    Control(Command, ReplyPort<Reply>),
    Event(EventRequest),
    Manual(
        ManualCommand,
        Option<Arc<AtomicBool>>,
        ReplyPort<Result<ManualReply, ManualError>>,
    ),
}

struct ReplyPort<T> {
    origin: ControlOrigin,
    result: SyncSender<RoutedReply<T>>,
}

impl<T> ReplyPort<T> {
    fn reply(self, result: T) -> bool {
        self.result
            .try_send(RoutedReply {
                requester: self.origin,
                result,
            })
            .is_ok()
    }
}

/// Cloneable ingress for a trusted adapter. Supply verified identifiers only.
/// No transport calls run on the coordinator or media workers.
#[derive(Clone)]
pub struct Control {
    commands: SyncSender<Request>,
    signals: Arc<Signals>,
    coordinator: Thread,
}

impl Control {
    pub(crate) fn notice_policy_observer(&self) -> Arc<PolicyObserver> {
        let signals = Arc::downgrade(&self.signals);
        Arc::new(move |routes| {
            if let Some(signals) = signals.upgrade() {
                signals.replace_notice_routes(routes);
            }
        })
    }

    pub fn submit(
        &self,
        origin: ControlOrigin,
        command: Command,
    ) -> Result<RequestTicket, Admission> {
        self.enqueue(origin, |reply| Request::Control(command, reply))
    }

    fn enqueue<T>(
        &self,
        origin: ControlOrigin,
        request: impl FnOnce(ReplyPort<T>) -> Request,
    ) -> Result<RequestTicket<T>, Admission> {
        if self.signals.startup_pending.load(Ordering::Acquire) {
            return Err(Admission::Stopped);
        }
        self.signals
            .replies
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                (used < REPLIES).then_some(used + 1)
            })
            .map_err(|_| self.busy())?;
        let (sender, result) = mpsc::sync_channel(1);
        let ticket = RequestTicket {
            result,
            slot: Some(ReplySlot(Arc::clone(&self.signals))),
        };
        match self.commands.try_send(request(ReplyPort {
            origin,
            result: sender,
        })) {
            Ok(()) => {
                self.coordinator.unpark();
                Ok(ticket)
            }
            Err(TrySendError::Full(_)) => Err(self.busy()),
            Err(TrySendError::Disconnected(_)) => Err(Admission::Stopped),
        }
    }

    fn busy(&self) -> Admission {
        self.signals.notify(Notice::Pressure(Pressure::Control), 1);
        Admission::Busy
    }

    /// Check the exact verified pair against the coordinator's current policy.
    pub fn authorize_requester(&self, origin: ControlOrigin) -> Result<(), Denial> {
        self.signals.authorize_requester(origin)
    }

    /// Revoke a configured pair for this service lifetime. A trusted adapter
    /// calls this when its verification is withdrawn. Revocation has no queue.
    pub fn revoke_requester(&self, origin: ControlOrigin) -> bool {
        let Some(revoked) = self.signals.revocation(origin) else {
            return false;
        };
        revoked.store(true, Ordering::Release);
        self.coordinator.unpark();
        true
    }

    pub fn set_transport_available(&self, available: bool) {
        self.signals.available.store(available, Ordering::Release);
        self.coordinator.unpark();
    }

    pub fn take_notification(&self) -> Option<Notification> {
        self.signals
            .take_notification(None)
            .map(|(entry, _)| entry.value)
    }

    /// Take a health notice for a configured route the caller currently verifies.
    /// Notices for other routes stay queued.
    pub fn take_verified_notification(&self, verified_private: &[RouteId]) -> Option<Notification> {
        self.signals
            .take_notification(Some(verified_private))
            .map(|(entry, _)| entry.value)
    }

    pub(crate) fn take_health_notice(&self, routes: &[RouteId]) -> Option<NoticeHandoff> {
        let (entry, queue) = self.signals.take_notification(Some(routes))?;
        Some(NoticeHandoff {
            notice: AutomaticNotice::Health(entry.value),
            queue,
            order: entry.order,
        })
    }

    pub(crate) fn return_unstarted_notice(&self, handoff: NoticeHandoff) {
        let mut notices = self.signals.notices.lock().unwrap();
        let Some(destination) = notices
            .iter_mut()
            .find(|destination| Arc::ptr_eq(&destination.identity, &handoff.queue))
        else {
            return;
        };
        let order = handoff.order;
        match handoff.notice {
            AutomaticNotice::Health(value) => {
                destination.queue_health(QueuedNotice { order, value })
            }
            AutomaticNotice::Event(value) => destination.queue_event(QueuedNotice { order, value }),
        }
    }

    pub fn request_shutdown(&self) {
        let delivery = self.signals.delivery_stop.lock().unwrap();
        if let Some(admission) = &self.signals.checked_admission {
            self.signals.startup_pending.store(true, Ordering::Release);
            admission.close();
        }
        self.signals.shutdown.store(true, Ordering::Release);
        if let Some(delivery) = delivery.as_ref() {
            delivery.stop();
        }
        self.coordinator.unpark();
        if let Some(runtime) = self.signals.runtime.get() {
            runtime.unpark();
        }
    }

    pub(crate) fn record_runtime_failure(&self, error: runtime::RuntimeError) {
        self.signals.record_failure(error);
    }

    pub(crate) fn fail_runtime(&self, error: runtime::RuntimeError) {
        self.record_runtime_failure(error);
        self.request_shutdown();
    }

    pub(crate) fn record_cleanup(&self, error: runtime::RuntimeError) {
        self.signals.failures.lock().unwrap().cleanup(error);
    }

    fn commit_startup(&self, admit: impl FnOnce() -> bool) -> bool {
        let _fence = self.signals.delivery_stop.lock().unwrap();
        if self.is_shutting_down() || self.signals.failures.lock().unwrap().failed() || !admit() {
            return false;
        }
        self.signals.startup_pending.store(false, Ordering::Release);
        true
    }

    fn register_delivery_stop(&self, handle: DeliveryHandle) -> bool {
        let mut delivery = self.signals.delivery_stop.lock().unwrap();
        if self.is_shutting_down() {
            return false;
        }
        *delivery = Some(handle);
        true
    }

    pub fn is_shutting_down(&self) -> bool {
        self.signals.shutdown.load(Ordering::Acquire)
    }

    pub(crate) fn checked_shutdown_requested(&self) -> bool {
        self.signals.checked_admission.is_some() && self.is_shutting_down()
    }
}

#[derive(Debug)]
pub enum StartError {
    Storage(StorageError),
    Thread(io::ErrorKind),
}

impl std::fmt::Display for StartError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Storage(error) => error.fmt(f),
            Self::Thread(_) => f.write_str("cannot start a service thread"),
        }
    }
}

impl std::error::Error for StartError {}

// A panicking coordinator must notify its supervisor before scoped worker joins.
struct CoordinatorExit<'a>(&'a Signals);

impl Drop for CoordinatorExit<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.fail_coordinator();
        }
        if let Some(runtime) = self.0.runtime.get() {
            runtime.unpark();
        }
    }
}

/// Owns the coordinator and joins its workers on shutdown.
pub struct Service {
    control: Control,
    thread: Option<JoinHandle<io::Result<()>>>,
}

fn open_source(
    capture: &mut Capture<'_>,
    mode: SourceMode,
    cancelled: &Arc<AtomicBool>,
) -> Result<Box<dyn SourceSession>, CaptureError> {
    let session = match mode {
        SourceMode::Surveillance => capture.start_surveillance(Arc::clone(cancelled)),
        SourceMode::Snapshot => capture.start_temporary(false, Arc::clone(cancelled)),
        SourceMode::Clip => capture.start_temporary(true, Arc::clone(cancelled)),
    }?;
    Ok(Box::new(session))
}

fn open_synthetic_source(
    capture: &mut Capture<'_>,
    mode: SourceMode,
    cancelled: &Arc<AtomicBool>,
    input: crate::camera::SyntheticInput,
) -> Result<Box<dyn SourceSession>, CaptureError> {
    let session = match mode {
        SourceMode::Surveillance => {
            capture.start_synthetic_surveillance(input, Arc::clone(cancelled))
        }
        SourceMode::Snapshot => capture.start_synthetic_manual(input, false),
        SourceMode::Clip => capture.start_synthetic_manual(input, true),
    }?;
    Ok(Box::new(session))
}

impl Service {
    /// Open SQLite and restore committed intent before starting any acquisition.
    pub fn start(
        settings: Settings,
        recorder: impl Recorder,
        publication: impl Publication,
    ) -> Result<Self, StartError> {
        Self::start_with(
            settings,
            recorder,
            publication,
            open_source,
            |storage, write| storage.commit_intent(write.desired()),
        )
    }

    /// Bind the coordinator to an already opened archive owner. The caller
    /// supplies the same validated settings used to open the owner.
    pub fn with_archive(
        settings: Settings,
        archive: Arc<Mutex<MediaStorage>>,
    ) -> Result<Self, StartError> {
        Self::with_archive_source(settings, archive, open_source)
    }

    fn with_archive_source(
        settings: impl Into<Arc<Settings>>,
        archive: Arc<Mutex<MediaStorage>>,
        source_start: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
    ) -> Result<Self, StartError> {
        Self::with_archive_startup(settings, archive, source_start, false)
    }

    fn with_archive_startup(
        settings: impl Into<Arc<Settings>>,
        archive: Arc<Mutex<MediaStorage>>,
        source_start: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
        fenced: bool,
    ) -> Result<Self, StartError> {
        let settings = settings.into();
        if !archive
            .lock()
            .map_err(|_| StartError::Storage(StorageError::Busy))?
            .matches_service_policy(&settings)
        {
            return Err(StartError::Storage(StorageError::Constraint));
        }
        let (recorder, publication) =
            recording::ports(Arc::clone(&settings), Arc::clone(&archive), fenced);
        let builder = manual::Ffmpeg {
            bitrate_kbps: settings.recording().bitrate_kbps,
        };
        Self::start_coordinator(
            settings,
            recorder,
            publication,
            source_start,
            (
                ServiceStorage::Archive(archive),
                |storage: &mut Storage, write: IntentWrite| storage.commit_intent(write.desired()),
                fenced,
            ),
            builder,
        )
    }

    /// Run the coordinator with generated camera and microphone inputs.
    pub fn start_synthetic(
        settings: Settings,
        recorder: impl Recorder,
        publication: impl Publication,
        input: crate::camera::SyntheticInput,
    ) -> Result<Self, StartError> {
        Self::start_with(
            settings,
            recorder,
            publication,
            move |capture, mode, cancelled| open_synthetic_source(capture, mode, cancelled, input),
            |storage, write| storage.commit_intent(write.desired()),
        )
    }

    fn start_with(
        settings: Settings,
        recorder: impl Recorder,
        publication: impl Publication,
        source_start: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
        write_intent: impl FnMut(&mut Storage, IntentWrite) -> Result<(), StorageError> + Send + 'static,
    ) -> Result<Self, StartError> {
        let builder = manual::Ffmpeg {
            bitrate_kbps: settings.recording().bitrate_kbps,
        };
        Self::start_with_builder(
            settings,
            recorder,
            publication,
            source_start,
            write_intent,
            builder,
        )
    }

    fn start_with_builder(
        settings: Settings,
        recorder: impl Recorder,
        publication: impl Publication,
        source_start: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
        write_intent: impl FnMut(&mut Storage, IntentWrite) -> Result<(), StorageError> + Send + 'static,
        builder: impl manual::MediaBuilder + 'static,
    ) -> Result<Self, StartError> {
        let storage = Storage::open(&settings).map_err(StartError::Storage)?;
        Self::start_coordinator(
            Arc::new(settings),
            recorder,
            publication,
            source_start,
            (ServiceStorage::Standalone(storage), write_intent, false),
            builder,
        )
    }

    fn start_coordinator(
        settings: Arc<Settings>,
        recorder: impl Recorder,
        publication: impl Publication,
        source_start: impl FnMut(
            &mut Capture<'_>,
            SourceMode,
            &Arc<AtomicBool>,
        ) -> Result<Box<dyn SourceSession>, CaptureError>
        + Send
        + 'static,
        (mut storage, write_intent, fenced): (
            ServiceStorage,
            impl FnMut(&mut Storage, IntentWrite) -> Result<(), StorageError> + Send + 'static,
            bool,
        ),
        builder: impl manual::MediaBuilder + 'static,
    ) -> Result<Self, StartError> {
        let (admission, checked, retry_rollover_stop) = match &storage {
            ServiceStorage::Archive(store) => {
                let store = store
                    .lock()
                    .map_err(|_| StartError::Storage(StorageError::Busy))?;
                (
                    store.startup_admission(),
                    store.checked_storage(),
                    store.has_pending_rollover_stops().then(Instant::now),
                )
            }
            ServiceStorage::Standalone(_) => (None, None, None),
        };
        let archive = match &storage {
            ServiceStorage::Archive(archive) => Some(Arc::clone(archive)),
            ServiceStorage::Standalone(_) => None,
        };
        let restored = storage
            .access(|storage| storage.restore_intent())
            .map_err(StartError::Storage)?;
        let (commands, requests) = mpsc::sync_channel(INGRESS);
        let (startup, started) = mpsc::sync_channel(1);
        let mut signals = Signals::new(settings.delivery_routes(), settings.control_origins());
        if fenced {
            signals.checked_admission = admission.clone();
            *signals.startup_pending.get_mut() = true;
        }
        let signals = Arc::new(signals);
        let shared = Arc::clone(&signals);
        #[cfg(test)]
        let start_gate = tests::COORDINATOR_START_GATE.take();
        let thread = thread::Builder::new()
            .name("surveillance".into())
            .spawn(move || {
                let result = thread::scope(|scope| -> io::Result<io::Result<()>> {
                    // Intent commits and event reads each reserve a command and report slot.
                    let (storage_worker, storage_port) = workers::worker_with_capacity(2, 2);
                    let (source, source_port) = worker();
                    // One write confirmation and one write failure can precede a terminal report.
                    let (mut recorder_worker, recorder_port) = workers::worker_with_capacity(2, 3);
                    // Backlog polling and requester work each reserve a slot.
                    let (publisher, publication_port) = workers::worker_with_capacity(2, 2);
                    let (units, recorder_units) = mpsc::sync_channel(
                        crate::camera::queue_limits(&settings).into_iter().sum(),
                    );
                    let shutdown = &shared.shutdown;
                    let settings = &settings;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::storage(storage_port, storage, write_intent)
                    })?;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::source(
                            source_port,
                            settings,
                            checked.as_deref(),
                            source_start,
                            shutdown,
                        )
                    })?;
                    let wake = Arc::new(workers::Wake::default());
                    recorder_worker.wake_on_send(Arc::clone(&wake));
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::record(recorder_port, recorder_units, recorder, shutdown, &wake)
                    })?;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::publish(publication_port, publication, shutdown)
                    })?;
                    let manual = manual::start(settings, scope, builder)?;
                    if startup.send(Ok(())).is_err() {
                        return Ok(Ok(()));
                    }
                    let (core, initial) = Orchestrator::with_admission(
                        restored,
                        settings.control_origins(),
                        admission.as_ref().is_none_or(StartupAdmission::complete),
                    );
                    let mut coordinator = Coordinator {
                        core,
                        settings,
                        signals: &shared,
                        requests,
                        storage: storage_worker,
                        source,
                        recorder: recorder_worker,
                        publisher,
                        units,
                        pending_intent: None,
                        events: Events::new(settings),
                        manual,
                        last_event: None,
                        admission,
                        archive,
                        media: None,
                        retry: None,
                        retry_rollover_stop,
                        recording: RecordingStatus::Idle,
                        recording_start: None,
                        publication_in_flight: false,
                        publication_failed: false,
                        publication_status: PublicationStatus::default(),
                        refresh_publication: Instant::now(),
                        refresh_snapshot: Instant::now(),
                        started: Instant::now(),
                        shutting_down: false,
                    };
                    // Unwinding drops the guard before the coordinator and its capture.
                    let _exit = CoordinatorExit(&shared);
                    #[cfg(test)]
                    if let Some(start_gate) = start_gate {
                        let _ = start_gate.recv();
                    }
                    Ok(coordinator.run(initial))
                });
                // Leaving the scope closes the mailboxes and joins any
                // workers that started before a failure.
                match result {
                    Ok(stopped) => {
                        shared.notify(Notice::Stopped, 1);
                        stopped
                    }
                    Err(error) => {
                        let _ = startup.send(Err(error.kind()));
                        Err(error)
                    }
                }
            })
            .map_err(|error| StartError::Thread(error.kind()))?;
        if let Err(kind) = started.recv().unwrap_or(Err(io::ErrorKind::Other)) {
            let _ = thread.join();
            return Err(StartError::Thread(kind));
        }
        Ok(Self {
            control: Control {
                commands,
                signals,
                coordinator: thread.thread().clone(),
            },
            thread: Some(thread),
        })
    }

    pub fn control(&self) -> Control {
        self.control.clone()
    }

    pub fn shutdown(mut self) -> thread::Result<()> {
        self.control.request_shutdown();
        self.thread
            .take()
            .unwrap()
            .join()?
            .map_err(|error| Box::new(error) as _)
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            self.control.request_shutdown();
            let _ = thread.join();
        }
    }
}

#[derive(Clone, Copy)]
enum Close {
    Acquisition,
    Release,
}

struct SourceTeardown {
    drain: Arc<LeaseDrain>,
    // The core can select the completion after a pending recorder operation settles.
    completion: Option<Close>,
    source_closed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Trigger {
    at: Duration,
    generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RecordingAttempt {
    id: RecordingId,
    trigger: Trigger,
    retry: bool,
    parent: Option<(crate::storage::RecordingAllocation, Duration)>,
}

struct StartingRecording {
    attempt: RecordingAttempt,
    cancelled: Arc<AtomicBool>,
    superseded: bool,
}

impl StartingRecording {
    fn fence_generation(&mut self, generation: u64) {
        if self.attempt.retry && self.attempt.trigger.generation != generation {
            self.superseded = true;
            self.cancelled.store(true, Ordering::Release);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecorderCapacity {
    Waiting(RecordingAttempt),
    Available(RecordingAttempt),
    Requalify,
}

const CAMERA_PROCESS_EXIT: Notice = Notice::TrackFailed(Source::Camera, SourceFailure::ProcessExit);

#[derive(Clone, Copy)]
enum CameraOutage {
    Deferred(Duration),
    Reported,
}

impl CameraOutage {
    fn observe(
        outage: &mut Option<Self>,
        observation: CameraNoticeEvent,
        recording: RecordingStatus,
        signals: &Signals,
    ) {
        let CameraNoticeEvent {
            event,
            decoder_rejected,
        } = observation;
        match event.kind {
            EventKind::Lost(SourceFailure::ProcessExit) if !decoder_rejected => {
                if outage.is_none() {
                    *outage = Some(if recording == RecordingStatus::Idle {
                        Self::Deferred(event.at)
                    } else {
                        signals.notify(CAMERA_PROCESS_EXIT, 1);
                        Self::Reported
                    });
                }
            }
            EventKind::Lost(failure) => {
                signals.notify(
                    Notice::TrackFailed(Source::Camera, failure),
                    event.occurrences,
                );
                *outage = Some(Self::Reported);
            }
            EventKind::Recovered => {
                match outage.take() {
                    Some(Self::Deferred(at))
                        if recording != RecordingStatus::Idle
                            || event.at.saturating_sub(at) >= IDLE_CAMERA_NOTICE_GRACE =>
                    {
                        signals.notify(CAMERA_PROCESS_EXIT, 1);
                    }
                    Some(Self::Reported) => {}
                    _ => return,
                }
                signals.notify(Notice::TrackRecovered(Source::Camera), event.occurrences);
            }
            EventKind::Discontinuity(Gap::TimestampReset) => {
                signals.notify(Notice::CameraTimestampRejected, event.occurrences);
            }
            EventKind::EncoderFallback(_) => {
                signals.notify(Notice::CameraEncoderFallback, event.occurrences);
            }
            _ => unreachable!("unexpected camera notice observation"),
        }
    }
}

struct MediaSession {
    id: SessionId,
    cancel_open: Arc<AtomicBool>,
    source: Option<Box<dyn SourceSession>>,
    stopping: Option<SourceTeardown>,
    retry_stop: Option<Instant>,
    detector: Detector,
    tracks: Option<CaptureStatus>,
    camera_outage: Option<CameraOutage>,
    calibration: Option<Duration>,
    ready: bool,
    observed_generation: Option<u64>,
    trigger: Option<Trigger>,
    trigger_admitted: bool,
    seal_at: Option<Duration>,
    epoch: Option<CaptureEpoch>,
    selection: Arc<SelectionClock>,
    capacity: DeferredAdmission,
    pending_unit: Option<MediaLease>,
    sealing_units: VecDeque<MediaLease>,
    sealing_counts: [usize; 2],
}

impl MediaSession {
    // A first start can still be in flight when the next generation arrives.
    // Keep its activity provisionally and retire it if admission fails.
    fn clear_reopened_unadmitted_trigger(&mut self, attempt: RecordingAttempt) -> bool {
        #[cfg(test)]
        if self
            .source
            .as_ref()
            .is_some_and(|source| source.uses_qualified_video_fixture())
        {
            return false;
        }
        if self.trigger_admitted
            || self.trigger.is_none_or(|trigger| {
                trigger.at != attempt.trigger.at || trigger.generation == attempt.trigger.generation
            })
        {
            return false;
        }
        self.detector.clear_activity();
        self.trigger = None;
        self.selection.active.store(false, Ordering::Release);
        self.selection.activity.fetch_add(1, Ordering::AcqRel);
        self.capacity.clear();
        self.capacity.notified = false;
        true
    }
}

#[derive(Default)]
struct DeferredAdmission {
    state: Option<RecorderCapacity>,
    cancelled: Option<Arc<AtomicBool>>,
    notified: bool,
}

impl DeferredAdmission {
    fn clear(&mut self) {
        self.state = None;
        if let Some(cancelled) = self.cancelled.take() {
            cancelled.store(true, Ordering::Release);
        }
    }

    fn requalify(&mut self) {
        self.clear();
        self.state = Some(RecorderCapacity::Requalify);
    }
}

struct Coordinator<'a> {
    core: Orchestrator<'a>,
    settings: &'a Settings,
    signals: &'a Signals,
    requests: Receiver<Request>,
    storage: Worker<workers::StorageOperation, workers::StorageReport>,
    source: Worker<SourceOperation, SourceReport>,
    recorder: Worker<RecordOperation, RecordReport>,
    publisher: Worker<workers::PublicationOperation, workers::PublicationReport>,
    units: SyncSender<(SessionId, MediaLease)>,
    pending_intent: Option<ReplyPort<Reply>>,
    events: Events,
    manual: Manual,
    last_event: Option<Incident>,
    admission: Option<StartupAdmission>,
    archive: Option<Arc<Mutex<MediaStorage>>>,
    media: Option<MediaSession>,
    retry: Option<(RetryId, Instant)>,
    retry_rollover_stop: Option<Instant>,
    recording: RecordingStatus,
    recording_start: Option<StartingRecording>,
    publication_in_flight: bool,
    publication_failed: bool,
    publication_status: PublicationStatus,
    refresh_publication: Instant,
    refresh_snapshot: Instant,
    started: Instant,
    shutting_down: bool,
}

impl Coordinator<'_> {
    fn run(&mut self, initial: Option<MediaEffect>) -> io::Result<()> {
        let mut announced = self.signals.checked_admission.is_none();
        if announced {
            self.signals.notify(Notice::Started, 1);
        }
        self.check_shutdown();
        if !self.shutting_down {
            self.dispatch(initial);
        }
        loop {
            self.check_shutdown();
            // The checked route policy is published before delivery opens.
            if !announced
                && !self.shutting_down
                && self
                    .signals
                    .checked_admission
                    .as_ref()
                    .is_some_and(StartupAdmission::delivery_ready)
            {
                self.signals.notify(Notice::Started, 1);
                announced = true;
            }
            self.core
                .set_adapter_availability(if self.signals.available.load(Ordering::Acquire) {
                    AdapterAvailability::Available
                } else {
                    AdapterAvailability::Unavailable
                });
            self.poll_workers();
            if !self.shutting_down
                && !self.core.surveillance_admitted()
                && self.pending_intent.is_none()
                && self
                    .admission
                    .as_ref()
                    .is_some_and(StartupAdmission::complete)
            {
                let effect = self.core.admit_surveillance();
                self.dispatch(effect);
            }
            for _ in 0..INGRESS {
                let Ok(request) = self.requests.try_recv() else {
                    break;
                };
                self.check_shutdown();
                match request {
                    Request::Control(command, reply) => self.request(command, reply),
                    Request::Event(request) => self.request_event(request),
                    Request::Manual(command, stop, reply) => {
                        self.request_manual(command, stop, reply)
                    }
                }
            }
            self.check_shutdown();
            if self.core.is_shutdown_complete() && !self.manual.pending() {
                // No recorder can queue another stop once shutdown is complete.
                if self.retry_rollover_stop.is_some()
                    && let Some(archive) = &self.archive
                {
                    flush_rollover_stops(archive).map_err(|error| {
                        self.signals.notify(
                            Notice::RecordingWriteFailed(recording::archive_write_error(error)),
                            1,
                        );
                        io::Error::other(format!("could not save the recording stop: {error}"))
                    })?;
                }
                if let Some(archive) = &self.archive
                    && archive
                        .lock()
                        .is_ok_and(|store| store.has_pending_preview_closures())
                {
                    flush_preview_closures(archive).map_err(|error| {
                        io::Error::other(format!("could not save the preview closure: {error}"))
                    })?;
                }
                return Ok(());
            }
            if self
                .retry_rollover_stop
                .is_some_and(|due| Instant::now() >= due)
            {
                let _ = self.persist_rollover_stop();
            }
            if let Some((retry, at)) = self.retry
                && Instant::now() >= at
            {
                self.retry = None;
                self.complete(MediaCompletion::RetryElapsed(retry));
            }
            self.poll_media();
            self.retry_recording_admission();
            self.poll_manual();
            self.poll_publication();
            thread::park_timeout(
                if self.media.is_some()
                    || self.pending_intent.is_some()
                    || self.events.has_pending()
                    || self.manual.pending()
                    || self.shutting_down
                {
                    POLL
                } else {
                    IDLE_POLL
                },
            );
        }
    }

    fn persist_rollover_stop(&mut self) -> Result<(), crate::storage::MediaError> {
        let archive = self.archive.as_ref().expect("queued archive stop");
        match persist_next_rollover_stop(archive) {
            Ok(more) => {
                self.retry_rollover_stop = more.then(Instant::now);
                self.refresh_publication = Instant::now();
                Ok(())
            }
            Err(error) => {
                self.retry_rollover_stop = Some(Instant::now() + WORKER_RETRY);
                self.signals.notify(
                    Notice::RecordingWriteFailed(recording::archive_write_error(error)),
                    1,
                );
                Err(error)
            }
        }
    }

    fn check_shutdown(&mut self) {
        if !self.shutting_down && self.signals.shutdown.load(Ordering::Acquire) {
            self.shutting_down = true;
            self.events.stop_pending();
            self.manual.cancel(ManualError::Stopped);
            self.signals.notify(Notice::ShuttingDown, 1);
            let effect = self.core.begin_shutdown();
            self.quiesce_capture();
            if let Some(MediaEffect::CancelAcquisition(id)) = effect
                && self.media.is_none()
            {
                self.manual.deferred = None;
                // Shutdown won before acquisition was dispatched.
                self.complete(MediaCompletion::Acquisition(id, EffectOutcome::Cancelled));
            } else {
                self.dispatch(effect);
            }
        }
    }

    fn authorize_requester(&self, origin: ControlOrigin) -> Result<(), Denial> {
        self.signals.authorize_requester(origin)
    }

    fn request(&mut self, command: Command, request: ReplyPort<Reply>) {
        let result = match self.authorize_requester(request.origin) {
            Ok(()) => self.core.request(request.origin, command),
            Err(denial) => ControlResult::Denied(denial),
        };
        if command == Command::Disarm
            && matches!(
                result,
                ControlResult::WriteIntent(_) | ControlResult::Acknowledged(_)
            )
        {
            self.manual.cancel(ManualError::Cancelled);
        }
        let reply = match result {
            ControlResult::Denied(denial) => Reply::Denied(denial),
            ControlResult::Busy => Reply::Busy,
            ControlResult::Acknowledged(desired) => Reply::Acknowledged(desired),
            ControlResult::Status(lifecycle) => Reply::Status(self.status(lifecycle)),
            ControlResult::WriteIntent(write) => {
                assert!(self.core.is_pending_intent(write) && self.pending_intent.is_none());
                self.pending_intent = Some(request);
                self.storage.send(workers::StorageOperation::Write(write));
                return;
            }
        };
        request.reply(reply);
    }

    fn status(&self, lifecycle: Status) -> ServiceStatus {
        let quiesced = self
            .media
            .as_ref()
            .and_then(|media| media.stopping.as_ref())
            .is_some_and(|stop| stop.drain.sources_stopped() || stop.source_closed);
        let unavailable = if !quiesced && (self.media.is_some() || self.manual.owns_source()) {
            TrackState::Starting
        } else {
            TrackState::Stopped
        };
        let tracks = self
            .media
            .as_ref()
            .filter(|_| !quiesced)
            .and_then(|media| media.tracks)
            .or_else(|| self.manual.temporary_status());
        let microphone = if self.settings.audio().enabled {
            tracks.map_or(unavailable, |tracks| tracks.microphone.state)
        } else {
            TrackState::Disabled
        };
        ServiceStatus {
            lifecycle,
            camera: tracks.map_or(unavailable, |tracks| tracks.camera.state),
            microphone,
            recording: self.recording,
            publication: self.publication_status,
            last_event: self.last_event,
            calibration: self.media.as_ref().and_then(|media| media.calibration),
            uptime: self.started.elapsed(),
            shutting_down: self.shutting_down,
        }
    }

    fn complete(&mut self, completion: MediaCompletion) {
        if let MediaCompletion::SourceLost(id) = completion
            && self.media.as_ref().is_some_and(|media| media.id == id)
        {
            self.quiesce_capture();
        }
        self.update_media(|core| core.complete_media(completion));
    }

    fn update_media(&mut self, update: impl FnOnce(&mut Orchestrator<'_>) -> Option<MediaEffect>) {
        let previous = self.core.status();
        let previous_write_failure = self.core.recording_write_failure();
        let effect = update(&mut self.core);
        let status = self.core.status();
        match (previous.last_media_failure, status.last_media_failure) {
            (old, Some(failure)) if old != Some(failure) => {
                self.signals.notify(Notice::MediaFailed(failure), 1);
            }
            (Some(_), None) => self.signals.notify(Notice::MediaRecovered, 1),
            _ => {}
        }
        match (previous_write_failure, self.core.recording_write_failure()) {
            (old, Some((id, error))) if old.is_none_or(|(failed, _)| failed != id) => {
                self.signals.notify(Notice::RecordingWriteFailed(error), 1);
            }
            (Some(_), None) => self.signals.notify(Notice::RecordingWriteRecovered, 1),
            _ => {}
        }
        self.dispatch(effect);
    }

    fn dispatch(&mut self, effect: Option<MediaEffect>) {
        match effect {
            Some(MediaEffect::Acquire(_) | MediaEffect::ScheduleRetry { .. })
                if self.signals.shutdown.load(Ordering::Acquire) =>
            {
                self.check_shutdown();
            }
            Some(MediaEffect::Acquire(id)) if self.manual.owns_source() => {
                self.manual.cancel(ManualError::Cancelled);
                self.manual.deferred = Some(id);
            }
            Some(MediaEffect::Acquire(id)) => {
                let cancel_open = Arc::new(AtomicBool::new(false));
                self.source.send(SourceOperation::Open(
                    SourceOwner::Surveillance(id),
                    SourceMode::Surveillance,
                    Arc::clone(&cancel_open),
                ));
                self.media = Some(MediaSession {
                    id,
                    cancel_open,
                    source: None,
                    stopping: None,
                    retry_stop: None,
                    detector: Detector::new(self.settings.detector_config())
                        .expect("validated detector settings"),
                    tracks: None,
                    camera_outage: None,
                    calibration: None,
                    ready: false,
                    observed_generation: None,
                    trigger: None,
                    trigger_admitted: false,
                    seal_at: None,
                    epoch: None,
                    selection: Arc::default(),
                    capacity: DeferredAdmission::default(),
                    pending_unit: None,
                    sealing_units: VecDeque::new(),
                    sealing_counts: [0; 2],
                });
            }
            Some(MediaEffect::CancelAcquisition(id)) if self.manual.deferred == Some(id) => {
                self.manual.deferred = None;
                self.complete(MediaCompletion::Acquisition(id, EffectOutcome::Cancelled));
            }
            Some(MediaEffect::CancelAcquisition(id)) => {
                let media = self.media.as_mut().expect("acquisition session");
                assert_eq!(media.id, id);
                media.stopping.as_mut().unwrap().completion = Some(Close::Acquisition);
            }
            Some(MediaEffect::ScheduleRetry { retry, delay }) => {
                self.retry = Some((retry, Instant::now() + delay));
            }
            Some(MediaEffect::CancelRetry(retry)) => {
                if self.retry.is_some_and(|(active, _)| active == retry) {
                    self.retry = None;
                }
            }
            Some(MediaEffect::StartRecording(id)) => {
                let cancelled = Arc::new(AtomicBool::new(false));
                let media = self.media.as_mut().expect("recording session");
                let retry = media.capacity.state.is_some();
                let parent = match media.capacity.state {
                    Some(RecorderCapacity::Available(attempt)) => attempt.parent,
                    _ => None,
                };
                media.capacity.clear();
                let attempt = RecordingAttempt {
                    id,
                    trigger: media.trigger.expect("recording trigger"),
                    retry,
                    parent,
                };
                self.recorder
                    .send(RecordOperation::Start(attempt, Arc::clone(&cancelled)));
                self.recording_start = Some(StartingRecording {
                    attempt,
                    cancelled,
                    superseded: false,
                });
                self.recording = RecordingStatus::Starting;
            }
            Some(MediaEffect::CancelRecordingStart(id)) => {
                if let Some(start) = &self.recording_start
                    && start.attempt.id == id
                {
                    start.cancelled.store(true, Ordering::Release);
                }
            }
            Some(MediaEffect::Finalize(id)) => {
                self.recording = RecordingStatus::Sealing;
                let media = self.media.as_mut().expect("sealing session");
                let cut = media.seal_at.take();
                let through =
                    cut.unwrap_or_else(|| media.epoch.expect("active capture epoch").elapsed());
                self.recorder.send(RecordOperation::Finalize {
                    id,
                    through,
                    interrupted: cut.is_none(),
                    stopping: Arc::clone(&media.cancel_open),
                });
            }
            Some(MediaEffect::Release(id)) => {
                let media = self.media.as_mut().expect("releasing session");
                assert_eq!(media.id, id);
                media.stopping.as_mut().unwrap().completion = Some(Close::Release);
                self.recorder.send(RecordOperation::Release(id));
                if media.retry_stop.is_some() {
                    self.complete(MediaCompletion::Release(id, EffectOutcome::Failed));
                }
            }
            None => {}
        }
    }

    fn quiesce_capture(&mut self) {
        if let Some(media) = &self.media {
            media.selection.active.store(false, Ordering::Release);
            media.selection.activity.fetch_add(1, Ordering::AcqRel);
        }
        let Some(media) = &mut self.media else { return };
        if media.stopping.is_some() {
            return;
        }
        if let (Some(start), Some(source)) = (&mut self.recording_start, &media.source) {
            start.fence_generation(source.status().camera.generation);
        }
        // The production acquisition worker observes this flag as well.
        // Set it on teardown even if recording is already sealing.
        media.cancel_open.store(true, Ordering::Release);
        media.camera_outage = None;
        media.trigger = None;
        media.capacity.clear();
        media.pending_unit = None;
        media.sealing_units.clear();
        media.sealing_counts = [0; 2];
        media.stopping = Some(SourceTeardown {
            drain: Arc::new(LeaseDrain::new(!media.ready)),
            completion: None,
            source_closed: false,
        });
        self.dispatch_quiescence();
        self.manual.surveillance_stopping();
    }

    fn dispatch_quiescence(&mut self) {
        if let Some(media) = &mut self.media
            && let Some(source) = media.source.take()
        {
            let teardown = media.stopping.as_ref().expect("source teardown");
            self.source.send(SourceOperation::Quiesce(
                media.id,
                source,
                Arc::clone(&teardown.drain),
            ));
        }
    }

    fn finish_capture(&mut self) {
        let media = self.media.take().expect("completed capture");
        let completion = match media.stopping.and_then(|stop| stop.completion) {
            Some(Close::Release) => MediaCompletion::Release(media.id, EffectOutcome::Succeeded),
            Some(Close::Acquisition) => {
                MediaCompletion::Acquisition(media.id, EffectOutcome::Cancelled)
            }
            None => MediaCompletion::Acquisition(media.id, EffectOutcome::Failed),
        };
        self.complete(completion);
    }

    fn finish_teardown(&mut self) {
        if self
            .media
            .as_ref()
            .and_then(|media| media.stopping.as_ref())
            .is_some_and(|stop| {
                stop.source_closed && stop.completion.is_some() && stop.drain.recorder_released()
            })
        {
            self.finish_capture();
        }
    }

    fn poll_workers(&mut self) {
        if let Some(report) = self.storage.receive() {
            self.check_shutdown();
            match report {
                workers::StorageReport::Written(write, result) => {
                    self.intent_written(write, result)
                }
                workers::StorageReport::History(result) => {
                    if !self.shutting_down {
                        self.event_history(result);
                    }
                }
            }
        }
        if let Some(report) = self.source.receive() {
            self.check_shutdown();
            match report.owner() {
                SourceOwner::Manual(_) => self.temporary_report(report),
                SourceOwner::Surveillance(id) => self.surveillance_source_report(id, report),
            }
        }
        if let Some(report) = self.recorder.receive() {
            self.check_shutdown();
            if matches!(
                report,
                RecordReport::Started(_, EffectOutcome::Failed | EffectOutcome::Cancelled)
                    | RecordReport::Finalized(..)
            ) {
                // These completions can start a new recording immediately.
                self.poll_media();
                self.check_shutdown();
            }
            match report {
                RecordReport::Started(attempt, result) => {
                    if !self.matches_recording_start(attempt) {
                        return;
                    }
                    let id = attempt.id;
                    if self.retry_superseded(attempt)
                        || (attempt.parent.is_some() && result == EffectOutcome::Cancelled)
                    {
                        if result == EffectOutcome::Succeeded {
                            self.recorder.send(RecordOperation::Discard(attempt));
                        } else {
                            self.finish_superseded(attempt);
                        }
                        return;
                    }
                    self.recording_start = None;
                    if attempt.retry && result == EffectOutcome::Succeeded {
                        self.recorder.send(RecordOperation::Confirm(attempt));
                    }
                    if let Some(media) = &mut self.media {
                        if result == EffectOutcome::Succeeded {
                            media.trigger_admitted |= media
                                .trigger
                                .is_some_and(|trigger| trigger.at == attempt.trigger.at);
                            media.capacity.notified = false;
                            if let Some((parent, _)) = attempt.parent {
                                let mut deferred = media.selection.deferred_parent.lock().unwrap();
                                if deferred.as_ref().is_some_and(|d| d.parent == parent.media) {
                                    deferred.take();
                                }
                            }
                        } else {
                            media.seal_at = None;
                            if media.clear_reopened_unadmitted_trigger(attempt) {
                                let _ = self.core.detector_activity(media.id, false);
                            }
                        }
                    }
                    self.recording = if result == EffectOutcome::Succeeded {
                        RecordingStatus::Active
                    } else {
                        RecordingStatus::Idle
                    };
                    self.complete(MediaCompletion::RecordingStart(id, result));
                }
                RecordReport::ConfirmRequested(attempt) => {
                    if !self.matches_recording_start(attempt) {
                        return;
                    }
                    if self.retry_superseded(attempt) {
                        self.recorder.send(RecordOperation::Discard(attempt));
                        return;
                    }
                    // A cancelled retry settles through its own cancellation.
                    let start = self.recording_start.as_ref().expect("matching attempt");
                    if !start.cancelled.load(Ordering::Acquire) {
                        self.recorder.send(RecordOperation::Confirm(attempt));
                    }
                }
                RecordReport::CapacityRejected(attempt) => {
                    if !self.matches_recording_start(attempt) {
                        return;
                    }
                    if self.retry_superseded(attempt) {
                        self.finish_superseded(attempt);
                        return;
                    }
                    let cancelled = self
                        .recording_start
                        .take()
                        .expect("matching attempt")
                        .cancelled;
                    self.recording = RecordingStatus::Idle;
                    self.complete(MediaCompletion::RecordingCapacityRejected(attempt.id));
                    if let Some(media) = &mut self.media {
                        media.seal_at = None;
                        if media.clear_reopened_unadmitted_trigger(attempt) {
                            let _ = self.core.detector_activity(media.id, false);
                        }
                        if let Some(trigger) = media.trigger
                            && self.core.recording_admission_deferred(attempt.id.session())
                        {
                            let camera = media.source.as_ref().map(|source| source.status().camera);
                            media.capacity.cancelled = Some(cancelled);
                            if trigger == attempt.trigger
                                && camera
                                    .is_some_and(|camera| camera.generation == trigger.generation)
                            {
                                media.capacity.state = Some(RecorderCapacity::Waiting(attempt));
                            } else {
                                media.capacity.requalify();
                            }
                            if self.archive.is_some() && !media.capacity.notified {
                                media.capacity.notified = true;
                                self.signals
                                    .notify(Notice::MediaFailed(MediaFailure::RecordingStart), 1);
                            }
                        } else {
                            cancelled.store(true, Ordering::Release);
                        }
                    }
                }
                RecordReport::Rollover(id, disposition) => {
                    self.poll_media();
                    if self.core.defer_rollover(id) {
                        self.recording = RecordingStatus::Idle;
                    }
                    if self.core.recording_admission_deferred(id.session())
                        && let Some(media) = &mut self.media
                        && let Some(trigger) = media.trigger
                    {
                        if let RecorderRollover::Capacity {
                            parent,
                            cut,
                            generation,
                            activity,
                        } = disposition
                            && trigger.generation == generation
                            && media.selection.activity.load(Ordering::Acquire) == activity
                            && media.observed_generation == Some(generation)
                        {
                            media.capacity.state =
                                Some(RecorderCapacity::Available(RecordingAttempt {
                                    id,
                                    trigger,
                                    retry: true,
                                    parent: Some((parent, cut)),
                                }));
                            media.capacity.notified = true;
                            self.signals.notify(
                                Notice::RecordingWriteFailed(RecordingWriteError::ArchiveFull),
                                1,
                            );
                        } else {
                            media.capacity.requalify();
                        }
                    }
                    self.refresh_publication = Instant::now();
                }
                RecordReport::CapacityAvailable(attempt) => {
                    if let Some(media) = &mut self.media
                        && media.capacity.state == Some(RecorderCapacity::Waiting(attempt))
                        && media.source.as_ref().is_some_and(|source| {
                            source.status().camera.generation == attempt.trigger.generation
                        })
                    {
                        media.capacity.state = Some(RecorderCapacity::Available(attempt));
                    }
                }
                RecordReport::Discarded(attempt) => {
                    if self.matches_recording_start(attempt) {
                        self.finish_superseded(attempt);
                    }
                }
                RecordReport::WriteConfirmed(id) => {
                    self.complete(MediaCompletion::RecordingWriteConfirmed(id));
                }
                RecordReport::WriteFailed(id, error) => {
                    self.complete(MediaCompletion::RecordingWriteFailed(id, error));
                }
                RecordReport::SealSettled(id, committed, outcome) => {
                    self.update_media(|core| {
                        core.complete_seal(id, committed, outcome);
                        None
                    });
                    if !self.publication_failed {
                        self.refresh_publication = Instant::now();
                    }
                }
                RecordReport::Finalized(id, result) => {
                    if result == EffectOutcome::Failed && self.archive.is_some() {
                        self.retry_rollover_stop = Some(Instant::now());
                    }
                    if !self.publication_failed {
                        self.refresh_publication = Instant::now();
                    }
                    self.recording = RecordingStatus::Idle;
                    self.complete(MediaCompletion::Finalization(id, result));
                }
                RecordReport::Released(id) => {
                    let media = self.media.as_ref().expect("releasing session");
                    assert_eq!(media.id, id);
                    media.stopping.as_ref().unwrap().drain.release_recorder();
                    self.finish_teardown();
                }
            }
        }
    }

    fn matches_recording_start(&self, attempt: RecordingAttempt) -> bool {
        self.recording_start
            .as_ref()
            .is_some_and(|start| start.attempt == attempt)
    }

    fn retry_superseded(&mut self, attempt: RecordingAttempt) -> bool {
        let Some(start) = self
            .recording_start
            .as_mut()
            .filter(|start| start.attempt == attempt)
        else {
            return false;
        };
        if let Some(source) = self.media.as_ref().and_then(|media| media.source.as_ref()) {
            start.fence_generation(source.status().camera.generation);
        }
        start.superseded
    }

    fn finish_superseded(&mut self, attempt: RecordingAttempt) {
        self.recording_start = None;
        self.recording = RecordingStatus::Idle;
        self.complete(MediaCompletion::RecordingCapacityRejected(attempt.id));
        if let Some(media) = &mut self.media {
            media.seal_at = None;
            if media.trigger.is_some() && self.core.recording_admission_deferred(media.id) {
                media.capacity.requalify();
            }
        }
    }

    fn retry_recording_admission(&mut self) {
        let Some(media) = &mut self.media else { return };
        let Some(trigger) = media.trigger else { return };
        let requalified = match media.capacity.state {
            Some(RecorderCapacity::Requalify) => true,
            Some(RecorderCapacity::Available(attempt)) => attempt.trigger == trigger,
            _ => false,
        };
        if requalified && let Some(source) = &media.source {
            let camera = source.status().camera;
            if camera.state == TrackState::Running
                && media.observed_generation == Some(camera.generation)
                && trigger.generation == camera.generation
            {
                let effect = self.core.recording_capacity_available(media.id);
                self.dispatch(effect);
            }
        }
    }

    fn surveillance_source_report(&mut self, id: SessionId, report: SourceReport) {
        match report {
            SourceReport::Opened(_, Ok(source)) => {
                let media = self.media.as_mut().expect("opening capture");
                assert_eq!(id, media.id);
                let epoch = CaptureEpoch::sample(source.elapsed());
                media.epoch = Some(epoch);
                if media.stopping.is_none() {
                    self.recorder.send(RecordOperation::Begin(
                        id,
                        epoch,
                        source.video_publication_wait(),
                        Arc::clone(&media.selection),
                    ));
                }
                media.source = Some(source);
                if media.stopping.is_some() {
                    self.dispatch_quiescence();
                }
            }
            SourceReport::Opened(_, Err(_)) | SourceReport::Closed(_) => {
                if let SourceReport::Opened(_, Err(error @ CaptureError::ScratchRejected(_))) =
                    report
                {
                    self.signals.notify(Notice::SourceOpenFailed(error), 1);
                }
                let media = self.media.as_mut().expect("closed capture");
                assert_eq!(media.id, id);
                if let Some(teardown) = &mut media.stopping {
                    teardown.source_closed = true;
                    media.retry_stop = None;
                    self.finish_teardown();
                } else {
                    self.finish_capture();
                }
            }
            SourceReport::CloseFailed(_, source) => {
                let media = self.media.as_mut().expect("stopping capture");
                assert_eq!(media.id, id);
                media.source = Some(source);
                media.retry_stop = Some(Instant::now() + WORKER_RETRY);
                if matches!(
                    media.stopping.as_ref().unwrap().completion,
                    Some(Close::Release)
                ) {
                    self.complete(MediaCompletion::Release(id, EffectOutcome::Failed));
                } else {
                    self.signals
                        .notify(Notice::MediaFailed(MediaFailure::Release), 1);
                }
            }
        }
    }

    fn intent_written(&mut self, write: IntentWrite, result: Result<(), StorageError>) {
        if let Some(completion) = self.core.complete_intent(write, outcome(&result)) {
            let request = self.pending_intent.take().expect("reserved intent reply");
            let (reply, effect) = match completion {
                IntentCompletion::Acknowledged { desired, media } => {
                    if desired == DesiredState::Armed && self.manual.owns_source() {
                        self.manual.cancel(ManualError::Cancelled);
                    } else if desired == DesiredState::Disarmed {
                        self.quiesce_capture();
                    }
                    (Reply::Acknowledged(desired), media)
                }
                IntentCompletion::WriteFailed => {
                    let error = result.expect_err("failed transaction");
                    self.signals.notify(Notice::IntentFailed(error), 1);
                    (Reply::WriteFailed(error), None)
                }
            };
            let reply = self
                .authorize_requester(request.origin)
                .err()
                .map_or(reply, Reply::Denied);
            request.reply(reply);
            self.dispatch(effect);
        }
    }

    fn poll_media(&mut self) {
        let Some(media) = self.media.as_mut() else {
            return;
        };
        if media.stopping.is_some() {
            if media.retry_stop.is_some_and(|at| Instant::now() >= at) {
                self.dispatch_quiescence();
            }
            return;
        }
        let Some(source) = &media.source else { return };
        let observation = source.observe_media(MEDIA_BATCH);
        for event in &observation.events {
            if let (Source::Camera, EventKind::Lost(_)) = (event.source, event.kind) {
                media.selection.camera_lost(event.generation, event.at);
            }
        }

        if observation.camera_recovery_dropped {
            media.camera_outage = None;
        }
        for event in observation.camera_notices {
            CameraOutage::observe(
                &mut media.camera_outage,
                event,
                self.recording,
                self.signals,
            );
        }
        // A recovery already queued may close the outage within grace. A
        // terminal session uses the lifecycle failure path below.
        if !observation.camera_notices_pending
            && !matches!(
                observation.camera_state,
                TrackState::Exhausted | TrackState::Stopped
            )
            && let Some(CameraOutage::Deferred(at)) = media.camera_outage
            && (self.recording != RecordingStatus::Idle
                || observation.elapsed.saturating_sub(at) >= IDLE_CAMERA_NOTICE_GRACE)
        {
            self.signals.notify(CAMERA_PROCESS_EXIT, 1);
            media.camera_outage = Some(CameraOutage::Reported);
        }

        for event in observation.events {
            let notice = match (event.source, event.kind) {
                (
                    Source::Camera,
                    EventKind::Lost(_)
                    | EventKind::Recovered
                    | EventKind::EncoderFallback(_)
                    | EventKind::Discontinuity(Gap::TimestampReset),
                ) => continue,
                (
                    source,
                    EventKind::Lost(failure)
                    | EventKind::AudioDegraded(failure)
                    | EventKind::EncoderFallback(failure),
                ) => Notice::TrackFailed(source, failure),
                (source, EventKind::Recovered) => Notice::TrackRecovered(source),
                (
                    _,
                    EventKind::Discontinuity(
                        Gap::QueueFull | Gap::ScratchLimit | Gap::UnitLimit | Gap::ScratchIo,
                    ),
                ) => Notice::Pressure(Pressure::Capture),
                _ => continue,
            };
            self.signals.notify(notice, event.occurrences);
        }

        let tracks = source.status();
        let previous_tracks = media.tracks.replace(tracks);
        media.selection.audio_running.store(
            tracks.microphone.state == TrackState::Running,
            Ordering::Release,
        );
        let camera = tracks.camera;
        media
            .selection
            .observe_camera(previous_tracks.map(|tracks| tracks.camera), camera, || {
                source.elapsed()
            });
        let id = media.id;
        self.manual.camera_state(id, camera);
        if matches!(camera.state, TrackState::Exhausted | TrackState::Stopped) {
            self.complete(MediaCompletion::SourceLost(id));
            return;
        }

        let timeout =
            Duration::from_secs(u64::from(self.settings.camera().startup_timeout_seconds));
        let ready_at = if media.ready {
            None
        } else {
            source.first_video_ready_at()
        };
        if ready_at.is_some_and(|at| source.elapsed().saturating_sub(at) >= timeout) {
            self.complete(MediaCompletion::SourceLost(id));
            return;
        }
        if matches!(media.capacity.state, Some(RecorderCapacity::Waiting(attempt) | RecorderCapacity::Available(attempt))
            if attempt.trigger.generation != camera.generation)
        {
            media.capacity.requalify();
        }
        media
            .selection
            .generation
            .store(camera.generation, Ordering::Release);
        if camera.state != TrackState::Running
            && media.selection.active.swap(false, Ordering::AcqRel)
        {
            media.selection.activity.fetch_add(1, Ordering::AcqRel);
        }
        if let Some(start) = &mut self.recording_start {
            start.fence_generation(camera.generation);
        }
        let mut activity = None;
        if camera.state == TrackState::Running
            && let Some(frame) = source.take_gray()
        {
            let current = source.status().camera;
            let config = self.settings.detection();
            let confirming_since = media.detector.confirming_since();
            if current.state == TrackState::Running
                && current.generation == frame.generation
                && frame.width == config.width
                && frame.height == config.height
                && let Ok(result) = {
                    let source_changed = media
                        .observed_generation
                        .is_some_and(|generation| generation != frame.generation);
                    #[cfg(test)]
                    let qualified_fixture = source.uses_qualified_video_fixture();
                    #[cfg(not(test))]
                    let qualified_fixture = false;
                    if qualified_fixture {
                        media.detector.observe_with_gap(
                            frame.timestamp,
                            &frame.pixels,
                            source_changed,
                        )
                    } else {
                        media.detector.observe_surveillance(
                            frame.timestamp,
                            &frame.pixels,
                            source_changed,
                            source.elapsed(),
                            timeout,
                            media.trigger_admitted
                                || self.recording_start.as_ref().is_some_and(|start| {
                                    !start.attempt.retry
                                        && media.trigger.is_some_and(|trigger| {
                                            trigger.at == start.attempt.trigger.at
                                        })
                                }),
                        )
                    }
                }
            {
                if self.recording != RecordingStatus::Sealing && media.seal_at.is_none() {
                    media.selection.advance(frame.timestamp);
                }
                media.observed_generation = Some(frame.generation);
                activity = Some(result.active);
                if result.transition == Some(Transition::Stabilized) {
                    // Serialize with the recorder registering a capacity
                    // continuation. Fence replay before invalidating it.
                    let mut deferred = media.selection.deferred_parent.lock().unwrap();
                    if let Some(deferred) = deferred.take()
                        && deferred.generation == frame.generation
                        && deferred.activity == media.selection.activity.load(Ordering::Acquire)
                        && let Some(archive) = &self.archive
                    {
                        archive.lock().unwrap().queue_rollover_stop(
                            deferred.parent,
                            recording::capture_ns(frame.timestamp),
                        );
                        self.retry_rollover_stop = Some(Instant::now());
                    }
                    media.selection.activity.fetch_add(1, Ordering::AcqRel);
                    media.selection.active.store(false, Ordering::Release);
                } else {
                    media
                        .selection
                        .active
                        .store(result.active, Ordering::Release);
                }
                if result.transition == Some(Transition::Activated) {
                    *media.selection.confirmation.lock().unwrap() =
                        confirming_since.map(|since| (frame.generation, since, frame.timestamp));
                    media.trigger = Some(Trigger {
                        at: frame.timestamp,
                        generation: frame.generation,
                    });
                } else if result.active {
                    if let Some(trigger) = &mut media.trigger {
                        trigger.generation = frame.generation;
                    }
                } else {
                    if result.transition == Some(Transition::Stabilized)
                        && matches!(
                            self.recording,
                            RecordingStatus::Active | RecordingStatus::Starting
                        )
                    {
                        media.seal_at.get_or_insert(frame.timestamp);
                    }
                    media.trigger = None;
                    media.trigger_admitted = false;
                    if let Some(start) = &mut self.recording_start
                        && start.attempt.parent.is_some()
                    {
                        start.superseded = true;
                        start.cancelled.store(true, Ordering::Release);
                    }
                    media.capacity.clear();
                    media.capacity.notified = false;
                }
                if !media.ready {
                    let current = source.status().camera;
                    if current.state != TrackState::Running
                        || current.generation != frame.generation
                    {
                        media.detector = Detector::new(self.settings.detector_config())
                            .expect("validated detector settings");
                        media.observed_generation = None;
                        return;
                    }
                    let ready_at = ready_at.expect("running camera has a readiness timestamp");
                    let calibration = source.elapsed().saturating_sub(ready_at);
                    if calibration >= timeout {
                        self.complete(MediaCompletion::SourceLost(id));
                        return;
                    }
                    media.ready = true;
                    media.calibration = Some(calibration);
                    self.complete(MediaCompletion::Acquisition(id, EffectOutcome::Succeeded));
                    return;
                }
            }
        }
        if !media.ready {
            return;
        }

        let actual = self.core.status().actual;
        let collecting = self.manual.collecting();
        source.set_manual_consumer(collecting);
        if actual == ActualState::Finalizing && collecting && self.archive.is_none() {
            Self::collect_manual_backlog(self.settings, self.signals, &mut self.manual, media);
        } else if actual != ActualState::Stopping
            && (actual != ActualState::Finalizing || self.archive.is_some())
        {
            let mut saturated = false;
            let mut sent = false;
            for _ in 0..MEDIA_BATCH {
                let pending = media.pending_unit.take();
                let retrying = pending.is_some();
                let unit = pending
                    .or_else(|| {
                        let unit = media.sealing_units.pop_front()?;
                        media.sealing_counts[unit.info().codec.source().index()] -= 1;
                        Some(unit)
                    })
                    .or_else(|| {
                        let unit = source.take_unit()?;
                        self.manual.share_unit(&unit);
                        Some(unit)
                    });
                let Some(unit) = unit else { break };
                match self.units.try_send((id, unit)) {
                    Ok(()) => sent = true,
                    Err(TrySendError::Full((_, unit))) => {
                        media.pending_unit = Some(unit);
                        if !retrying {
                            self.signals
                                .notify(Notice::Pressure(Pressure::RecorderHandoff), 1);
                        }
                        saturated = true;
                        break;
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        panic!("recorder worker exited unexpectedly")
                    }
                }
            }
            if sent {
                self.recorder.wake();
            }
            if saturated && self.manual.collecting() {
                Self::collect_manual_backlog(self.settings, self.signals, &mut self.manual, media);
            }
        }
        if let Some(active) = activity {
            let effect = self.core.detector_activity(id, active);
            self.dispatch(effect);
        }
    }

    fn collect_manual_backlog(
        settings: &Settings,
        signals: &Signals,
        manual: &mut Manual,
        media: &mut MediaSession,
    ) {
        let limits = crate::camera::queue_limits(settings);
        let source = media.source.as_ref().expect("active source");
        for _ in 0..MEDIA_BATCH {
            let Some(unit) = source.take_unit() else {
                break;
            };
            manual.share_unit(&unit);
            let track = unit.info().codec.source();
            let index = track.index();
            if media.sealing_counts[index] < limits[index] {
                media.sealing_counts[index] += 1;
                media.sealing_units.push_back(unit);
            } else {
                // The durable gap is measured against committed coverage in
                // the selected window, where this lease will be absent.
                signals.notify(Notice::RecorderMediaDropped(track), 1);
            }
            if !manual.collecting() {
                break;
            }
        }
    }

    fn poll_publication(&mut self) {
        if let Some(report) = self.publisher.receive() {
            self.check_shutdown();
            match report {
                workers::PublicationReport::Polled(progress, event) => {
                    self.publication_in_flight = false;
                    self.publication_progress(progress);
                    if let Some(event) = event
                        && !self.shutting_down
                    {
                        self.signals.notify_event(event);
                        if !self.publication_failed {
                            self.refresh_publication = Instant::now();
                        }
                    }
                }
                workers::PublicationReport::Snapshot(status, event) => {
                    self.publication_in_flight = false;
                    self.publication_status = status;
                    if let Some(event) = event {
                        self.last_event = event;
                    }
                    self.refresh_snapshot = Instant::now() + STATUS_REFRESH;
                }
                workers::PublicationReport::Inspected(events) => {
                    if !self.shutting_down {
                        self.events_inspected(events);
                    }
                }
                workers::PublicationReport::Opened(file) => {
                    if !self.shutting_down {
                        self.event_media_opened(file);
                    }
                }
            }
        }
        if !self.shutting_down
            && !self.signals.startup_pending.load(Ordering::Acquire)
            && !self.publication_in_flight
        {
            let now = Instant::now();
            let operation = if now >= self.refresh_snapshot {
                workers::PublicationOperation::Snapshot
            } else if self.core.surveillance_admitted() && now >= self.refresh_publication {
                workers::PublicationOperation::Poll
            } else {
                return;
            };
            self.publisher.send(operation);
            self.publication_in_flight = true;
        }
    }

    fn publication_progress(&mut self, progress: PublicationProgress) {
        self.refresh_publication = Instant::now()
            + match progress {
                PublicationProgress::Accepted => {
                    self.refresh_snapshot = Instant::now();
                    if self.publication_failed {
                        self.signals.notify(Notice::PublicationRecovered, 1);
                        self.publication_failed = false;
                    }
                    Duration::ZERO
                }
                PublicationProgress::Retry => {
                    self.signals.notify(Notice::PublicationFailed, 1);
                    self.publication_failed = true;
                    WORKER_RETRY
                }
                PublicationProgress::Idle => STATUS_REFRESH,
            };
    }
}

fn persist_next_rollover_stop(archive: &Mutex<MediaStorage>) -> Result<bool, MediaError> {
    archive
        .lock()
        .map_err(|_| MediaError::File)?
        .persist_next_rollover_stop()
}

fn flush_rollover_stops(archive: &Mutex<MediaStorage>) -> Result<(), MediaError> {
    let deadline = Instant::now() + STOP_FLUSH_RETRY_WINDOW;
    loop {
        match persist_next_rollover_stop(archive) {
            Ok(false) => return Ok(()),
            Ok(true) => {}
            Err(MediaError::State(StorageError::Busy))
                if Instant::now() + WORKER_RETRY < deadline =>
            {
                thread::sleep(WORKER_RETRY);
            }
            Err(error) => return Err(error),
        }
    }
}

fn flush_preview_closures(archive: &Mutex<MediaStorage>) -> Result<(), MediaError> {
    let deadline = Instant::now() + STOP_FLUSH_RETRY_WINDOW;
    loop {
        let result = archive
            .lock()
            .map_err(|_| MediaError::File)?
            .persist_next_preview_closure();
        match result {
            Ok(false) => return Ok(()),
            Ok(true) => {}
            Err(MediaError::State(StorageError::Busy))
                if Instant::now() + WORKER_RETRY < deadline =>
            {
                thread::sleep(WORKER_RETRY);
            }
            Err(error) => return Err(error),
        }
    }
}

fn outcome<T, E>(result: &Result<T, E>) -> EffectOutcome {
    if result.is_ok() {
        EffectOutcome::Succeeded
    } else {
        EffectOutcome::Failed
    }
}
