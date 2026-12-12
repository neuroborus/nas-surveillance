//! Runtime coordinator and transport-neutral control for the surveillance service.

mod events;
mod manual;
mod workers;

pub use events::{
    DeliveryAttempt, DeliveryCommand, DeliveryOutcome, EventAvailability, EventCommand, EventError,
    EventMedia, EventMediaKind, EventNotification, EventReply, EventSummary, FinalizedRecording,
    MediaHandle, ReadyEvent, RecordingSummary,
};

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
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle, Thread},
    time::{Duration, Instant},
};

use crate::{
    camera::{
        Capture, CaptureError, CaptureStatus, EventKind, Gap, LeaseDrain, MediaLease, Source,
        SourceFailure, TrackState,
    },
    config::Settings,
    detection::{Detector, Transition},
    orchestrator::{
        ActualState, AdapterAvailability, Command, ControlOrigin, ControlResult, Denial,
        DesiredState, EffectOutcome, IntentCompletion, IntentWrite, MediaCompletion, MediaEffect,
        MediaFailure, Orchestrator, RecordingId, RecordingWriteError, RetryId, RouteId, SessionId,
        Status, authorize_origin,
    },
    storage::{Incident, IncidentId, Storage, StorageError},
};
use events::{EventRequest, Events};
use manual::Manual;
use workers::{
    RecordOperation, RecordReport, SourceMode, SourceOperation, SourceOwner, SourceReport,
    SourceSession, Worker, worker,
};

const INGRESS: usize = 16;
const REPLIES: usize = 32;
const MEDIA_BATCH: usize = 32;
const POLL: Duration = Duration::from_millis(5);
const IDLE_POLL: Duration = Duration::from_millis(50);
const WORKER_RETRY: Duration = Duration::from_millis(100);
const STATUS_REFRESH: Duration = Duration::from_secs(1);

/// Inputs to the recorder arrive in publication order on one worker. The
/// recorder owns any bounded pre-roll, timestamp ordering, and gap handling.
pub trait Recorder: Send + 'static {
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
    /// Check promptly whether admission can be retried after a capacity rejection.
    /// The worker polls this while waiting and stops at release or the next start.
    fn capacity_available(&mut self, session: SessionId) -> bool;
    /// Seal and close even on failure. Store any publishable part in the
    /// durable backlog consumed by the publication port.
    fn finalize(&mut self, recording: RecordingId) -> EffectOutcome;
    /// Clear all buffers and leases for this acquisition before returning.
    fn release(&mut self, session: SessionId);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecorderStart {
    Started,
    CapacityRejected,
    Failed,
    Cancelled,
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

    /// Take one preview-ready or finalized-recording transition. Preview
    /// readiness can be reported while the recorder is still active.
    fn take_ready_event(&mut self, _shutdown: &AtomicBool) -> Option<ReadyEvent> {
        None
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
    RecorderInput,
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
    TrackRecovered(Source),
    IntentFailed(StorageError),
    Pressure(Pressure),
    PublicationFailed,
    PublicationRecovered,
}

impl Notice {
    fn same_kind(self, other: Self) -> bool {
        match (self, other) {
            (Self::TrackFailed(a, _), Self::TrackFailed(b, _))
            | (Self::TrackRecovered(a), Self::TrackRecovered(b)) => a == b,
            (Self::Pressure(a), Self::Pressure(b)) => a == b,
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
    available: AtomicBool,
    replies: AtomicUsize,
    requester_revocations: Vec<(ControlOrigin, Arc<AtomicBool>)>,
    event_handles: events::HandleIssuer,
    notices: Mutex<VecDeque<DestinationNotices>>,
}

struct DestinationNotices {
    route: RouteId,
    pending: VecDeque<Notification>,
    events: VecDeque<EventNotification>,
}

impl Signals {
    fn authorize_requester(&self, origin: ControlOrigin) -> Result<(), Denial> {
        authorize_origin(origin, |_, _| {
            self.revocation(origin)
                .is_some_and(|flag| !flag.load(Ordering::Acquire))
        })
    }

    fn revocation(&self, origin: ControlOrigin) -> Option<&Arc<AtomicBool>> {
        self.requester_revocations
            .iter()
            .find_map(|(pair, flag)| (*pair == origin).then_some(flag))
    }

    fn new(routes: &[RouteId], origins: &[(crate::orchestrator::ActorId, RouteId)]) -> Self {
        Self {
            shutdown: AtomicBool::new(false),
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
                    .map(|&route| DestinationNotices {
                        route,
                        pending: VecDeque::new(),
                        events: VecDeque::new(),
                    })
                    .collect(),
            ),
        }
    }

    fn notify(&self, notice: Notice, occurrences: u64) {
        for destination in &mut *self.notices.lock().unwrap() {
            let previous = destination
                .pending
                .iter()
                .position(|pending| pending.notice.same_kind(notice))
                .and_then(|index| destination.pending.remove(index));
            destination.pending.push_back(Notification {
                destination: destination.route,
                notice,
                occurrences: occurrences
                    .saturating_add(previous.map_or(0, |entry| entry.occurrences)),
            });
        }
    }

    fn take_notification(&self, verified_private: Option<&[RouteId]>) -> Option<Notification> {
        let mut notices = self.notices.lock().unwrap();
        let index = notices.iter().position(|destination| {
            !destination.pending.is_empty()
                && verified_private.is_none_or(|routes| routes.contains(&destination.route))
        })?;
        let mut destination = notices.remove(index)?;
        let result = destination.pending.pop_front();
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
    Manual(ManualCommand, ReplyPort<Result<ManualReply, ManualError>>),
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
        self.signals.take_notification(None)
    }

    /// Take a health notice for a configured route the caller currently verifies.
    /// Notices for other routes stay queued.
    pub fn take_verified_notification(&self, verified_private: &[RouteId]) -> Option<Notification> {
        self.signals.take_notification(Some(verified_private))
    }

    pub fn request_shutdown(&self) {
        self.signals.shutdown.store(true, Ordering::Release);
        self.coordinator.unpark();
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

/// Owns the coordinator and joins its workers on shutdown.
pub struct Service {
    control: Control,
    thread: Option<JoinHandle<()>>,
}

fn open_source(
    capture: &mut Capture<'_>,
    mode: SourceMode,
    cancelled: &Arc<AtomicBool>,
) -> Result<Box<dyn SourceSession>, CaptureError> {
    let session = match mode {
        SourceMode::Surveillance => capture.start_surveillance(Arc::clone(cancelled)),
        SourceMode::Snapshot => capture.start_video_only(),
        SourceMode::Clip => capture.start_manual_clip(),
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
            move |capture, mode, cancelled| {
                let session = match mode {
                    SourceMode::Surveillance => {
                        capture.start_synthetic_surveillance(input, Arc::clone(cancelled))
                    }
                    SourceMode::Snapshot => capture.start_synthetic_manual(input, false),
                    SourceMode::Clip => capture.start_synthetic_manual(input, true),
                }?;
                Ok(Box::new(session))
            },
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
        let restored = storage.restore_intent().map_err(StartError::Storage)?;
        let last_event = Mutex::new(storage.latest_incident().unwrap_or_default());
        let (commands, requests) = mpsc::sync_channel(INGRESS);
        let (startup, started) = mpsc::sync_channel(1);
        let signals = Arc::new(Signals::new(
            settings.delivery_routes(),
            settings.control_origins(),
        ));
        let shared = Arc::clone(&signals);
        let thread = thread::Builder::new()
            .name("surveillance".into())
            .spawn(move || {
                let result = thread::scope(|scope| -> io::Result<()> {
                    // Intent commits and event reads each reserve a command and report slot.
                    let (storage_worker, storage_port) = workers::worker_with_capacity(2, 2);
                    let (source, source_port) = worker();
                    // One write confirmation and one write failure can precede a terminal report.
                    let (recorder_worker, recorder_port) = workers::worker_with_capacity(1, 3);
                    // Backlog polling and requester work each reserve a slot.
                    let (publisher, publication_port) = workers::worker_with_capacity(2, 2);
                    let (units, recorder_units) = mpsc::sync_channel(
                        crate::camera::queue_limits(&settings).into_iter().sum(),
                    );
                    let shutdown = &shared.shutdown;
                    let settings = &settings;
                    let last_event = &last_event;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::storage(storage_port, storage, write_intent, last_event)
                    })?;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::source(source_port, settings, source_start, shutdown)
                    })?;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::record(recorder_port, recorder_units, recorder)
                    })?;
                    thread::Builder::new().spawn_scoped(scope, move || {
                        workers::publish(publication_port, publication, shutdown)
                    })?;
                    let manual = manual::start(settings, scope, builder)?;
                    if startup.send(Ok(())).is_err() {
                        return Ok(());
                    }
                    let (core, initial) = Orchestrator::new(restored, settings.control_origins());
                    Coordinator {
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
                        last_event,
                        media: None,
                        retry: None,
                        recording: RecordingStatus::Idle,
                        recording_start: None,
                        publication_in_flight: false,
                        publication_failed: false,
                        publication_status: PublicationStatus::default(),
                        refresh_publication: Instant::now(),
                        started: Instant::now(),
                        shutting_down: false,
                    }
                    .run(initial);
                    Ok(())
                });
                match result {
                    Ok(()) => shared.notify(Notice::Stopped, 1),
                    // Leaving the scope closes the mailboxes and joins any
                    // workers that started before the failure.
                    Err(error) => {
                        let _ = startup.send(Err(error.kind()));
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
        self.thread.take().unwrap().join()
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum RecorderCapacity {
    Waiting(RecordingId),
    Available,
}

struct MediaSession {
    id: SessionId,
    cancel_open: Arc<AtomicBool>,
    source: Option<Box<dyn SourceSession>>,
    stopping: Option<SourceTeardown>,
    retry_stop: Option<Instant>,
    detector: Detector,
    tracks: Option<CaptureStatus>,
    calibration: Option<Duration>,
    ready: bool,
    observed_generation: Option<u64>,
    trigger: Option<Duration>,
    capacity: Option<RecorderCapacity>,
    pending_unit: Option<MediaLease>,
    sealing_units: VecDeque<MediaLease>,
    sealing_counts: [usize; 2],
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
    last_event: &'a Mutex<Option<Incident>>,
    media: Option<MediaSession>,
    retry: Option<(RetryId, Instant)>,
    recording: RecordingStatus,
    recording_start: Option<(RecordingId, Arc<AtomicBool>)>,
    publication_in_flight: bool,
    publication_failed: bool,
    publication_status: PublicationStatus,
    refresh_publication: Instant,
    started: Instant,
    shutting_down: bool,
}

impl Coordinator<'_> {
    fn run(mut self, initial: Option<MediaEffect>) {
        self.signals.notify(Notice::Started, 1);
        self.check_shutdown();
        if !self.shutting_down {
            self.dispatch(initial);
        }
        loop {
            self.check_shutdown();
            self.core
                .set_adapter_availability(if self.signals.available.load(Ordering::Acquire) {
                    AdapterAvailability::Available
                } else {
                    AdapterAvailability::Unavailable
                });
            self.poll_workers();
            for _ in 0..INGRESS {
                let Ok(request) = self.requests.try_recv() else {
                    break;
                };
                self.check_shutdown();
                match request {
                    Request::Control(command, reply) => self.request(command, reply),
                    Request::Event(request) => self.request_event(request),
                    Request::Manual(command, reply) => self.request_manual(command, reply),
                }
            }
            self.check_shutdown();
            if self.core.is_shutdown_complete() && !self.manual.pending() {
                break;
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
            last_event: *self.last_event.lock().unwrap(),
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
        let previous = self.core.status();
        let previous_write_failure = self.core.recording_write_failure();
        let effect = self.core.complete_media(completion);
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
                    calibration: None,
                    ready: false,
                    observed_generation: None,
                    trigger: None,
                    capacity: None,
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
                media.capacity = None;
                let triggered_at = media.trigger.expect("recording trigger");
                self.recorder.send(RecordOperation::Start(
                    id,
                    triggered_at,
                    Arc::clone(&cancelled),
                ));
                self.recording_start = Some((id, cancelled));
                self.recording = RecordingStatus::Starting;
            }
            Some(MediaEffect::CancelRecordingStart(id)) => {
                if let Some((active, cancelled)) = &self.recording_start
                    && *active == id
                {
                    cancelled.store(true, Ordering::Release);
                }
            }
            Some(MediaEffect::Finalize(id)) => {
                self.recording = RecordingStatus::Sealing;
                self.recorder.send(RecordOperation::Finalize(id));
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
        let Some(media) = &mut self.media else { return };
        if media.stopping.is_some() {
            return;
        }
        if media.source.is_none() {
            media.cancel_open.store(true, Ordering::Release);
        }
        media.trigger = None;
        media.capacity = None;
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
                RecordReport::Started(id, result) => {
                    self.recording_start = None;
                    self.recording = if result == EffectOutcome::Succeeded {
                        RecordingStatus::Active
                    } else {
                        RecordingStatus::Idle
                    };
                    self.complete(MediaCompletion::RecordingStart(id, result));
                }
                RecordReport::CapacityRejected(id) => {
                    self.recording_start = None;
                    self.recording = RecordingStatus::Idle;
                    if let Some(media) = &mut self.media
                        && media.id == id.session()
                        && media.trigger.is_some()
                    {
                        media.capacity = Some(RecorderCapacity::Waiting(id));
                    }
                    self.complete(MediaCompletion::RecordingCapacityRejected(id));
                }
                RecordReport::CapacityAvailable(id) => {
                    if let Some(media) = &mut self.media
                        && media.capacity == Some(RecorderCapacity::Waiting(id))
                    {
                        media.capacity = Some(RecorderCapacity::Available);
                    }
                }
                RecordReport::WriteConfirmed(id) => {
                    self.complete(MediaCompletion::RecordingWriteConfirmed(id));
                }
                RecordReport::WriteFailed(id, error) => {
                    self.complete(MediaCompletion::RecordingWriteFailed(id, error));
                }
                RecordReport::Finalized(id, result) => {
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

    fn retry_recording_admission(&mut self) {
        let Some(media) = &mut self.media else { return };
        if media.capacity == Some(RecorderCapacity::Available)
            && let Some(source) = &media.source
        {
            let camera = source.status().camera;
            if camera.state == TrackState::Running
                && media.observed_generation == Some(camera.generation)
            {
                media.capacity = None;
                let effect = self.core.recording_capacity_available(media.id);
                self.dispatch(effect);
            }
        }
    }

    fn surveillance_source_report(&mut self, id: SessionId, report: SourceReport) {
        match report {
            SourceReport::Opened(_, Some(source)) => {
                let media = self.media.as_mut().expect("opening capture");
                assert_eq!(id, media.id);
                media.source = Some(source);
                if media.stopping.is_some() {
                    self.dispatch_quiescence();
                }
            }
            SourceReport::Opened(_, None) | SourceReport::Closed(_) => {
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
        for _ in 0..MEDIA_BATCH {
            let Some(event) = source.take_event() else {
                break;
            };
            let notice = match event.kind {
                EventKind::Started | EventKind::Reopening { .. } | EventKind::RetryExhausted => {
                    continue;
                }
                EventKind::Lost(failure)
                | EventKind::AudioDegraded(failure)
                | EventKind::EncoderFallback(failure) => Notice::TrackFailed(event.source, failure),
                EventKind::Recovered => Notice::TrackRecovered(event.source),
                EventKind::Discontinuity(
                    Gap::QueueFull | Gap::ScratchLimit | Gap::UnitLimit | Gap::ScratchIo,
                ) => Notice::Pressure(Pressure::Capture),
                EventKind::Discontinuity(_) => continue,
            };
            self.signals.notify(notice, event.occurrences);
        }

        let tracks = source.status();
        media.tracks = Some(tracks);
        let camera = tracks.camera;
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
        let mut activity = None;
        if camera.state == TrackState::Running
            && let Some(frame) = source.take_gray()
        {
            let current = source.status().camera;
            let config = self.settings.detection();
            if current.state == TrackState::Running
                && current.generation == frame.generation
                && frame.width == config.width
                && frame.height == config.height
                && let Ok(result) = media.detector.observe_with_gap(
                    frame.timestamp,
                    &frame.pixels,
                    media
                        .observed_generation
                        .is_some_and(|generation| generation != frame.generation),
                )
            {
                media.observed_generation = Some(frame.generation);
                activity = Some(result.active);
                if result.transition == Some(Transition::Activated) {
                    media.trigger = Some(frame.timestamp);
                } else if !result.active {
                    media.trigger = None;
                    media.capacity = None;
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
        if actual == ActualState::Finalizing && collecting {
            let limits = crate::camera::queue_limits(self.settings);
            for _ in 0..MEDIA_BATCH {
                let Some(unit) = source.take_unit() else {
                    break;
                };
                self.manual.share_unit(&unit);
                let track = unit.info().codec.source().index();
                if media.sealing_counts[track] < limits[track] {
                    media.sealing_counts[track] += 1;
                    media.sealing_units.push_back(unit);
                } else {
                    self.signals
                        .notify(Notice::Pressure(Pressure::RecorderInput), 1);
                }
                if !self.manual.collecting() {
                    break;
                }
            }
        } else if !matches!(actual, ActualState::Stopping | ActualState::Finalizing) {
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
                    Ok(()) => {}
                    Err(TrySendError::Full((_, unit))) => {
                        media.pending_unit = Some(unit);
                        if !retrying {
                            self.signals
                                .notify(Notice::Pressure(Pressure::RecorderInput), 1);
                        }
                        break;
                    }
                    Err(TrySendError::Disconnected(_)) => {
                        panic!("recorder worker exited unexpectedly")
                    }
                }
            }
        }
        if let Some(active) = activity {
            let effect = self.core.detector_activity(id, active);
            self.dispatch(effect);
        }
    }

    fn poll_publication(&mut self) {
        if let Some(report) = self.publisher.receive() {
            self.check_shutdown();
            match report {
                workers::PublicationReport::Polled(progress, status, event) => {
                    self.publication_in_flight = false;
                    self.publication_status = status;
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
            && !self.publication_in_flight
            && Instant::now() >= self.refresh_publication
        {
            self.publisher.send(workers::PublicationOperation::Poll);
            self.publication_in_flight = true;
        }
    }

    fn publication_progress(&mut self, progress: PublicationProgress) {
        self.refresh_publication = Instant::now()
            + match progress {
                PublicationProgress::Accepted => {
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

fn outcome<T, E>(result: &Result<T, E>) -> EffectOutcome {
    if result.is_ok() {
        EffectOutcome::Succeeded
    } else {
        EffectOutcome::Failed
    }
}
