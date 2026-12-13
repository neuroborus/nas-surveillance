mod build;

#[cfg(test)]
pub(super) use build::Window;
pub(super) use build::{Ffmpeg, MediaBuilder};

use std::{
    fs::File,
    io,
    os::unix::fs::FileExt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, SyncSender, TrySendError},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    camera::{CaptureError, CaptureStatus, Codec, LentUnit, MediaLease, TrackState, TrackStatus},
    config::Settings,
    orchestrator::{ControlOrigin, Denial, DesiredState, MediaEffect, SessionId},
};

use super::{
    Admission, Control, Coordinator, DeliveryOutcome, IDLE_POLL, MEDIA_BATCH, POLL, ReplyPort,
    Request, RequestTicket, WORKER_RETRY,
    workers::{
        self, SourceMode, SourceOperation, SourceOwner, SourceReport, SourceSession, Worker,
    },
};
use build::{Build, Fence, Limits, Prepared, Report};

const LEASE_QUEUE: usize = 8;
const MAX_LEASE_BYTES: u64 = 32 * 1024 * 1024;
const OUTPUT_LIFETIME: Duration = Duration::from_secs(30);
const RETRY_WINDOW: Duration = Duration::from_secs(10);
const MAX_READ: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManualKind {
    Snapshot,
    Clip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManualAudio {
    NotRequested,
    Synchronized,
    Degraded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManualHandle {
    service: usize,
    request: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManualAttempt {
    handle: ManualHandle,
    sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManualCommand {
    Capture(ManualKind),
    Open(ManualHandle),
    BeginDelivery(ManualHandle),
    Report(ManualAttempt, DeliveryOutcome),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManualMedia {
    pub handle: ManualHandle,
    pub kind: ManualKind,
    pub bytes: u64,
    pub audio: ManualAudio,
    /// Original admission deadline. The live reader enforces shorter retention.
    pub expires_at: Instant,
}

pub enum ManualReply {
    Captured(ManualMedia),
    Opened(ManualRead),
    Delivery {
        attempt: ManualAttempt,
        media: ManualMedia,
        reader: ManualRead,
    },
    DeliveryReported(DeliveryOutcome),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManualError {
    Denied(Denial),
    Busy,
    Stopped,
    Unavailable,
    SourceLost,
    ScratchRejected(crate::storage::PreflightError),
    Cancelled,
    TimedOut,
    Capacity,
    BuildFailed,
    StaleHandle,
    StaleAttempt,
}

type ManualResult = Result<ManualReply, ManualError>;

/// Revocable access to manual media. The transport must abort the transfer
/// when this reader cancels, including while blocked on its own outbound I/O.
pub struct ManualRead {
    payload: Arc<Payload>,
    transfer: Option<Arc<AtomicBool>>,
}

impl ManualRead {
    pub fn is_cancelled(&self) -> bool {
        self.transfer
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
            || self.payload.current().is_none()
    }

    /// Check whether an accepted retry can still use the retained payload.
    /// A reported attempt's own reader remains cancelled.
    pub(crate) fn retained_until(&self) -> Option<Instant> {
        let state = self.payload.storage.lock().unwrap();
        self.payload.is_live(&state).then_some(state.expires)
    }

    #[cfg(test)]
    pub(crate) fn retention_fixture(expires: Instant) -> (ManualMedia, Self, impl FnOnce()) {
        let reader = Self {
            payload: Arc::new(Payload {
                revoked: Arc::default(),
                storage: Mutex::new(PayloadStorage {
                    file: Some(Arc::new(File::open("/dev/null").unwrap())),
                    expires,
                    delivery_stop: None,
                }),
            }),
            transfer: None,
        };
        let media = ManualMedia {
            handle: ManualHandle {
                service: 0,
                request: 0,
            },
            kind: ManualKind::Snapshot,
            bytes: 1,
            audio: ManualAudio::NotRequested,
            expires_at: expires,
        };
        let payload = reader.payload.clone();
        (media, reader, move || payload.revoke())
    }

    #[cfg(test)]
    pub(super) fn released(&self) -> bool {
        self.payload.storage.lock().unwrap().file.is_none()
    }

    /// Read up to 64 KiB. Revocation or expiry returns BrokenPipe.
    pub fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<usize> {
        let revoked = || io::Error::from(io::ErrorKind::BrokenPipe);
        if self.is_cancelled() {
            return Err(revoked());
        }
        let file = self.payload.current().ok_or_else(revoked)?;
        let mut bytes = [0; MAX_READ];
        let count = file.read_at(&mut bytes[..buffer.len().min(MAX_READ)], offset)?;
        if self.is_cancelled() {
            return Err(revoked());
        }
        buffer[..count].copy_from_slice(&bytes[..count]);
        Ok(count)
    }
}

struct Payload {
    revoked: Arc<AtomicBool>,
    storage: Mutex<PayloadStorage>,
}

struct PayloadStorage {
    file: Option<Arc<File>>,
    expires: Instant,
    delivery_stop: Option<Arc<AtomicBool>>,
}

impl Payload {
    fn current(&self) -> Option<Arc<File>> {
        let state = self.storage.lock().unwrap();
        if self.is_live(&state) {
            state.file.clone()
        } else {
            None
        }
    }

    fn is_live(&self, state: &PayloadStorage) -> bool {
        state.file.is_some()
            && !self.revoked.load(Ordering::Acquire)
            && Instant::now() < state.expires
            && !state
                .delivery_stop
                .as_ref()
                .is_some_and(|stop| stop.load(Ordering::Acquire))
    }

    fn shorten(&self, deadline: Instant) {
        let mut state = self.storage.lock().unwrap();
        state.expires = state.expires.min(deadline);
    }

    fn revoke(&self) {
        let file = self.storage.lock().unwrap().file.take();
        drop(file);
    }
}

impl Control {
    /// Submit a manual operation with the actor and route verified for this request.
    pub fn submit_manual(
        &self,
        origin: ControlOrigin,
        command: ManualCommand,
    ) -> Result<RequestTicket<ManualResult>, Admission> {
        self.enqueue(origin, |reply| Request::Manual(command, None, reply))
    }

    /// Begin delivery with a one-way adapter stop signal bound to this payload
    /// after custody is granted. Setting the signal bypasses ingress pressure.
    pub(crate) fn begin_cancellable_manual_delivery(
        &self,
        origin: ControlOrigin,
        handle: ManualHandle,
        stop: Arc<AtomicBool>,
    ) -> Result<RequestTicket<ManualResult>, Admission> {
        self.enqueue(origin, |reply| {
            Request::Manual(ManualCommand::BeginDelivery(handle), Some(stop), reply)
        })
    }
}

pub(super) fn start<'scope, 'env>(
    settings: &Settings,
    scope: &'scope thread::Scope<'scope, 'env>,
    builder: impl MediaBuilder + 'scope,
) -> io::Result<Manual> {
    let (worker, port) = workers::worker_with_capacity(1, 2);
    thread::Builder::new()
        .name("manual-media".into())
        .spawn_scoped(scope, move || {
            build::worker(port, builder);
        })?;
    Ok(Manual::new(settings, worker))
}

pub(super) struct Manual {
    worker: Worker<Build, Report>,
    request: Option<CaptureRequest>,
    output: Option<Output>,
    in_worker: bool,
    temporary: Option<Temporary>,
    pub(super) deferred: Option<SessionId>,
    sequence: u64,
    lifetime: Duration,
    limits: Limits,
}

struct CaptureRequest {
    id: u64,
    kind: ManualKind,
    reply: ReplyPort<ManualResult>,
    session: Option<SessionId>,
    requested_ns: i64,
    fence: Option<Fence>,
    feed: Option<Feed>,
    deadline: Instant,
    cancel: Arc<AtomicBool>,
    prepared: Option<Prepared>,
}

struct Feed {
    units: SyncSender<Loan>,
    used: Arc<AtomicU64>,
    limit: u64,
    requested_ns: i64,
    audio: bool,
}

struct Loan {
    unit: Option<LentUnit>,
    used: Arc<AtomicU64>,
}

impl Drop for Loan {
    fn drop(&mut self) {
        let unit = self.unit.take().unwrap();
        let charged = unit.charged;
        drop(unit);
        self.used.fetch_sub(charged, Ordering::AcqRel);
    }
}

impl Feed {
    fn push(&self, unit: &MediaLease) -> Result<(), ManualError> {
        let info = unit.info();
        let end = info.timing.presentation_ns + info.timing.playable_duration.as_nanos() as i64;
        if end <= self.requested_ns || (!self.audio && matches!(info.codec, Codec::AacLc { .. })) {
            return Ok(());
        }
        let Some(unit) = unit.lend().map_err(|_| ManualError::SourceLost)? else {
            return Ok(());
        };
        if unit.charged > self.limit - self.used.load(Ordering::Acquire) {
            return Err(ManualError::Capacity);
        }
        self.used.fetch_add(unit.charged, Ordering::AcqRel);
        let loan = Loan {
            unit: Some(unit),
            used: Arc::clone(&self.used),
        };
        match self.units.try_send(loan) {
            Ok(()) | Err(TrySendError::Disconnected(_)) => Ok(()),
            Err(TrySendError::Full(_)) => Err(ManualError::Capacity),
        }
    }
}

struct Output {
    media: ManualMedia,
    origin: ControlOrigin,
    payload: Arc<Payload>,
    attempt: Option<Transfer>,
    sequence: u64,
}

struct Transfer {
    id: ManualAttempt,
    cancelled: Arc<AtomicBool>,
}

impl Drop for Output {
    fn drop(&mut self) {
        if let Some(attempt) = &self.attempt {
            attempt.cancelled.store(true, Ordering::Release);
        }
        self.payload.revoke();
    }
}

struct Temporary {
    id: u64,
    source: Option<Box<dyn SourceSession>>,
    cancel: Arc<AtomicBool>,
    retry: Option<Instant>,
}

impl Manual {
    fn new(settings: &Settings, worker: Worker<Build, Report>) -> Self {
        Self {
            worker,
            request: None,
            output: None,
            in_worker: false,
            temporary: None,
            deferred: None,
            sequence: 0,
            lifetime: OUTPUT_LIFETIME.min(Duration::from_secs(u64::from(
                settings.delivery().attempt_timeout_seconds,
            ))),
            limits: Limits::new(
                settings.storage().scratch_bytes,
                settings.delivery().video_max_bytes,
            ),
        }
    }

    fn next_id(&mut self) -> u64 {
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("manual identifiers exhausted");
        self.sequence
    }

    pub(super) fn owns_source(&self) -> bool {
        self.temporary.is_some()
    }

    pub(super) fn temporary_status(&self) -> Option<CaptureStatus> {
        self.temporary
            .as_ref()?
            .source
            .as_ref()
            .map(|source| source.status())
    }

    pub(super) fn pending(&self) -> bool {
        self.request.is_some() || self.output.is_some() || self.in_worker || self.owns_source()
    }

    fn busy(&self) -> bool {
        self.pending() || self.deferred.is_some()
    }

    pub(super) fn cancel(&mut self, reason: ManualError) {
        self.output = None;
        self.fail_capture(reason);
    }

    fn fail_capture(&mut self, reason: ManualError) {
        if let Some(request) = self.request.take() {
            request.cancel.store(true, Ordering::Release);
            if let Some(temp) = &self.temporary {
                temp.cancel.store(true, Ordering::Release);
            }
            drop(request.prepared);
            request.reply.reply(Err(reason));
        }
    }

    pub(super) fn camera_state(&mut self, session: SessionId, camera: TrackStatus) {
        if self.request.as_ref().is_some_and(|request| {
            request.session == Some(session)
                && (camera.state != TrackState::Running
                    || request
                        .fence
                        .is_some_and(|fence| fence.generation != camera.generation))
        }) {
            self.fail_capture(ManualError::SourceLost);
        }
    }

    pub(super) fn surveillance_stopping(&mut self) {
        if self
            .request
            .as_ref()
            .is_some_and(|request| request.session.is_some())
        {
            self.fail_capture(ManualError::SourceLost);
        }
    }

    pub(super) fn collecting(&self) -> bool {
        self.request
            .as_ref()
            .is_some_and(|request| request.feed.is_some())
    }

    pub(super) fn share_unit(&mut self, unit: &MediaLease) {
        if let Some(feed) = self
            .request
            .as_ref()
            .and_then(|request| request.feed.as_ref())
            && let Err(reason) = feed.push(unit)
        {
            self.fail_capture(reason);
        }
    }

    fn start_feed(&mut self, generation: u64, audio: bool, scratch_bytes: u64) {
        let request = self
            .request
            .as_mut()
            .expect("feed belongs to accepted capture");
        let (feed, units) = mpsc::sync_channel(LEASE_QUEUE);
        let fence = Fence {
            request: request.id,
            session: request.session,
            generation,
        };
        request.fence = Some(fence);
        let audio = audio && request.kind == ManualKind::Clip;
        request.feed = Some(Feed {
            units: feed,
            used: Arc::new(AtomicU64::new(0)),
            limit: scratch_bytes.min(MAX_LEASE_BYTES),
            requested_ns: request.requested_ns,
            audio,
        });
        self.in_worker = true;
        self.worker.send(Build {
            fence,
            kind: request.kind,
            requested_ns: request.requested_ns,
            audio,
            deadline: request.deadline,
            limits: self.limits,
            cancelled: Arc::clone(&request.cancel),
            units,
        });
    }

    fn ready(&mut self, service: usize, revoked: Arc<AtomicBool>) {
        let Some(request) = self.request.take() else {
            return;
        };
        let prepared = request.prepared.expect("ready output has been built");
        let media = ManualMedia {
            handle: ManualHandle {
                service,
                request: request.id,
            },
            kind: request.kind,
            bytes: prepared.bytes,
            audio: prepared.audio,
            expires_at: Instant::now() + self.lifetime,
        };
        let origin = request.reply.origin;
        if request.reply.reply(Ok(ManualReply::Captured(media))) {
            self.output = Some(Output {
                media,
                origin,
                payload: Arc::new(Payload {
                    revoked,
                    storage: Mutex::new(PayloadStorage {
                        file: Some(Arc::new(prepared.file)),
                        expires: media.expires_at,
                        delivery_stop: None,
                    }),
                }),
                attempt: None,
                sequence: 0,
            });
        }
    }

    fn operate(
        &mut self,
        origin: ControlOrigin,
        command: ManualCommand,
        stop: Option<Arc<AtomicBool>>,
    ) -> ManualResult {
        if stop
            .as_ref()
            .is_some_and(|stop| stop.load(Ordering::Acquire))
        {
            return Err(ManualError::Stopped);
        }
        let handle = match command {
            ManualCommand::Open(handle) | ManualCommand::BeginDelivery(handle) => handle,
            ManualCommand::Report(attempt, _) => attempt.handle,
            ManualCommand::Capture(_) => unreachable!(),
        };
        let output = self.output.as_mut().filter(|output| {
            output.media.handle == handle
                && output.origin == origin
                && output.payload.current().is_some()
        });
        let Some(output) = output else {
            return Err(if matches!(command, ManualCommand::Report(..)) {
                ManualError::StaleAttempt
            } else {
                ManualError::StaleHandle
            });
        };
        let reader = |transfer| ManualRead {
            payload: Arc::clone(&output.payload),
            transfer,
        };
        match command {
            ManualCommand::Open(_) => Ok(ManualReply::Opened(reader(None))),
            ManualCommand::BeginDelivery(_) if output.attempt.is_some() => Err(ManualError::Busy),
            ManualCommand::BeginDelivery(handle) => {
                output.payload.storage.lock().unwrap().delivery_stop = stop;
                output.sequence = output
                    .sequence
                    .checked_add(1)
                    .expect("manual attempts exhausted");
                let attempt = ManualAttempt {
                    handle,
                    sequence: output.sequence,
                };
                let cancelled = Arc::new(AtomicBool::new(false));
                let reader = reader(Some(Arc::clone(&cancelled)));
                output.attempt = Some(Transfer {
                    id: attempt,
                    cancelled,
                });
                Ok(ManualReply::Delivery {
                    attempt,
                    media: output.media,
                    reader,
                })
            }
            ManualCommand::Report(attempt, outcome) => {
                if output
                    .attempt
                    .as_ref()
                    .is_none_or(|active| active.id != attempt)
                {
                    return Err(ManualError::StaleAttempt);
                }
                let transfer = output.attempt.take().unwrap();
                transfer.cancelled.store(true, Ordering::Release);
                match outcome {
                    DeliveryOutcome::RetryableFailure => {
                        output.payload.shorten(Instant::now() + RETRY_WINDOW)
                    }
                    _ => self.output = None,
                }
                Ok(ManualReply::DeliveryReported(outcome))
            }
            ManualCommand::Capture(_) => unreachable!(),
        }
    }
}

impl Coordinator<'_> {
    pub(super) fn request_manual(
        &mut self,
        command: ManualCommand,
        stop: Option<Arc<AtomicBool>>,
        reply: ReplyPort<ManualResult>,
    ) {
        if let Err(denial) = self.authorize_requester(reply.origin) {
            reply.reply(Err(ManualError::Denied(denial)));
            return;
        }
        if self.shutting_down {
            reply.reply(Err(ManualError::Stopped));
            return;
        }
        if self
            .admission
            .as_ref()
            .is_some_and(|gate| !gate.delivery_ready())
        {
            reply.reply(Err(ManualError::Unavailable));
            return;
        }
        self.expire_manual_output();
        match command {
            ManualCommand::Capture(kind) => self.capture_manual(kind, reply),
            _ => {
                let result = self.manual.operate(reply.origin, command, stop);
                let began = matches!(&result, Ok(ManualReply::Delivery { .. }));
                if !reply.reply(result) && began {
                    self.manual.output = None;
                }
            }
        }
    }

    fn capture_manual(&mut self, kind: ManualKind, reply: ReplyPort<ManualResult>) {
        if self.manual.busy() || self.pending_intent.is_some() {
            reply.reply(Err(ManualError::Busy));
            return;
        }
        let mut session = None;
        let mut requested_ns = 0;
        let mut camera = None;
        if self.core.surveillance_admitted() && self.core.status().desired == DesiredState::Armed {
            let Some(media) = self
                .media
                .as_ref()
                .filter(|media| media.ready && media.stopping.is_none())
            else {
                reply.reply(Err(ManualError::Unavailable));
                return;
            };
            let Some(source) = &media.source else {
                reply.reply(Err(ManualError::Unavailable));
                return;
            };
            let current = source.status().camera;
            if current.state != TrackState::Running {
                reply.reply(Err(ManualError::Unavailable));
                return;
            }
            source.set_manual_consumer(true);
            session = Some(media.id);
            requested_ns = source.elapsed().as_nanos() as i64;
            camera = Some(current.generation);
        } else if self.media.is_some() {
            reply.reply(Err(ManualError::Busy));
            return;
        }

        let id = self.manual.next_id();
        let startup =
            Duration::from_secs(u64::from(self.settings.camera().startup_timeout_seconds));
        let capture = capture_budget(self.settings, kind);
        let cancel = Arc::new(AtomicBool::new(false));
        self.manual.request = Some(CaptureRequest {
            id,
            kind,
            reply,
            session,
            requested_ns,
            fence: None,
            feed: None,
            deadline: Instant::now() + if session.is_some() { capture } else { startup },
            cancel: Arc::clone(&cancel),
            prepared: None,
        });
        if let Some(generation) = camera {
            self.manual.start_feed(
                generation,
                self.settings.audio().enabled,
                self.settings.storage().scratch_bytes,
            );
        } else {
            let cancel = Arc::new(AtomicBool::new(false));
            self.manual.temporary = Some(Temporary {
                id,
                source: None,
                cancel: Arc::clone(&cancel),
                retry: None,
            });
            let mode = match kind {
                ManualKind::Snapshot => SourceMode::Snapshot,
                ManualKind::Clip => SourceMode::Clip,
            };
            self.source
                .send(SourceOperation::Open(SourceOwner::Manual(id), mode, cancel));
        }
    }

    fn expire_manual_output(&mut self) {
        if let Some(output) = &self.manual.output
            && (output.payload.current().is_none()
                || self.authorize_requester(output.origin).is_err())
        {
            self.manual.output = None;
        }
    }

    pub(super) fn poll_manual(&mut self) {
        self.expire_manual_output();
        if let Some(request) = &self.manual.request
            && let Err(denial) = self.authorize_requester(request.reply.origin)
        {
            self.manual.fail_capture(ManualError::Denied(denial));
        }
        // Both worker reports can already be queued when the coordinator
        // wakes. Settle them before expiring the current phase.
        while self.manual.in_worker {
            let Some(report) = self.manual.worker.receive() else {
                break;
            };
            self.manual_report(report);
        }
        if self.manual.request.as_ref().is_some_and(|request| {
            // Optional audio can close collection at the exact cutoff.
            // Allow one bounded report interval without extending capture.
            let report_deadline = if request.feed.is_some() {
                request.deadline + IDLE_POLL
            } else {
                request.deadline
            };
            (request.prepared.is_none() || self.manual.owns_source())
                && Instant::now() >= report_deadline
        }) {
            self.manual.fail_capture(ManualError::TimedOut);
        }
        self.poll_temporary();
        if !self.manual.owns_source() {
            if let Some(id) = self.manual.deferred.take() {
                self.dispatch(Some(MediaEffect::Acquire(id)));
            }
            if let Some(request) = self
                .manual
                .request
                .as_ref()
                .filter(|request| request.prepared.is_some())
            {
                let origin = request.reply.origin;
                #[cfg(test)]
                if let Some(before_handoff) =
                    self.signals.before_manual_handoff.lock().unwrap().take()
                {
                    before_handoff();
                }
                let result = {
                    // Serialize the successful reply with closure of startup admission.
                    let _fence = self.signals.delivery_stop.lock().unwrap();
                    if self.signals.shutdown.load(Ordering::Acquire) {
                        Err(ManualError::Stopped)
                    } else {
                        self.authorize_requester(origin)
                            .map_err(ManualError::Denied)
                            .map(|()| {
                                self.manual.ready(
                                    self.signals.event_handles.service_id(),
                                    Arc::clone(
                                        self.signals
                                            .revocation(origin)
                                            .expect("authorized requester"),
                                    ),
                                );
                            })
                    }
                };
                if let Err(error) = result {
                    self.manual.fail_capture(error);
                }
            }
        }
    }

    fn manual_report(&mut self, report: Report) {
        let fence = match &report {
            Report::Collected(fence, _) | Report::Built(fence, ..) => *fence,
        };
        if matches!(report, Report::Built(..)) {
            self.manual.in_worker = false;
        }
        if let Some(id) = fence.session {
            let camera = self
                .media
                .as_ref()
                .filter(|media| media.id == id && media.stopping.is_none())
                .and_then(|media| media.source.as_ref())
                .map(|source| source.status().camera);
            if let Some(camera) = camera {
                self.manual.camera_state(id, camera);
            } else {
                self.manual.surveillance_stopping();
            }
        }
        if matches!(report, Report::Collected(..))
            && let Some(camera) = self.manual.temporary_status().map(|status| status.camera)
            && (camera.state != TrackState::Running || camera.generation != fence.generation)
        {
            self.manual.fail_capture(ManualError::SourceLost);
            return;
        }
        let Some(request) = self
            .manual
            .request
            .as_mut()
            .filter(|request| request.fence == Some(fence))
        else {
            return;
        };
        match report {
            Report::Collected(_, at) if at <= request.deadline => {
                request.feed = None;
                request.deadline = at + build::BUILD_TIMEOUT;
                if let Some(temp) = &mut self.manual.temporary {
                    temp.cancel.store(true, Ordering::Release);
                }
            }
            Report::Built(_, at, Ok(output)) if at <= request.deadline => {
                request.prepared = Some(output);
            }
            Report::Built(_, _, Err(reason)) => self.manual.fail_capture(reason),
            _ => self.manual.fail_capture(ManualError::TimedOut),
        }
    }

    fn poll_temporary(&mut self) {
        let Some(temp) = &mut self.manual.temporary else {
            return;
        };
        if temp.cancel.load(Ordering::Acquire) {
            if temp.retry.is_none_or(|at| Instant::now() >= at)
                && let Some(source) = temp.source.take()
            {
                self.source
                    .send(SourceOperation::Close(SourceOwner::Manual(temp.id), source));
            }
            return;
        }
        let Some(source) = &temp.source else {
            return;
        };
        let camera = source.status().camera;
        let request = self
            .manual
            .request
            .as_ref()
            .expect("uncancelled temporary capture");
        if matches!(camera.state, TrackState::Exhausted | TrackState::Stopped)
            || request.fence.is_some_and(|fence| {
                camera.state != TrackState::Running || camera.generation != fence.generation
            })
        {
            self.manual.fail_capture(ManualError::SourceLost);
            return;
        }
        if camera.state != TrackState::Running {
            for _ in 0..MEDIA_BATCH {
                if source.take_unit().is_none() {
                    break;
                }
            }
            return;
        }
        if request.fence.is_none() {
            let capture = capture_budget(self.settings, request.kind);
            let requested_ns = source.elapsed().as_nanos() as i64;
            let request = self.manual.request.as_mut().unwrap();
            request.deadline = Instant::now() + capture;
            request.requested_ns = requested_ns;
            self.manual.start_feed(
                camera.generation,
                self.settings.audio().enabled,
                self.settings.storage().scratch_bytes,
            );
        }
        for _ in 0..LEASE_QUEUE {
            let source = self
                .manual
                .temporary
                .as_ref()
                .and_then(|temp| temp.source.as_ref());
            let Some(unit) = source.and_then(|source| source.take_unit()) else {
                break;
            };
            self.manual.share_unit(&unit);
            if self
                .manual
                .request
                .as_ref()
                .is_none_or(|request| request.feed.is_none())
            {
                break;
            }
        }
    }

    pub(super) fn temporary_report(&mut self, report: SourceReport) {
        let temp = self
            .manual
            .temporary
            .as_mut()
            .expect("temporary source owner");
        assert_eq!(report.owner(), SourceOwner::Manual(temp.id));
        match report {
            SourceReport::Opened(_, Ok(source)) => temp.source = Some(source),
            SourceReport::Opened(_, Err(error)) => {
                self.manual.temporary = None;
                self.manual.fail_capture(match error {
                    CaptureError::ScratchRejected(error) => ManualError::ScratchRejected(error),
                    _ => ManualError::Unavailable,
                });
            }
            SourceReport::Closed(_) => self.manual.temporary = None,
            SourceReport::CloseFailed(_, source) => {
                temp.source = Some(source);
                temp.retry = Some(Instant::now() + WORKER_RETRY);
            }
        }
    }
}

fn capture_budget(settings: &Settings, kind: ManualKind) -> Duration {
    let clip = match kind {
        ManualKind::Snapshot => 0,
        ManualKind::Clip => build::CLIP_SECONDS,
    };
    let second = Duration::from_secs(1);
    let camera = settings.camera();
    // Bound a wait for a fresh segment, its closing IDR, and the FPS
    // filter and PES confirmation lookahead.
    Duration::from_secs(u64::from(2 * settings.recording().segment_seconds + clip))
        + 2 * (second / camera.output_fps)
        + second / camera.input_fps
        + Duration::from_millis(300)
}
