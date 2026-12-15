//! Automatic staging and publication adapters for the assembled service.

use std::{
    io,
    ops::Range,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, Sender, SyncSender, TryRecvError, channel, sync_channel},
    },
    task::Waker,
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime},
};

use crate::{
    camera::{MediaLease, queue_limits},
    config::{PREVIEW_SECONDS, Settings},
    encoding::AAC_SAMPLES,
    orchestrator::{EffectOutcome, RecordingId, RecordingWriteError, SessionId},
    recording::{
        ArchiveClosure, ArchiveIngress, ArchiveLinkReply, ArchivePublicationError,
        ArchiveServicePublication, ArchiveStageError, ArchiveStageRequest, CutPlanner,
        HandoffProgress, PartStager, PendingArchiveSeal, PreviewCollection, RecordingMonitor,
        RolloverReplay, StageLossReason, prepare_preview_rollover_turn,
        publish_archive_service_turn, publish_rollover_turn,
    },
    storage::{
        ArchiveParent, EventPartId, Incident, IncidentId, MediaError, MediaId, MediaProducer,
        MediaStorage, OwnedPreviewRequest, PreviewCustody, ReadyMedia, RecordingAllocation,
        RecordingLimits, RecordingStart, RecoveryTransition,
    },
};

use super::{
    CaptureEpoch, DeferredRollover, EventAvailability, EventMedia, EventMediaKind, EventReader,
    FinalizedRecording, POLL, Publication, PublicationProgress, PublicationStatus, ReadyEvent,
    Recorder, RecorderInput, RecorderRollover, RecorderStart, STOP_FLUSH_RETRY_WINDOW,
    SelectionClock, StartProgress, WORKER_RETRY, unix_ms,
};

pub(super) fn ports(
    settings: Arc<Settings>,
    store: Arc<Mutex<MediaStorage>>,
    live_preview: bool,
) -> (ArchiveRecorder, ArchivePublisher) {
    // The recorder is the only service admission owner. Fence discovery from
    // allocation through writer registration, when no writer claim exists yet.
    let admitting = Arc::new(AtomicBool::new(false));
    let continuation = Arc::new(Mutex::new(None));
    let preview_continuations = Arc::default();
    (
        ArchiveRecorder {
            limits: recording_limits(&settings),
            settings: Arc::clone(&settings),
            store: Arc::clone(&store),
            admitting: Arc::clone(&admitting),
            live_preview,
            preview_windows: Vec::new(),
            session: None,
            active: None,
            final_progress: None,
            closed_recording: None,
            sealing: Vec::new(),
            failed_seals: Vec::new(),
            rollover_report: None,
            transition: None,
            owner: ArchiveOwner::default(),
            maintenance: None,
            capacity: None,
            retiring: None,
            continuation: Arc::clone(&continuation),
            preview_continuations: Arc::clone(&preview_continuations),
        },
        ArchivePublisher {
            settings,
            store,
            admitting,
            continuation,
            preview_continuations,
            after: None,
            before: None,
            snapshot_io_error: false,
            delivery_count: DeliveryCount::default(),
            ready: None,
            coverage: None,
            replay: RolloverReplay::default(),
            resume_replay: false,
        },
    )
}

fn recording_limits(settings: &Settings) -> RecordingLimits {
    let recording = settings.recording();
    let seconds = u64::from(recording.max_recording_seconds);
    // Include units straddling both edges plus AAC priming. An ADTS frame
    // encodes its byte length in 13 bits.
    let video_units = seconds.div_ceil(u64::from(recording.segment_seconds)) + 2;
    let audio_units = if settings.audio().enabled {
        (seconds * u64::from(settings.audio().sample_rate_hz)).div_ceil(AAC_SAMPLES as u64) + 3
    } else {
        0
    };
    let source = video_units * recording.max_segment_bytes
        + audio_units * recording.max_segment_bytes.min(8191);
    let journal_fragments = 512 + 256 * (video_units + audio_units);
    // Leave room for MP4 headers, fragment and sample tables.
    let output = source
        + 512 * 1024
        + 32 * (video_units + audio_units + seconds * u64::from(settings.camera().output_fps));
    RecordingLimits {
        source,
        output,
        journal_fragments,
        journal_terminal: 256,
    }
}

pub(super) fn archive_write_error(error: MediaError) -> RecordingWriteError {
    match error {
        MediaError::Pressure => RecordingWriteError::ArchiveFull,
        _ => RecordingWriteError::ArchiveWrite,
    }
}

struct Ingress {
    id: SessionId,
    epoch: CaptureEpoch,
    history: RecordingMonitor,
    selection: Arc<SelectionClock>,
}

struct Active {
    id: RecordingId,
    stage: PartStager,
    through: Duration,
    written: bool,
    trigger: Duration,
    floor: Duration,
    planner: CutPlanner,
    successor: bool,
    generation: u64,
    activity: u64,
    rollover: Option<PendingRollover>,
    rollover_boundary: Option<std::ops::Range<i64>>,
    seal: Option<Duration>,
    interrupted: bool,
    // A ready successor holds its preview continuation until the coordinator
    // accepts it, so a late discard returns custody to the preview.
    preview: Option<PreviewContinuation>,
}

struct PendingRollover {
    cut: Duration,
    linked: Option<ArchiveLinkReply>,
    cancelled: Arc<AtomicBool>,
}

impl Active {
    fn media(&self) -> MediaId {
        self.stage
            .archive_allocation()
            .expect("archive stager")
            .media
    }
}

type ArchiveJob = Box<dyn FnOnce() + Send>;

/// The single start or stop in flight, one batch of preview maintenance, one
/// capacity check and one discarded attempt's retirement.
const ARCHIVE_JOBS: usize = 4;

/// Blocking archive work runs in order on one owner thread. The staging
/// writer cannot exist before reservation fixes its allocation and journal
/// layout, and the old writer must outlive the durable stop. Preview
/// maintenance queues behind them as it ran after them on ingress. Each
/// completion wakes the recorder worker. Work that cannot reach the owner
/// fails without running on ingress.
#[derive(Default)]
struct ArchiveOwner {
    queue: Option<(SyncSender<ArchiveJob>, JoinHandle<()>)>,
    waker: Option<Waker>,
}

impl ArchiveOwner {
    fn run<T: Send + 'static>(
        &mut self,
        work: impl FnOnce() -> T + Send + 'static,
    ) -> io::Result<ArchiveTask<T>> {
        if self.queue.is_none() {
            let (jobs, queue) = sync_channel::<ArchiveJob>(ARCHIVE_JOBS);
            let owner = thread::Builder::new()
                .name("recording-archive".into())
                .spawn(move || queue.into_iter().for_each(|job| job()))?;
            self.queue = Some((jobs, owner));
        }
        let waker = self.waker.clone();
        let (reply, result) = sync_channel(1);
        let job: ArchiveJob = Box::new(move || {
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work));
            let _ = reply.send(outcome);
            if let Some(waker) = waker {
                waker.wake();
            }
        });
        let (jobs, _) = self.queue.as_ref().expect("archive owner");
        jobs.try_send(job)
            .map_err(|_| io::Error::other("archive owner unavailable"))?;
        Ok(ArchiveTask { result, done: None })
    }

    fn stop(&mut self) {
        if let Some((jobs, owner)) = self.queue.take() {
            drop(jobs);
            let _ = owner.join();
        }
    }
}

struct ArchiveTask<T> {
    result: Receiver<thread::Result<T>>,
    done: Option<thread::Result<T>>,
}

impl<T> ArchiveTask<T> {
    fn finished(&mut self) -> bool {
        if self.done.is_none() {
            match self.result.try_recv() {
                Ok(outcome) => self.done = Some(outcome),
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => panic!("archive owner exited"),
            }
        }
        self.done.is_some()
    }

    fn join(mut self) -> T {
        let outcome = self
            .done
            .take()
            .unwrap_or_else(|| self.result.recv().expect("archive owner exited"));
        outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    }
}

enum ArchiveTransition {
    Admission(Admission),
    Stop(PendingStop),
}

/// A start whose storage preparation runs on the archive owner. Ingress keeps
/// pre-roll and intervening leases from `floor` in bounded history meanwhile.
struct Admission {
    id: RecordingId,
    floor: i64,
    generation: u64,
    activity: u64,
    abort: Arc<AtomicBool>,
    task: Option<ArchiveTask<Prepared>>,
    kind: AdmissionKind,
}

enum AdmissionKind {
    Initial {
        trigger: Duration,
        preview_end: Option<Duration>,
    },
    Successor {
        retry: LiveContinuation,
        preview_boundary: Option<Range<i64>>,
        // Dropping the permit before confirmation lets the writer exit.
        confirm: Option<Sender<()>>,
        stage: Option<(Duration, Box<PartStager>)>,
    },
}

enum Prepared {
    Initial {
        stage: Result<Box<PartStager>, ArchiveStageError>,
        incident: Option<IncidentId>,
        cancelled: bool,
    },
    Successor(SuccessorPreparation),
}

enum SuccessorPreparation {
    Staged(i64, Box<PartStager>),
    Disposed,
    NoCapacity,
    Refused(ArchiveStageError),
}

struct PendingStop {
    id: RecordingId,
    active: Box<Active>,
    through: Duration,
    stopping: Arc<AtomicBool>,
    task: Option<ArchiveTask<StopOutcome>>,
}

/// The durable stop and, for an interrupted seal, its queued preview closure.
struct StopOutcome {
    persisted: Result<(), RecordingWriteError>,
    closure_queued: bool,
}

const STOP_UNCHANGED: StopOutcome = StopOutcome {
    persisted: Ok(()),
    closure_queued: false,
};

/// An interrupted preview closure computed on ingress from the capture clock.
struct PreviewClosure {
    incident: IncidentId,
    session: SessionId,
    at: i64,
    audio_running: bool,
}

#[derive(Clone)]
struct LiveContinuation {
    parent: ArchiveParent,
    capture: Weak<SelectionClock>,
    generation: u64,
    activity: u64,
    rollover_boundary: Option<std::ops::Range<i64>>,
    preview: Option<Weak<()>>,
}

impl LiveContinuation {
    fn recording_active(&self, capture: &SelectionClock) -> bool {
        capture.active.load(Ordering::Acquire)
            && capture.activity.load(Ordering::Acquire) == self.activity
    }

    fn active(&self, id: MediaId) -> bool {
        self.parent.allocation.media == id
            && self.capture.upgrade().is_some_and(|capture| {
                capture.camera_current(self.generation)
                    && (self.recording_active(&capture)
                        || self
                            .preview
                            .as_ref()
                            .is_some_and(|window| window.strong_count() > 0))
            })
    }
}

fn merge_boundaries(
    first: Option<std::ops::Range<i64>>,
    second: Option<std::ops::Range<i64>>,
) -> Option<std::ops::Range<i64>> {
    match (first, second) {
        (Some(a), Some(b)) => Some(a.start.min(b.start)..a.end.max(b.end)),
        (first, second) => first.or(second),
    }
}

fn continuation_disposed(producer: &MediaProducer<'_>, media: MediaId) -> bool {
    producer
        .rollover(media)
        .is_ok_and(|state| state.is_none_or(|state| state.transferred || !state.pinned))
}

struct PreviewWindow {
    incident: IncidentId,
    session: SessionId,
    generation: u64,
    trigger: Duration,
    end: Duration,
    detached: Option<PreviewTail>,
    continuation: Option<PreviewContinuation>,
    interrupted_at: Option<Duration>,
    closure_queued: bool,
    // Whether the owner found the live preview already closed.
    ended: Option<bool>,
}

impl PreviewWindow {
    /// Stamp the capture-clock interruption point once the window is lost.
    fn mark_lost(
        &mut self,
        selection: &SelectionClock,
        generation: u64,
        interrupted: bool,
        through: Duration,
    ) -> bool {
        let camera_loss = selection.camera_loss_at(self.generation);
        let lost = interrupted || camera_loss.is_some() || generation != self.generation;
        if lost {
            self.interrupted_at
                .get_or_insert(camera_loss.unwrap_or(through).clamp(self.trigger, self.end));
        }
        lost
    }

    fn defer(
        &mut self,
        id: RecordingId,
        activity: u64,
        parent: ArchiveParent,
        history_start: i64,
        capture: &Arc<SelectionClock>,
        previews: &Mutex<Vec<LiveContinuation>>,
    ) {
        let ticket = Arc::new(());
        let retry = LiveContinuation {
            parent,
            capture: Arc::downgrade(capture),
            generation: self.generation,
            activity,
            rollover_boundary: Some(history_start..capture_ns(self.end)),
            preview: Some(Arc::downgrade(&ticket)),
        };
        previews
            .lock()
            .expect("preview continuations")
            .push(retry.clone());
        self.continuation = Some(PreviewContinuation {
            id,
            retry,
            _ticket: ticket,
        });
    }

    fn history_boundary(&self) -> Option<&std::ops::Range<i64>> {
        if let Some(next) = &self.continuation {
            next.retry.rollover_boundary.as_ref()
        } else {
            self.detached.as_ref()?.boundary.as_ref()
        }
    }
}

struct PreviewContinuation {
    id: RecordingId,
    retry: LiveContinuation,
    _ticket: Arc<()>,
}

struct PreviewTail {
    id: RecordingId,
    stage: PartStager,
    cut: Duration,
    rollover_cut: Option<i64>,
    stop: Option<Duration>,
    // A superseded successor's tail takes its parent's stop from the owner.
    parent: Option<ArchiveParent>,
    marked: bool,
    mark_failed: bool,
    rollover: Option<Result<Option<i64>, MediaError>>,
    #[cfg(test)]
    exhaust: (bool, bool),
    activity: u64,
    boundary: Option<std::ops::Range<i64>>,
}

/// Storage work for preview maintenance, run in one batch on the owner.
enum PreviewRequest {
    Closure {
        at: i64,
        interrupted: bool,
        audio_running: bool,
    },
    Live,
    Successor(Box<TailRequest>),
    Mark(MediaId),
    Rollover(MediaId),
    ParentStop(MediaId),
}

/// A preview tail successor the owner opens from its parent's rollover.
struct TailRequest {
    parent: ArchiveParent,
    id: RecordingId,
    ingress: ArchiveIngress,
    request: ArchiveStageRequest,
    capture: Arc<SelectionClock>,
    generation: u64,
}

enum PreviewReply {
    Closure(bool),
    Ended(bool),
    Successor(TailPreparation),
    Marked(Result<(), MediaError>),
    #[cfg(test)]
    Exhaust((bool, bool)),
    Rollover(Result<Option<i64>, MediaError>),
    ParentStop(Result<Option<i64>, MediaError>),
}

enum TailPreparation {
    Staged(Box<PartStager>, i64),
    Finished,
    Waiting,
}

fn maintain_previews(
    store: &Arc<Mutex<MediaStorage>>,
    requests: Vec<((IncidentId, SessionId), PreviewRequest)>,
) -> Vec<(IncidentId, PreviewReply)> {
    let producer = MediaProducer::new(store);
    let mut replies = Vec::with_capacity(requests.len());
    for ((incident, session), request) in requests {
        let reply = match request {
            PreviewRequest::Closure {
                at,
                interrupted,
                audio_running,
            } => PreviewReply::Closure(store.lock().is_ok_and(|mut store| {
                store.queue_preview_closure(
                    incident,
                    session,
                    at,
                    interrupted,
                    Some(audio_running),
                );
                true
            })),
            PreviewRequest::Live => {
                PreviewReply::Ended(producer.has_live_preview(incident) == Ok(false))
            }
            PreviewRequest::Successor(tail) => {
                let TailRequest {
                    parent,
                    id,
                    ingress,
                    request,
                    capture,
                    generation,
                } = *tail;
                PreviewReply::Successor(match producer.rollover_admission(parent) {
                    Ok(Some((next, floor))) => {
                        match producer.requested_recording_stop(parent.allocation.media) {
                            Ok(stop) => PartStager::start_archive_successor(
                                id,
                                ingress,
                                floor,
                                Arc::clone(store),
                                request,
                                (next, None),
                                move || capture.camera_current(generation),
                            )
                            .map_or(
                                TailPreparation::Waiting,
                                |stage| {
                                    TailPreparation::Staged(
                                        Box::new(stage),
                                        stop.unwrap_or(parent.cut),
                                    )
                                },
                            ),
                            Err(_) => TailPreparation::Waiting,
                        }
                    }
                    Ok(None)
                        if producer.preview_continuation_finished(parent.allocation.media)
                            == Ok(true) =>
                    {
                        TailPreparation::Finished
                    }
                    _ => TailPreparation::Waiting,
                })
            }
            PreviewRequest::Mark(media) => {
                let marked = store
                    .lock()
                    .map_err(|_| MediaError::File)
                    .and_then(|store| store.mark_live_preview_tail(media));
                #[cfg(test)]
                if marked.is_ok()
                    && let Ok(mut store) = store.lock()
                {
                    replies.push((
                        incident,
                        PreviewReply::Exhaust((
                            std::mem::take(&mut store.exhaust_journal_on_detach),
                            std::mem::take(&mut store.exhaust_journal_after_detached_cut),
                        )),
                    ));
                }
                PreviewReply::Marked(marked)
            }
            PreviewRequest::Rollover(media) => PreviewReply::Rollover(
                producer
                    .rollover(media)
                    .map(|state| state.map(|state| state.cut)),
            ),
            PreviewRequest::ParentStop(media) => {
                PreviewReply::ParentStop(producer.requested_recording_stop(media))
            }
        };
        replies.push((incident, reply));
    }
    replies
}

pub(super) struct ArchiveRecorder {
    live_preview: bool,
    preview_windows: Vec<PreviewWindow>,
    settings: Arc<Settings>,
    store: Arc<Mutex<MediaStorage>>,
    admitting: Arc<AtomicBool>,
    limits: RecordingLimits,
    session: Option<Ingress>,
    active: Option<Active>,
    final_progress: Option<Result<RecorderInput, RecordingWriteError>>,
    closed_recording: Option<RecordingId>,
    sealing: Vec<(Option<RecordingId>, PendingArchiveSeal)>,
    failed_seals: Vec<RecordingId>,
    rollover_report: Option<RecorderRollover>,
    transition: Option<ArchiveTransition>,
    owner: ArchiveOwner,
    maintenance: Option<ArchiveTask<Vec<(IncidentId, PreviewReply)>>>,
    // The capacity check for the deferred successor's parent.
    capacity: Option<(ArchiveParent, ArchiveTask<bool>)>,
    // Retirement of a discarded initial attempt.
    retiring: Option<ArchiveTask<()>>,
    continuation: Arc<Mutex<Option<LiveContinuation>>>,
    preview_continuations: Arc<Mutex<Vec<LiveContinuation>>>,
}

pub(super) fn capture_ns(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX / 2)
}

/// Keep the old writer's custody while a failed stop is retried within the
/// service's stop-flush window. A row that no longer takes the stop has
/// already ended. Past the window, or when stopping, the timestamp stays
/// queued as the replay fence for the service flush and the seal closure.
fn persist_stop(
    store: &Mutex<MediaStorage>,
    media: MediaId,
    stop: Duration,
    stopping: &AtomicBool,
) -> Result<(), RecordingWriteError> {
    let deadline = Instant::now() + STOP_FLUSH_RETRY_WINDOW;
    loop {
        match MediaProducer::new(store).persist_handoff_stop(media, capture_ns(stop)) {
            Ok(()) => return Ok(()),
            Err(error @ MediaError::Unavailable) => return Err(archive_write_error(error)),
            Err(error)
                if stopping.load(Ordering::Acquire)
                    || Instant::now() + WORKER_RETRY >= deadline =>
            {
                return Err(archive_write_error(error));
            }
            Err(_) => thread::sleep(WORKER_RETRY),
        }
    }
}

/// Reserve, open and initialize an archive writer on the archive owner.
/// Cleanup of a cancelled admission stays on the owner as well.
fn admit(
    store: &Arc<Mutex<MediaStorage>>,
    (id, ingress, trigger, request): (RecordingId, ArchiveIngress, Duration, ArchiveStageRequest),
    (preview, generation): (Option<OwnedPreviewRequest>, u64),
    selection: &SelectionClock,
    abort: &AtomicBool,
    admitting: &AtomicBool,
) -> Prepared {
    // A retirement queued before this admission may have cleared the fence.
    admitting.store(true, Ordering::Release);
    let producer = MediaProducer::new(store);
    let now_ms = request.now_ms;
    #[cfg(test)]
    let request = {
        let mut request = request;
        if let Some(limit) = store.lock().unwrap().initial_archive_journal_limit.take() {
            request.limits.journal_fragments = limit;
        }
        request
    };
    let mut allocation = None;
    let stage = PartStager::start_archive_observed(
        id,
        ingress,
        trigger,
        &producer,
        request,
        true,
        |saved| allocation = Some(saved),
    );
    let cancelled = abort.load(Ordering::Acquire);
    if let Some(allocation) = allocation
        && preview.is_some_and(|preview| matches!(preview.custody, PreviewCustody::Live { .. }))
        && (cancelled || stage.is_err())
        && let Ok(mut store) = store.lock()
    {
        store.queue_preview_closure(
            allocation.part.incident,
            id.session(),
            capture_ns(trigger),
            true,
            None,
        );
    }
    if cancelled {
        drop(stage);
        if let Some(allocation) = allocation {
            let _ = producer.retire_at(allocation.media, now_ms);
        }
        admitting.store(false, Ordering::Release);
        return Prepared::Initial {
            stage: Err(MediaError::Unavailable.into()),
            incident: None,
            cancelled: true,
        };
    }
    admitting.store(false, Ordering::Release);
    if let Ok(stage) = &stage
        && let Some(trace) = producer.diagnostic_trace()
    {
        if let Some((generation, since, at)) = *selection.confirmation.lock().unwrap() {
            trace.activated(id.session(), generation, since, at);
        }
        trace.allocated(
            id.session(),
            generation,
            trigger,
            stage.archive_allocation().expect("archive stager"),
        );
    }
    Prepared::Initial {
        stage: stage.map(Box::new),
        incident: allocation.map(|allocation| allocation.part.incident),
        cancelled: false,
    }
}

/// Admit a successor retry and spawn its writer, which waits for any
/// confirmation gate before it opens storage and writes the journal header.
fn prepare_successor(
    store: &Arc<Mutex<MediaStorage>>,
    (id, ingress, request): (RecordingId, ArchiveIngress, ArchiveStageRequest),
    parent: ArchiveParent,
    gate: Option<std::sync::mpsc::Receiver<()>>,
    eligible: impl Fn() -> bool + Send + 'static,
) -> SuccessorPreparation {
    let producer = MediaProducer::new(store);
    let Some((next, floor)) = producer.rollover_admission(parent).ok().flatten() else {
        return if continuation_disposed(&producer, parent.allocation.media) {
            SuccessorPreparation::Disposed
        } else {
            SuccessorPreparation::NoCapacity
        };
    };
    match PartStager::start_archive_successor(
        id,
        ingress,
        floor,
        Arc::clone(store),
        request,
        (next, gate),
        eligible,
    ) {
        Ok(stage) => SuccessorPreparation::Staged(floor, Box::new(stage)),
        Err(error) => SuccessorPreparation::Refused(error),
    }
}

impl ArchiveRecorder {
    fn request(&self, start: RecordingStart, now_ms: i64) -> ArchiveStageRequest {
        ArchiveStageRequest {
            start,
            limits: self.limits,
            now_ms,
            queue_slots: queue_limits(&self.settings)
                .into_iter()
                .sum::<usize>()
                .min(1024),
        }
    }

    fn begin_admission(
        &mut self,
        id: RecordingId,
        trigger: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        let Some(session) = self
            .session
            .as_ref()
            .filter(|session| session.id == id.session())
        else {
            return Some(RecorderStart::Failed);
        };
        let (Some(triggered_at_ms), Some(now_ms)) =
            (session.epoch.unix_ms(trigger), unix_ms(SystemTime::now()))
        else {
            return Some(RecorderStart::Failed);
        };
        if cancelled.load(Ordering::Acquire) {
            return Some(RecorderStart::Cancelled);
        }
        self.admitting.store(true, Ordering::Release);
        let generation = session.selection.generation.load(Ordering::Acquire);
        let preview = self.live_preview.then(|| {
            OwnedPreviewRequest::live(
                &self.settings,
                id.session(),
                generation,
                capture_ns(trigger),
                capture_ns(trigger + Duration::from_secs(PREVIEW_SECONDS.into())),
                triggered_at_ms,
            )
        });
        let start = preview.map_or(
            RecordingStart::Incident { triggered_at_ms },
            RecordingStart::OwnedPreview,
        );
        let request = self.request(start, now_ms);
        let ingress = ArchiveIngress::of(&session.history);
        let abort = Arc::new(AtomicBool::new(false));
        let task = {
            let store = Arc::clone(&self.store);
            let admitting = Arc::clone(&self.admitting);
            let selection = Arc::clone(&session.selection);
            let abort = Arc::clone(&abort);
            move || {
                admit(
                    &store,
                    (id, ingress, trigger, request),
                    (preview, generation),
                    &selection,
                    &abort,
                    &admitting,
                )
            }
        };
        let activity = session.selection.activity.load(Ordering::Acquire);
        let Ok(task) = self.owner.run(task) else {
            self.admitting.store(false, Ordering::Release);
            return Some(RecorderStart::Failed);
        };
        self.transition = Some(ArchiveTransition::Admission(Admission {
            id,
            floor: ingress.pre_roll_start(trigger),
            generation,
            activity,
            abort,
            task: Some(task),
            kind: AdmissionKind::Initial {
                trigger,
                preview_end: preview
                    .filter(|preview| matches!(preview.custody, PreviewCustody::Live { .. }))
                    .map(|preview| Duration::from_nanos(preview.end_ns as u64)),
            },
        }));
        None
    }

    fn begin_successor_admission(
        &mut self,
        id: RecordingId,
        allocation: RecordingAllocation,
        cut: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        let Some(session) = self.session.as_ref().filter(|s| s.id == id.session()) else {
            return Some(RecorderStart::Cancelled);
        };
        let Some(now_ms) = unix_ms(SystemTime::now()) else {
            return Some(RecorderStart::Failed);
        };
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        let retry = self
            .continuation
            .lock()
            .expect("continuation lock")
            .as_ref()
            .filter(|retry| {
                retry.parent == parent
                    && retry.active(allocation.media)
                    && retry.recording_active(&session.selection)
            })
            .cloned();
        let Some(retry) = retry else {
            return Some(RecorderStart::Cancelled);
        };
        if cancelled.load(Ordering::Acquire) {
            return Some(RecorderStart::Cancelled);
        }
        let request = self.request(RecordingStart::Successor(allocation.part.incident), now_ms);
        let generation = retry.generation;
        let preview = self
            .preview_windows
            .iter()
            .filter_map(|window| window.continuation.as_ref())
            .find(|next| next.retry.parent == parent);
        let preview_boundary = preview.and_then(|next| next.retry.rollover_boundary.clone());
        let (confirm, gate) = preview.map(|_| channel()).unzip();
        let live_preview = preview.is_some();
        let ingress = ArchiveIngress::of(&session.history);
        let abort = Arc::new(AtomicBool::new(false));
        let eligible = {
            let retry = retry.clone();
            let capture = Arc::clone(&session.selection);
            let abort = Arc::clone(&abort);
            move || {
                !abort.load(Ordering::Acquire)
                    && (retry.active(allocation.media)
                        || (live_preview && capture.camera_current(generation)))
            }
        };
        let floor = retry
            .rollover_boundary
            .as_ref()
            .map_or(parent.cut, |boundary| boundary.start.min(parent.cut));
        self.admitting.store(true, Ordering::Release);
        let task = {
            let store = Arc::clone(&self.store);
            let admitting = Arc::clone(&self.admitting);
            move || {
                admitting.store(true, Ordering::Release);
                let prepared =
                    prepare_successor(&store, (id, ingress, request), parent, gate, eligible);
                admitting.store(false, Ordering::Release);
                Prepared::Successor(prepared)
            }
        };
        let Ok(task) = self.owner.run(task) else {
            self.admitting.store(false, Ordering::Release);
            return Some(RecorderStart::Failed);
        };
        self.transition = Some(ArchiveTransition::Admission(Admission {
            id,
            floor,
            generation,
            activity: retry.activity,
            abort,
            task: Some(task),
            kind: AdmissionKind::Successor {
                retry,
                preview_boundary,
                confirm,
                stage: None,
            },
        }));
        None
    }

    fn advance_admission(&mut self, cancelled: bool) -> StartProgress {
        let Some(ArchiveTransition::Admission(admission)) = &mut self.transition else {
            return StartProgress::Settled(RecorderStart::Failed);
        };
        if cancelled {
            admission.abort.store(true, Ordering::Release);
        }
        // A discard aborts the attempt without waiting for its owner.
        let cancelled = admission.abort.load(Ordering::Acquire);
        if admission.task.as_mut().is_some_and(|task| !task.finished()) {
            return StartProgress::Pending;
        }
        if let Some(task) = admission.task.take() {
            match (task.join(), &mut admission.kind) {
                (Prepared::Initial { .. }, AdmissionKind::Successor { .. })
                | (Prepared::Successor(_), AdmissionKind::Initial { .. }) => {
                    unreachable!("admission kind")
                }
                (
                    Prepared::Initial {
                        stage,
                        incident,
                        cancelled,
                    },
                    AdmissionKind::Initial { .. },
                ) => {
                    let Some(ArchiveTransition::Admission(admission)) = self.transition.take()
                    else {
                        unreachable!("pending admission");
                    };
                    return StartProgress::Settled(
                        self.admitted(admission, stage, incident, cancelled),
                    );
                }
                (Prepared::Successor(prepared), AdmissionKind::Successor { retry, stage, .. }) => {
                    let media = retry.parent.allocation.media;
                    let refused = match prepared {
                        SuccessorPreparation::Staged(floor, staged) => {
                            self.continuation.lock().expect("continuation lock").take();
                            admission.floor = admission.floor.min(floor);
                            *stage = Some((Duration::from_nanos(floor as u64), staged));
                            None
                        }
                        SuccessorPreparation::Disposed => {
                            self.continuation.lock().expect("continuation lock").take();
                            Some(RecorderStart::Cancelled)
                        }
                        SuccessorPreparation::NoCapacity => Some(RecorderStart::CapacityRejected),
                        SuccessorPreparation::Refused(_)
                            if cancelled
                                || admission.abort.load(Ordering::Acquire)
                                || !retry.active(media) =>
                        {
                            Some(RecorderStart::Cancelled)
                        }
                        SuccessorPreparation::Refused(ArchiveStageError::Storage(
                            MediaError::Pressure
                            | MediaError::Unavailable
                            | MediaError::State(crate::storage::StorageError::Busy),
                        )) => Some(RecorderStart::CapacityRejected),
                        SuccessorPreparation::Refused(_) => Some(RecorderStart::Failed),
                    };
                    if let Some(result) = refused {
                        self.transition = None;
                        return StartProgress::Settled(result);
                    }
                }
            }
        }
        let Some(ArchiveTransition::Admission(admission)) = &mut self.transition else {
            unreachable!("pending admission");
        };
        let AdmissionKind::Successor {
            confirm,
            stage: Some((_, stage)),
            ..
        } = &mut admission.kind
        else {
            unreachable!("staged successor");
        };
        let ready = stage.archive_ready();
        if cancelled || ready == Some(false) {
            // Cancellation can race initialization. Either way the writer
            // exits without a seal and retires the reserved successor.
            let intake_cancelled = stage.archive_intake_cancelled();
            self.retire_successor();
            return StartProgress::Settled(if cancelled || intake_cancelled {
                RecorderStart::Cancelled
            } else {
                RecorderStart::Failed
            });
        }
        if confirm.is_some() {
            return StartProgress::AwaitingConfirmation;
        }
        if ready.is_none() {
            return StartProgress::Pending;
        }
        let Some(ArchiveTransition::Admission(admission)) = self.transition.take() else {
            unreachable!("pending admission");
        };
        let AdmissionKind::Successor {
            retry,
            preview_boundary,
            stage: Some((floor, stage)),
            ..
        } = admission.kind
        else {
            unreachable!("staged successor");
        };
        // Readiness transfers preview custody to the successor writer.
        let preview = self
            .preview_windows
            .iter_mut()
            .find(|window| {
                window
                    .continuation
                    .as_ref()
                    .is_some_and(|next| next.retry.parent == retry.parent)
            })
            .and_then(|window| window.continuation.take());
        let retained = self.retained_since(admission.floor);
        self.active = Some(Active {
            id: admission.id,
            stage: *stage,
            through: floor,
            written: false,
            trigger: floor,
            floor,
            planner: CutPlanner::default(),
            successor: true,
            seal: None,
            interrupted: false,
            preview,
            generation: admission.generation,
            activity: admission.activity,
            rollover: None,
            rollover_boundary: merge_boundaries(
                merge_boundaries(retry.rollover_boundary, preview_boundary),
                retained,
            ),
        });
        StartProgress::Settled(RecorderStart::Started)
    }

    fn admitted(
        &mut self,
        admission: Admission,
        stage: Result<Box<PartStager>, ArchiveStageError>,
        incident: Option<IncidentId>,
        cancelled: bool,
    ) -> RecorderStart {
        let AdmissionKind::Initial {
            trigger,
            preview_end,
        } = admission.kind
        else {
            unreachable!("initial admission");
        };
        let id = admission.id;
        if cancelled {
            return RecorderStart::Cancelled;
        }
        let stage = match stage {
            Ok(stage) => *stage,
            Err(ArchiveStageError::Storage(
                MediaError::Pressure | MediaError::State(crate::storage::StorageError::Busy),
            )) => return RecorderStart::CapacityRejected,
            Err(_) => return RecorderStart::Failed,
        };
        if let (Some(incident), Some(end)) = (incident, preview_end) {
            self.preview_windows.push(PreviewWindow {
                incident,
                session: id.session(),
                generation: admission.generation,
                trigger,
                end,
                detached: None,
                continuation: None,
                interrupted_at: None,
                closure_queued: false,
                ended: None,
            });
        }
        let config = self.settings.recording();
        let floor = trigger.saturating_sub(Duration::from_secs(config.pre_roll_seconds.into()));
        let retained = self.retained_since(admission.floor);
        self.active = Some(Active {
            id,
            stage,
            through: trigger,
            written: false,
            floor,
            planner: CutPlanner::default(),
            successor: false,
            generation: admission.generation,
            activity: admission.activity,
            rollover: None,
            // Keep history retained while starting until it is collected.
            rollover_boundary: retained,
            trigger,
            seal: None,
            interrupted: false,
            preview: None,
        });
        RecorderStart::Started
    }

    /// The eligible history a settled admission must still collect.
    fn retained_since(&self, floor: i64) -> Option<Range<i64>> {
        let now = capture_ns(self.session.as_ref()?.epoch.elapsed());
        (floor < now).then_some(floor..now)
    }

    /// Settle a pending start for synchronous callers.
    fn wait_start(&mut self, cancelled: &AtomicBool) -> RecorderStart {
        loop {
            match self.advance_admission(cancelled.load(Ordering::Acquire)) {
                StartProgress::Settled(result) => return result,
                StartProgress::AwaitingConfirmation => self.confirm_admission(),
                StartProgress::Pending => thread::sleep(POLL),
            }
        }
    }

    /// Retire a pending successor. Its writer exits without a seal, which
    /// releases the gate and returns the reserved successor to replay.
    fn retire_successor(&mut self) {
        let Some(ArchiveTransition::Admission(mut admission)) = self.transition.take() else {
            return;
        };
        admission.abort.store(true, Ordering::Release);
        let prepared = admission.task.take().map(ArchiveTask::join);
        let AdmissionKind::Successor { confirm, stage, .. } = admission.kind else {
            unreachable!("successor admission");
        };
        drop(confirm);
        let staged = match prepared {
            Some(Prepared::Successor(SuccessorPreparation::Staged(_, stage))) => Some(stage),
            _ => stage.map(|(_, stage)| stage),
        };
        if let Some(stage) = staged {
            self.sealing.push((None, stage.abandon_archive()));
        }
    }

    fn confirm_admission(&mut self) {
        let Some(ArchiveTransition::Admission(Admission {
            kind:
                AdmissionKind::Successor {
                    confirm,
                    stage: Some(_),
                    ..
                },
            ..
        })) = &mut self.transition
        else {
            return;
        };
        // The preview keeps its continuation until the writer is ready, so a
        // retired attempt returns custody to the preview path.
        if let Some(confirm) = confirm.take() {
            let _ = confirm.send(());
        }
    }

    fn transition_boundary(&self) -> Option<Range<i64>> {
        match self.transition.as_ref()? {
            ArchiveTransition::Admission(admission) => Some(admission.floor..i64::MAX),
            ArchiveTransition::Stop(stop) => {
                let incident = stop.active.stage.archive_allocation()?.part.incident;
                let preview = self
                    .preview_windows
                    .iter()
                    .any(|window| window.incident == incident && window.interrupted_at.is_none());
                merge_boundaries(
                    stop.active.rollover_boundary.clone(),
                    preview.then(|| capture_ns(stop.through)..i64::MAX),
                )
            }
        }
    }

    /// Settle any pending transition before teardown needs exclusive storage.
    fn settle_transition(&mut self) {
        match self.transition.take() {
            Some(ArchiveTransition::Admission(mut admission))
                if matches!(admission.kind, AdmissionKind::Initial { .. }) =>
            {
                // A start that wins the race is released like an active one.
                if let Some(Prepared::Initial {
                    stage,
                    incident,
                    cancelled,
                }) = admission.task.take().map(ArchiveTask::join)
                {
                    let _ = self.admitted(admission, stage, incident, cancelled);
                }
            }
            Some(ArchiveTransition::Admission(admission)) => {
                self.transition = Some(ArchiveTransition::Admission(admission));
                self.retire_successor();
            }
            Some(ArchiveTransition::Stop(stop)) => {
                stop.stopping.store(true, Ordering::Release);
                let outcome = stop.task.map_or(STOP_UNCHANGED, ArchiveTask::join);
                let _ = self.complete_finalize(stop.id, *stop.active, stop.through, outcome);
            }
            None => {}
        }
    }

    /// Stamp an interrupted seal's preview window on the capture clock and
    /// describe the closure the archive owner queues with the stop.
    fn interrupt_preview(&mut self, active: &Active, through: Duration) -> Option<PreviewClosure> {
        if !active.interrupted {
            return None;
        }
        let incident = active.stage.archive_allocation()?.part.incident;
        let selection = &self.session.as_ref()?.selection;
        let window = self
            .preview_windows
            .iter_mut()
            .find(|window| window.incident == incident)?;
        let stop = active.seal.unwrap_or(through);
        let at = selection
            .camera_loss_at(window.generation)
            .map_or(stop, |loss| loss.min(stop));
        let at = *window
            .interrupted_at
            .get_or_insert(at.clamp(window.trigger, window.end));
        (!window.closure_queued).then(|| PreviewClosure {
            incident,
            session: window.session,
            at: capture_ns(at),
            audio_running: selection.audio_running.load(Ordering::Acquire),
        })
    }

    /// Release the old writer after its durable stop or replay fence and
    /// settle the seal once, without storage access. Remaining preview work
    /// resumes through the archive owner on later polls.
    fn complete_finalize(
        &mut self,
        id: RecordingId,
        active: Active,
        through: Duration,
        StopOutcome {
            persisted: stop_persisted,
            closure_queued,
        }: StopOutcome,
    ) -> EffectOutcome {
        let epoch = self.session.as_ref().expect("active ingress").epoch;
        let incident = active
            .stage
            .archive_allocation()
            .expect("archive stager")
            .part
            .incident;
        if closure_queued
            && let Some(window) = self
                .preview_windows
                .iter_mut()
                .find(|window| window.incident == incident)
        {
            window.closure_queued = true;
        }
        if !active.interrupted
            && self.preview_windows.iter().any(|window| {
                window.incident == incident
                    && through < window.end
                    && window.interrupted_at.is_none()
            })
        {
            if active.stage.reservation_full() && active.rollover.is_some() {
                self.defer_preview_tail(&active, through);
            } else {
                self.detach_preview_tail(active, through);
                return stop_persisted.map_or(EffectOutcome::Failed, |()| EffectOutcome::Succeeded);
            }
        }
        match self.close(active.stage, through, epoch, active.seal, false) {
            Ok(seal) => {
                self.sealing.push((Some(id), seal));
                match stop_persisted {
                    Ok(()) => EffectOutcome::Succeeded,
                    Err(error) => {
                        self.final_progress = Some(Err(error));
                        EffectOutcome::Failed
                    }
                }
            }
            Err(error) => {
                self.final_progress = Some(Err(error));
                EffectOutcome::Failed
            }
        }
    }

    fn history_boundaries(&self) -> Vec<std::ops::Range<i64>> {
        let pending = self.transition_boundary();
        let retry = self.continuation.lock().expect("continuation lock");
        self.preview_windows
            .iter()
            .filter_map(PreviewWindow::history_boundary)
            .chain(pending.as_ref())
            .chain(
                self.active
                    .iter()
                    .filter_map(|active| active.rollover_boundary.as_ref()),
            )
            .chain(
                retry
                    .iter()
                    .filter(|retry| retry.active(retry.parent.allocation.media))
                    .filter_map(|retry| retry.rollover_boundary.as_ref()),
            )
            .cloned()
            .collect()
    }

    /// Apply completed preview maintenance. Teardown waits for it.
    fn apply_preview_maintenance(&mut self, wait: bool) {
        let Some(task) = self.maintenance.as_mut() else {
            return;
        };
        if !wait && !task.finished() {
            return;
        }
        let replies = self.maintenance.take().expect("preview maintenance").join();
        self.apply_preview_replies(replies);
    }

    fn apply_preview_replies(&mut self, replies: Vec<(IncidentId, PreviewReply)>) {
        let now = self
            .session
            .as_ref()
            .map_or(Duration::ZERO, |session| session.epoch.elapsed());
        for (incident, reply) in replies {
            let window = self
                .preview_windows
                .iter_mut()
                .find(|window| window.incident == incident);
            match reply {
                PreviewReply::Closure(saved) => {
                    if let Some(window) = window {
                        window.closure_queued |= saved;
                    }
                }
                PreviewReply::Ended(ended) => {
                    if let Some(window) = window {
                        window.ended = Some(ended);
                    }
                }
                PreviewReply::Successor(TailPreparation::Staged(stage, stop)) => {
                    let Some(window) = window.filter(|window| {
                        window.interrupted_at.is_none() && window.continuation.is_some()
                    }) else {
                        self.sealing.push((None, stage.abandon_archive()));
                        continue;
                    };
                    let continuation = window.continuation.take().expect("preview continuation");
                    window.detached = Some(PreviewTail {
                        id: continuation.id,
                        stage: *stage,
                        cut: window.end,
                        rollover_cut: None,
                        stop: Some(Duration::from_nanos(stop as u64)),
                        parent: None,
                        marked: false,
                        mark_failed: false,
                        rollover: None,
                        #[cfg(test)]
                        exhaust: (false, false),
                        activity: continuation.retry.activity,
                        boundary: continuation.retry.rollover_boundary,
                    });
                }
                PreviewReply::Successor(TailPreparation::Finished) => {
                    if let Some(window) = window {
                        window
                            .interrupted_at
                            .get_or_insert(now.max(window.trigger).min(window.end));
                    }
                }
                PreviewReply::Successor(TailPreparation::Waiting) => {}
                PreviewReply::Marked(marked) => {
                    let Some(window) = window else { continue };
                    let Some(tail) = window.detached.as_mut() else {
                        continue;
                    };
                    match marked {
                        Ok(()) => tail.marked = true,
                        Err(MediaError::State(crate::storage::StorageError::Busy))
                            if now < window.end => {}
                        Err(_) => {
                            tail.mark_failed = true;
                            window
                                .interrupted_at
                                .get_or_insert(tail.cut.clamp(window.trigger, window.end));
                        }
                    }
                }
                #[cfg(test)]
                PreviewReply::Exhaust(hooks) => {
                    if let Some(tail) = window.and_then(|window| window.detached.as_mut()) {
                        tail.exhaust = hooks;
                    }
                }
                PreviewReply::Rollover(rollover) => {
                    if let Some(tail) = window.and_then(|window| window.detached.as_mut()) {
                        tail.rollover = Some(rollover);
                    }
                }
                PreviewReply::ParentStop(stop) => {
                    let Some(window) = window else { continue };
                    let Some(parent) = window.detached.as_mut().and_then(|tail| tail.parent.take())
                    else {
                        continue;
                    };
                    match stop {
                        Ok(stop) => {
                            let tail = window.detached.as_mut().expect("preview tail");
                            tail.stop =
                                Some(Duration::from_nanos(stop.unwrap_or(parent.cut) as u64));
                        }
                        Err(_) => {
                            // Without the parent stop the tail ends at the parent's cut.
                            window.interrupted_at = Some(
                                Duration::from_nanos(parent.cut as u64)
                                    .clamp(window.trigger, window.end),
                            );
                            let tail = window.detached.take().expect("preview tail");
                            self.sealing.push((None, tail.stage.abandon_archive()));
                        }
                    }
                }
            }
        }
    }

    /// Settle preview windows on ingress from the capture clock. Storage work
    /// they need runs as one batch on the archive owner, and its replies are
    /// applied on a later poll. Teardown completes them directly.
    fn settle_preview_windows(&mut self, interrupted: bool) {
        self.apply_preview_maintenance(interrupted);
        if self.preview_windows.is_empty() {
            return;
        }
        let mut boundaries = self.history_boundaries();
        let Some(session) = self.session.as_mut() else {
            return;
        };
        let now = session.epoch.elapsed();
        let through = if interrupted {
            now
        } else {
            session.selection.through()
        };
        let generation = session.selection.generation.load(Ordering::Acquire);
        let sealing = self
            .active
            .as_ref()
            .is_some_and(|active| active.seal.is_some());
        if self.transition.is_some() || self.maintenance.is_some() || (sealing && !interrupted) {
            // Keep capture-clock bookkeeping on ingress while starting,
            // sealing or maintaining. Storage-dependent settlement resumes
            // after the archive owner completes.
            for window in &mut self.preview_windows {
                window.mark_lost(&session.selection, generation, interrupted, through);
            }
            return;
        }
        let audio_running = session.selection.audio_running.load(Ordering::Acquire);
        let mut closed = Vec::new();
        let mut abandoned = Vec::new();
        let mut requests = Vec::new();
        let store = &self.store;
        let limits = self.limits;
        let queue_slots = queue_limits(&self.settings)
            .into_iter()
            .sum::<usize>()
            .min(1024);
        let active = self.active.as_ref().and_then(|active| {
            active
                .stage
                .archive_allocation()
                .map(|allocation| (allocation.part.incident, &active.stage))
        });
        self.preview_windows.retain_mut(|window| {
            let active_stage = active
                .filter(|(incident, _)| *incident == window.incident)
                .map(|(_, stage)| stage);
            let lost = window.mark_lost(&session.selection, generation, interrupted, through);
            let key = (window.incident, window.session);
            if window.interrupted_at.is_none()
                && let Some(continuation) = &window.continuation
            {
                if !window.closure_queued && now >= window.end {
                    requests.push((
                        key,
                        PreviewRequest::Closure {
                            at: capture_ns(window.end),
                            interrupted: false,
                            audio_running,
                        },
                    ));
                    return true;
                }
                if window.closure_queued {
                    match window.ended.take() {
                        Some(true) => return false,
                        Some(false) => {}
                        None => {
                            requests.push((key, PreviewRequest::Live));
                            return true;
                        }
                    }
                }
                if active_stage.is_some() || continuation.retry.recording_active(&session.selection)
                {
                    return true;
                }
                if let Some(now_ms) = unix_ms(SystemTime::now()) {
                    requests.push((
                        key,
                        PreviewRequest::Successor(Box::new(TailRequest {
                            parent: continuation.retry.parent,
                            id: continuation.id,
                            ingress: ArchiveIngress::of(&session.history),
                            request: ArchiveStageRequest {
                                start: RecordingStart::Successor(window.incident),
                                limits,
                                now_ms,
                                queue_slots,
                            },
                            capture: Arc::clone(&session.selection),
                            generation: window.generation,
                        })),
                    ));
                }
                return true;
            }
            if let Some(tail) = window.detached.as_mut()
                && let Some(parent) = tail.parent
            {
                if !interrupted {
                    requests.push((key, PreviewRequest::ParentStop(parent.allocation.media)));
                    return true;
                }
                // Teardown ends an unresolved tail at the parent's cut.
                window.interrupted_at.get_or_insert(
                    Duration::from_nanos(parent.cut as u64).clamp(window.trigger, window.end),
                );
                abandoned.extend(window.detached.take());
            }
            if let Some(tail) = window.detached.as_mut() {
                let allocation = tail.stage.archive_allocation().expect("archive stager");
                if !tail.marked && !tail.mark_failed && !lost {
                    requests.push((key, PreviewRequest::Mark(allocation.media)));
                    return true;
                }
                if tail.marked {
                    #[cfg(test)]
                    {
                        let on_detach = std::mem::take(&mut tail.exhaust.0);
                        if on_detach
                            || (tail.stage.pressure_cut(i64::MAX) > capture_ns(tail.cut)
                                && std::mem::take(&mut tail.exhaust.1))
                        {
                            tail.stage.exhaust_journal();
                        }
                    }
                    let target = window.interrupted_at.unwrap_or(now).min(window.end);
                    session
                        .history
                        .settle_ingress(now, interrupted, &boundaries);
                    match tail
                        .stage
                        .collect_preview_window(&session.history, target, lost)
                    {
                        Ok(PreviewCollection::Cancelled) => {
                            window
                                .interrupted_at
                                .get_or_insert(tail.cut.clamp(window.trigger, window.end));
                        }
                        Err(_) => {
                            window.interrupted_at.get_or_insert(target);
                        }
                        Ok(PreviewCollection::Full(cut)) if cut < capture_ns(window.end) => {
                            let Some(rollover) = tail.rollover.take() else {
                                requests.push((key, PreviewRequest::Rollover(allocation.media)));
                                return true;
                            };
                            let Ok(rollover) = rollover else {
                                return true;
                            };
                            let parent = ArchiveParent {
                                allocation,
                                cut: rollover.unwrap_or_else(|| tail.rollover_cut.unwrap_or(cut)),
                            };
                            let mut tail = window.detached.take().expect("full preview tail");
                            let history_start = parent.cut.min(cut);
                            boundaries.push(history_start..capture_ns(window.end));
                            window.defer(
                                tail.id,
                                tail.activity,
                                parent,
                                history_start,
                                &session.selection,
                                &self.preview_continuations,
                            );
                            tail.cut = Duration::from_nanos(cut as u64);
                            closed.push(tail);
                            return true;
                        }
                        Ok(PreviewCollection::Pending) if !lost => return true,
                        Ok(PreviewCollection::Complete) if !lost && target < window.end => {
                            return true;
                        }
                        Ok(_) => {}
                    }
                }
            }
            let at = window.interrupted_at.unwrap_or(window.end);
            if window.interrupted_at.is_none()
                && (now < at
                    || active_stage.is_some_and(|stage| !stage.collected_through(capture_ns(at))))
            {
                return true;
            }
            if !window.closure_queued {
                if !interrupted {
                    requests.push((
                        key,
                        PreviewRequest::Closure {
                            at: capture_ns(at),
                            interrupted: window.interrupted_at.is_some(),
                            audio_running,
                        },
                    ));
                    return true;
                }
                if let Ok(mut store) = store.lock() {
                    store.queue_preview_closure(
                        window.incident,
                        window.session,
                        capture_ns(at),
                        window.interrupted_at.is_some(),
                        Some(audio_running),
                    );
                }
            }
            closed.extend(window.detached.take());
            false
        });
        self.preview_continuations
            .lock()
            .expect("preview continuations")
            .retain(|retry| retry.preview.iter().any(|ticket| ticket.strong_count() > 0));
        let epoch = session.epoch;
        for tail in abandoned {
            self.sealing.push((None, tail.stage.abandon_archive()));
        }
        for tail in closed {
            match self.close(tail.stage, tail.cut, epoch, tail.stop, tail.mark_failed) {
                Ok(seal) => self.sealing.push((Some(tail.id), seal)),
                Err(_) => self.failed_seals.push(tail.id),
            }
        }
        if requests.is_empty() {
            return;
        }
        if interrupted {
            let replies = maintain_previews(&self.store, requests);
            self.apply_preview_replies(replies);
            return;
        }
        let store = Arc::clone(&self.store);
        // A batch the owner cannot take is requested again on a later poll.
        self.maintenance = self
            .owner
            .run(move || maintain_previews(&store, requests))
            .ok();
    }

    fn defer_preview_tail(&mut self, active: &Active, cut: Duration) {
        let allocation = active.stage.archive_allocation().expect("archive stager");
        let Some(window) = self.preview_windows.iter_mut().find(|window| {
            window.incident == allocation.part.incident
                && cut < window.end
                && window.interrupted_at.is_none()
        }) else {
            return;
        };
        let session = self.session.as_ref().expect("active ingress");
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        window.defer(
            active.id,
            active.activity,
            parent,
            parent.cut,
            &session.selection,
            &self.preview_continuations,
        );
    }

    /// A superseded successor that became ready for its preview hands the
    /// ready writer to that preview, as the preview path would have opened it.
    /// The archive owner resolves the parent's stop before the tail proceeds.
    fn detach_unaccepted_successor(
        &mut self,
        active: Active,
        continuation: PreviewContinuation,
    ) -> EffectOutcome {
        let parent = continuation.retry.parent;
        let incident = parent.allocation.part.incident;
        let Some(window) = self.preview_windows.iter_mut().find(|window| {
            window.incident == incident
                && window.detached.is_none()
                && window.interrupted_at.is_none()
        }) else {
            self.sealing.push((None, active.stage.abandon_archive()));
            return EffectOutcome::Succeeded;
        };
        window.detached = Some(PreviewTail {
            id: continuation.id,
            stage: active.stage,
            cut: window.end,
            rollover_cut: None,
            stop: None,
            parent: Some(parent),
            marked: false,
            mark_failed: false,
            rollover: None,
            #[cfg(test)]
            exhaust: (false, false),
            activity: continuation.retry.activity,
            boundary: continuation.retry.rollover_boundary,
        });
        EffectOutcome::Succeeded
    }

    fn detach_preview_tail(&mut self, active: Active, cut: Duration) {
        let incident = active
            .stage
            .archive_allocation()
            .expect("archive stager")
            .part
            .incident;
        let window = self
            .preview_windows
            .iter_mut()
            .find(|window| window.incident == incident)
            .expect("preview window for detached stage");
        window.detached = Some(PreviewTail {
            id: active.id,
            stage: active.stage,
            cut,
            rollover_cut: active.rollover.as_ref().map(|plan| capture_ns(plan.cut)),
            stop: active.seal,
            parent: None,
            marked: false,
            mark_failed: false,
            rollover: None,
            #[cfg(test)]
            exhaust: (false, false),
            activity: active.activity,
            boundary: Some(capture_ns(cut)..capture_ns(window.end)),
        });
    }

    fn cap_ns(&self) -> i64 {
        i64::from(self.settings.recording().max_recording_seconds) * 1_000_000_000
    }

    fn close(
        &self,
        stage: PartStager,
        cut: Duration,
        epoch: CaptureEpoch,
        requested_stop: Option<Duration>,
        preview_mark_failed: bool,
    ) -> Result<PendingArchiveSeal, RecordingWriteError> {
        let closed_ms = epoch
            .unix_ms(cut)
            .ok_or(RecordingWriteError::ArchiveWrite)?;
        stage
            .close_archive(
                capture_ns(cut),
                Some(ArchiveClosure {
                    storage: Arc::clone(&self.store),
                    cap_ns: self.cap_ns(),
                    closed_ms,
                    requested_stop: requested_stop.map(capture_ns),
                    preview_mark_failed,
                }),
            )
            .map_err(|error| match error {
                ArchiveStageError::Storage(error) => archive_write_error(error),
                ArchiveStageError::Stage(_) => RecordingWriteError::StagingWrite,
            })
    }

    fn requalify_capture(&mut self, cut: Duration) -> Result<RecorderInput, RecordingWriteError> {
        let active = self.active.take().expect("active recorder");
        if let Some(pending) = &active.rollover {
            pending.cancelled.store(true, Ordering::Release);
        }
        self.continuation.lock().expect("continuation lock").take();
        let epoch = self.session.as_ref().expect("active ingress").epoch;
        let seal = self.close(active.stage, cut, epoch, None, false)?;
        self.sealing.push((Some(active.id), seal));
        self.closed_recording = Some(active.id);
        self.rollover_report = Some(RecorderRollover::Requalify);
        Ok(RecorderInput::Buffered)
    }

    fn roll(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        let session = self.session.as_ref().expect("active ingress");
        let active = self.active.as_mut().expect("active recorder");
        let pending = active.rollover.as_mut().expect("planned rollover");
        let cut = pending.cut;
        let allocation = active.stage.archive_allocation().expect("archive stager");
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        let now_ms = unix_ms(SystemTime::now()).ok_or(RecordingWriteError::ArchiveWrite)?;
        let retry = LiveContinuation {
            parent,
            capture: Arc::downgrade(&session.selection),
            generation: active.generation,
            activity: active.activity,
            rollover_boundary: active.rollover_boundary.clone(),
            preview: None,
        };
        if !retry.active(allocation.media) {
            return if session.selection.active.load(Ordering::Acquire) {
                self.requalify_capture(cut)
            } else {
                Ok(RecorderInput::Buffered)
            };
        }
        if pending.linked.is_none() {
            let retry = retry.clone();
            let cancelled = Arc::clone(&pending.cancelled);
            pending.linked = active
                .stage
                .prepare_rollover(
                    Arc::clone(&self.store),
                    parent,
                    now_ms,
                    self.limits,
                    move || !cancelled.load(Ordering::Acquire) && retry.active(allocation.media),
                )
                .map_err(|_| RecordingWriteError::ArchiveWrite)?;
        }
        let Some(linked) = &pending.linked else {
            return Ok(RecorderInput::Buffered);
        };
        let next = match linked.try_recv() {
            Ok(Ok(next)) => next,
            Ok(Err(MediaError::Pressure)) => None,
            Ok(Err(MediaError::Unavailable)) if !retry.active(allocation.media) => None,
            Ok(Err(MediaError::State(crate::storage::StorageError::Busy))) => {
                pending.linked = None;
                return Ok(RecorderInput::Buffered);
            }
            Ok(Err(error)) => return Err(archive_write_error(error)),
            Err(TryRecvError::Empty) => return Ok(RecorderInput::Buffered),
            Err(TryRecvError::Disconnected) => return Err(RecordingWriteError::ArchiveWrite),
        };
        if !retry.active(allocation.media) {
            return if session.selection.active.load(Ordering::Acquire) {
                self.requalify_capture(cut)
            } else {
                pending.linked = None;
                Ok(RecorderInput::Buffered)
            };
        }
        let request = self.request(RecordingStart::Successor(allocation.part.incident), now_ms);
        let active = self.active.as_ref().expect("active recorder");
        let stage = next
            .filter(|_| retry.active(allocation.media) && !active.interrupted)
            .and_then(|next| {
                let retry = retry.clone();
                PartStager::start_reserved_successor(
                    active.id,
                    ArchiveIngress::of(&session.history),
                    parent.cut,
                    Arc::clone(&self.store),
                    request,
                    next,
                    move || retry.active(allocation.media),
                )
                .ok()
            });
        if stage.is_none() {
            let mut deferred = session.selection.deferred_parent.lock().unwrap();
            if !retry.active(allocation.media) {
                return Ok(RecorderInput::Buffered);
            }
            *deferred = Some(DeferredRollover {
                parent: allocation.media,
                generation: active.generation,
                activity: active.activity,
            });
            *self.continuation.lock().expect("continuation lock") = Some(retry);
            self.rollover_report = Some(RecorderRollover::Capacity {
                parent: allocation,
                cut,
                generation: active.generation,
                activity: active.activity,
            });
        }
        let mut outgoing = self.active.take().expect("outgoing recorder");
        if let Some(stage) = stage {
            self.active = Some(Active {
                stage,
                trigger: cut,
                through: cut,
                floor: cut,
                planner: CutPlanner::default(),
                successor: true,
                seal: outgoing.seal,
                interrupted: outgoing.interrupted,
                preview: None,
                id: outgoing.id,
                written: outgoing.written,
                generation: outgoing.generation,
                activity: outgoing.activity,
                rollover: None,
                rollover_boundary: outgoing.rollover_boundary.take(),
            });
        }
        let epoch = session.epoch;
        if self.active.is_none()
            && self.preview_windows.iter().any(|window| {
                window.incident == allocation.part.incident
                    && cut < window.end
                    && window.interrupted_at.is_none()
            })
        {
            if outgoing.stage.reservation_full() {
                self.defer_preview_tail(&outgoing, cut);
            } else {
                let id = outgoing.id;
                self.detach_preview_tail(outgoing, cut);
                self.closed_recording = Some(id);
                return Ok(RecorderInput::Buffered);
            }
        }
        let seal = self.close(outgoing.stage, cut, epoch, outgoing.seal, false)?;
        self.sealing.push((Some(outgoing.id), seal));
        if self.active.is_none() {
            self.closed_recording = Some(outgoing.id);
        }
        Ok(RecorderInput::Buffered)
    }
}

impl Drop for ArchiveRecorder {
    fn drop(&mut self) {
        self.settle_transition();
        self.settle_preview_windows(true);
        self.apply_preview_maintenance(true);
        for (_, seal) in self.sealing.drain(..) {
            let _ = seal.wait();
        }
        self.owner.stop();
    }
}

impl Recorder for ArchiveRecorder {
    fn wake_on_completion(&mut self, waker: Waker) {
        self.owner.waker = Some(waker);
    }

    fn begin_session(
        &mut self,
        id: SessionId,
        epoch: CaptureEpoch,
        video_wait: Duration,
        selection: Arc<SelectionClock>,
    ) {
        self.settle_transition();
        self.settle_preview_windows(true);
        self.session = Some(Ingress {
            id,
            epoch,
            history: RecordingMonitor::for_ingress(id, &self.settings, video_wait),
            selection,
        });
    }

    fn observe(
        &mut self,
        id: SessionId,
        unit: MediaLease,
    ) -> Result<RecorderInput, RecordingWriteError> {
        if let Some(session) = self.session.as_mut().filter(|session| session.id == id) {
            session
                .history
                .retain_ingress(unit, session.epoch.elapsed());
        }
        Ok(RecorderInput::Buffered)
    }

    fn poll(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        self.settle_preview_windows(false);
        if let Some(progress) = self.final_progress.take() {
            return progress;
        }
        let cap_ns = self.cap_ns();
        let boundaries = self.history_boundaries();
        let Some(session) = &mut self.session else {
            return Ok(RecorderInput::Buffered);
        };
        let now = session.epoch.elapsed();
        let Some(active) = &mut self.active else {
            let mut continuation = self.continuation.lock().expect("continuation lock");
            if continuation
                .as_ref()
                .is_some_and(|retry| !retry.active(retry.parent.allocation.media))
            {
                continuation.take();
            }
            session.history.settle_ingress(now, false, &boundaries);
            return Ok(RecorderInput::Buffered);
        };
        let through = active
            .seal
            .unwrap_or_else(|| session.selection.through().max(active.trigger));
        session.history.settle_ingress(
            if active.interrupted { through } else { now },
            active.interrupted,
            &boundaries,
        );
        if active.stage.archive_intake_cancelled()
            && active.seal.is_none()
            && session.selection.active.load(Ordering::Acquire)
        {
            let at = active.through;
            return self.requalify_capture(at);
        }
        if active.rollover.is_some() && active.seal.is_none() {
            return self.roll();
        }
        let cut = if active.seal.is_none() {
            active.planner.plan(
                &session.history,
                capture_ns(through),
                capture_ns(active.floor),
                active.successor,
                cap_ns,
            )
        } else {
            None
        };
        active.through = active.through.max(through);
        let boundary = cut.map_or(i64::MAX, |cut| capture_ns(cut.at));
        let loss = active
            .stage
            .collect_before(
                &session.history,
                active.through,
                boundary,
                active.seal.is_none(),
            )
            .map_err(|_| RecordingWriteError::StagingWrite)?;
        if loss.is_some_and(|loss| loss.reason == StageLossReason::QueueFull)
            && active.seal.is_none()
        {
            return Ok(RecorderInput::Buffered);
        }
        if active.rollover.is_none()
            && active
                .rollover_boundary
                .as_ref()
                .is_some_and(|window| active.stage.collected_through(window.end))
        {
            active.rollover_boundary = None;
        }
        let pressure_cut = loss
            .filter(|loss| {
                loss.reason == StageLossReason::ReservationFull && active.rollover.is_none()
            })
            .map(|loss| active.stage.pressure_cut(loss.unit.timing.presentation_ns))
            .map(|end| active.planner.safe_end().map_or(end, |safe| safe.min(end)))
            .map(|end| Duration::from_nanos(end as u64))
            .filter(|cut| {
                active.seal.is_none()
                    || (!active.interrupted
                        && active.stage.archive_allocation().is_some_and(|allocation| {
                            self.preview_windows.iter().any(|window| {
                                window.incident == allocation.part.incident
                                    && window.interrupted_at.is_none()
                                    && *cut < window.end
                            })
                        }))
            });
        if let Some(cut) = pressure_cut.or_else(|| cut.map(|cut| cut.at)) {
            // Reserve one boundary interval against time eviction while the
            // queued writer links and the successor takes custody. The
            // existing history byte limit still applies.
            let gop = Duration::from_secs(self.settings.recording().segment_seconds.into());
            let boundary_end = capture_ns(cut + gop);
            let boundary_end = active
                .rollover_boundary
                .as_ref()
                .map_or(boundary_end, |range| boundary_end.max(range.end));
            active.rollover_boundary = Some(capture_ns(cut)..boundary_end);
            active.rollover = Some(PendingRollover {
                cut,
                linked: None,
                cancelled: Arc::new(AtomicBool::new(false)),
            });
            return if active.seal.is_some() {
                Ok(RecorderInput::Buffered)
            } else {
                self.roll()
            };
        }
        if let Some(loss) = loss {
            if active.seal.is_some() && active.rollover.is_some() {
                return Ok(RecorderInput::Buffered);
            }
            return Err(match loss.reason {
                StageLossReason::ReservationFull => RecordingWriteError::StagingFull,
                StageLossReason::Read | StageLossReason::Revoked => {
                    RecordingWriteError::CaptureRead
                }
                StageLossReason::QueueFull | StageLossReason::Write => {
                    RecordingWriteError::StagingWrite
                }
            });
        }
        if active.written {
            return Ok(RecorderInput::Buffered);
        }
        // The writer reports durable source commits without storage access.
        active.written = active.stage.committed_source();
        Ok(if active.written {
            RecorderInput::Written
        } else {
            RecorderInput::Buffered
        })
    }

    fn start(
        &mut self,
        id: RecordingId,
        trigger: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart {
        match self.begin_admission(id, trigger, cancelled) {
            Some(result) => result,
            None => self.wait_start(cancelled),
        }
    }

    fn start_successor(
        &mut self,
        id: RecordingId,
        _: Duration,
        allocation: RecordingAllocation,
        cut: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart {
        match self.begin_successor_admission(id, allocation, cut, cancelled) {
            Some(result) => result,
            None => self.wait_start(cancelled),
        }
    }

    fn begin_start(
        &mut self,
        id: RecordingId,
        trigger: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        self.begin_admission(id, trigger, cancelled)
    }

    fn begin_successor(
        &mut self,
        id: RecordingId,
        _: Duration,
        allocation: RecordingAllocation,
        cut: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        self.begin_successor_admission(id, allocation, cut, cancelled)
    }

    fn poll_start(&mut self, cancelled: bool) -> StartProgress {
        self.advance_admission(cancelled)
    }

    fn confirm_start(&mut self) {
        if self.transition.is_some() {
            self.confirm_admission();
        } else if let Some(active) = &mut self.active {
            // The coordinator accepted the successor and its preview tail.
            active.preview = None;
        }
    }

    fn take_rollover(&mut self) -> Option<RecorderRollover> {
        self.rollover_report.take()
    }

    fn capacity_available(&mut self, session: SessionId) -> bool {
        if self
            .session
            .as_ref()
            .is_none_or(|ingress| ingress.id != session)
        {
            return false;
        }
        let parent = self
            .continuation
            .lock()
            .expect("continuation lock")
            .as_ref()
            .filter(|retry| retry.active(retry.parent.allocation.media))
            .map(|retry| retry.parent);
        let Some(parent) = parent else {
            self.capacity = None;
            return true;
        };
        // The storage check runs on the archive owner. A later retry consumes
        // its result while the same parent remains eligible.
        if let Some((_, task)) = &mut self.capacity {
            if !task.finished() {
                return false;
            }
            let (checked, task) = self.capacity.take().expect("capacity check");
            if checked == parent {
                return task.join();
            }
        }
        let store = Arc::clone(&self.store);
        if let Ok(task) = self.owner.run(move || {
            let producer = MediaProducer::new(&store);
            continuation_disposed(&producer, parent.allocation.media)
                || producer.rollover_admission(parent).ok().flatten().is_some()
        }) {
            self.capacity = Some((parent, task));
        }
        false
    }

    fn prepare_seal(&mut self, through: Duration, interrupted: bool) {
        if let Some(active) = &mut self.active {
            active.seal = Some(through.max(active.trigger));
            active.interrupted = interrupted;
            if let Some(pending) = &active.rollover {
                pending.cancelled.store(true, Ordering::Release);
            }
        }
    }

    fn seal_ready(&self) -> bool {
        self.active.as_ref().is_none_or(|active| {
            active.seal.is_some()
                && (active.rollover.is_some() || active.interrupted || active.stage.ready_to_seal())
        })
    }

    fn finalize(&mut self, id: RecordingId) -> EffectOutcome {
        if let Some(outcome) = self.begin_finalize(id) {
            return outcome;
        }
        loop {
            if let Some(outcome) = self.poll_finalize(false) {
                return outcome;
            }
            thread::sleep(POLL);
        }
    }

    fn begin_finalize(&mut self, id: RecordingId) -> Option<EffectOutcome> {
        if self.active.as_ref().is_none_or(|active| active.id != id) {
            return Some(if self.closed_recording == Some(id) {
                EffectOutcome::Succeeded
            } else {
                EffectOutcome::Failed
            });
        }
        let active = self.active.take().expect("matching recording");
        let through = active.rollover.as_ref().map_or_else(
            || active.seal.expect("seal prepared by worker"),
            |pending| pending.cut,
        );
        let closure = self.interrupt_preview(&active, through);
        // The staging worker can still be opening the successor or draining
        // a link. The archive owner persists the stop or fences replay, and
        // queues an interrupted preview closure, before the writer is
        // released. Ingress keeps draining meanwhile.
        let stopping = Arc::new(AtomicBool::new(false));
        let task = active.seal.map(|stop| {
            let store = Arc::clone(&self.store);
            let media = active.media();
            let stopping = Arc::clone(&stopping);
            self.owner.run(move || {
                let persisted = persist_stop(&store, media, stop, &stopping);
                let closure_queued = closure.is_some_and(|closure| {
                    store.lock().is_ok_and(|mut store| {
                        store.queue_preview_closure(
                            closure.incident,
                            closure.session,
                            closure.at,
                            true,
                            Some(closure.audio_running),
                        );
                        true
                    })
                });
                StopOutcome {
                    persisted,
                    closure_queued,
                }
            })
        });
        let task = match task.transpose() {
            Ok(task) => task,
            // The old writer still persists its requested stop in the seal
            // closure before it releases custody.
            Err(_) => {
                return Some(self.complete_finalize(
                    id,
                    active,
                    through,
                    StopOutcome {
                        persisted: Err(RecordingWriteError::ArchiveWrite),
                        closure_queued: false,
                    },
                ));
            }
        };
        self.transition = Some(ArchiveTransition::Stop(PendingStop {
            id,
            active: Box::new(active),
            through,
            stopping,
            task,
        }));
        None
    }

    fn take_final_progress(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        self.final_progress
            .take()
            .unwrap_or(Ok(RecorderInput::Buffered))
    }

    fn poll_finalize(&mut self, stopping: bool) -> Option<EffectOutcome> {
        let Some(ArchiveTransition::Stop(stop)) = &mut self.transition else {
            return Some(EffectOutcome::Failed);
        };
        if stopping {
            stop.stopping.store(true, Ordering::Release);
        }
        if stop.task.as_mut().is_some_and(|task| !task.finished()) {
            return None;
        }
        let Some(ArchiveTransition::Stop(stop)) = self.transition.take() else {
            unreachable!("pending stop");
        };
        let outcome = stop.task.map_or(STOP_UNCHANGED, ArchiveTask::join);
        Some(self.complete_finalize(stop.id, *stop.active, stop.through, outcome))
    }

    fn discard(&mut self, id: RecordingId) -> EffectOutcome {
        if let Some(ArchiveTransition::Admission(admission)) = &mut self.transition
            && admission.id == id
        {
            // Release any gate now. The attempt retires with its custody
            // when the archive owner completes.
            admission.abort.store(true, Ordering::Release);
            if let AdmissionKind::Successor { confirm, .. } = &mut admission.kind {
                confirm.take();
            }
            return EffectOutcome::Succeeded;
        }
        let Some(mut active) = self.active.take().filter(|active| active.id == id) else {
            return EffectOutcome::Failed;
        };
        if active.successor {
            if let Some(continuation) = active.preview.take() {
                return self.detach_unaccepted_successor(active, continuation);
            }
            self.sealing.push((None, active.stage.abandon_archive()));
            return EffectOutcome::Succeeded;
        }
        let incident = active
            .stage
            .archive_allocation()
            .expect("archive stager")
            .part
            .incident;
        let audio_running = self
            .session
            .as_ref()
            .is_some_and(|session| session.selection.audio_running.load(Ordering::Acquire));
        // This superseded start retires on the archive owner below. Queue
        // its interrupted closure first, as settlement did before.
        let closure = self
            .preview_windows
            .iter_mut()
            .find(|window| window.incident == incident)
            .and_then(|window| {
                window.interrupted_at = Some(window.trigger);
                (!std::mem::replace(&mut window.closure_queued, true)).then(|| PreviewClosure {
                    incident,
                    session: window.session,
                    at: capture_ns(window.trigger),
                    audio_running,
                })
            });
        self.settle_preview_windows(false);
        let media = active.media();
        let Active { stage, .. } = active;
        let store = Arc::clone(&self.store);
        let admitting = Arc::clone(&self.admitting);
        let task = self.owner.run(move || {
            // A superseded admission has no accepted recording. Fence the
            // publisher until the writer closes and retirement is registered.
            admitting.store(true, Ordering::Release);
            if let Some(closure) = closure
                && let Ok(mut store) = store.lock()
            {
                store.queue_preview_closure(
                    closure.incident,
                    closure.session,
                    closure.at,
                    true,
                    Some(closure.audio_running),
                );
            }
            drop(stage);
            let _ = MediaProducer::new(&store).retire(media);
            admitting.store(false, Ordering::Release);
        });
        match task {
            Ok(task) => {
                self.retiring = Some(task);
                EffectOutcome::Succeeded
            }
            Err(_) => EffectOutcome::Failed,
        }
    }

    fn take_seal_settlement(&mut self) -> Option<(RecordingId, bool, EffectOutcome)> {
        if let Some(id) = self.failed_seals.pop() {
            return Some((id, false, EffectOutcome::Failed));
        }
        while let Some(index) = self.sealing.iter().position(|(_, seal)| seal.finished()) {
            let (id, seal) = self.sealing.swap_remove(index);
            let committed = seal.committed();
            let outcome = if seal.wait().is_ok() {
                EffectOutcome::Succeeded
            } else {
                EffectOutcome::Failed
            };
            if let Some(id) = id {
                return Some((id, committed, outcome));
            }
        }
        None
    }

    fn release(&mut self, id: SessionId) {
        if self
            .session
            .as_ref()
            .is_some_and(|session| session.id == id)
        {
            // The worker settles transitions before release. Keep teardown
            // ordered if one remains.
            self.settle_transition();
            self.settle_preview_windows(true);
            if let Some(retiring) = self.retiring.take() {
                retiring.join();
            }
            if let Some(active) = self.active.take() {
                self.sealing.push((None, active.stage.abandon_archive()));
            }
            self.capacity = None;
            self.rollover_report = None;
            self.closed_recording = None;
            self.continuation.lock().expect("continuation lock").take();
            self.session = None;
        }
    }
}

#[derive(Default)]
struct DeliveryCount {
    cursor: Option<(i64, i64)>,
    total: u32,
    cached: Option<u32>,
}

pub(super) struct ArchivePublisher {
    continuation: Arc<Mutex<Option<LiveContinuation>>>,
    preview_continuations: Arc<Mutex<Vec<LiveContinuation>>>,
    settings: Arc<Settings>,
    store: Arc<Mutex<MediaStorage>>,
    admitting: Arc<AtomicBool>,
    after: Option<MediaId>,
    before: Option<(IncidentId, Option<EventPartId>)>,
    snapshot_io_error: bool,
    delivery_count: DeliveryCount,
    ready: Option<ReadyEvent>,
    coverage: Option<crate::recording::ArchiveCoverage>,
    replay: RolloverReplay,
    resume_replay: bool,
}

impl ArchivePublisher {
    #[cfg(test)]
    pub(super) fn take_coverage(&mut self) -> Option<crate::recording::ArchiveCoverage> {
        self.coverage.take()
    }

    fn event_media(
        &self,
        event: IncidentId,
        revision: Option<u64>,
    ) -> Result<Vec<ReadyMedia>, MediaError> {
        self.store
            .lock()
            .map_err(|_| crate::storage::StorageError::Busy)?
            .event_ready_media(event, revision)
    }

    fn publish_one(&mut self, shutdown: &AtomicBool) -> Result<PublicationProgress, MediaError> {
        let resuming = std::mem::take(&mut self.resume_replay);
        self.resume_replay = !resuming && self.replay.pending_scan;
        let page = {
            let store = self
                .store
                .lock()
                .map_err(|_| crate::storage::StorageError::Busy)?;
            if self.admitting.load(Ordering::Acquire)
                || shutdown.load(Ordering::Acquire)
                || store
                    .startup_admission()
                    .is_some_and(|admission| !admission.complete())
            {
                return Ok(PublicationProgress::Idle);
            }
            let start = if resuming {
                self.replay.id.and_then(MediaId::previous)
            } else {
                self.after
            };
            match store.handoff_work_after(start) {
                Err(MediaError::State(crate::storage::StorageError::Busy)) => {
                    return Ok(PublicationProgress::Idle);
                }
                page => page?,
            }
        };
        if resuming
            && page
                .first()
                .is_none_or(|(id, _)| Some(*id) != self.replay.id)
        {
            self.replay = RolloverReplay::default();
        }
        if page.is_empty() {
            self.after = None;
            return Ok(PublicationProgress::Idle);
        }
        for (id, transition) in page {
            if !resuming {
                self.after = Some(id);
            }
            let Some(transition) = transition else {
                continue;
            };
            if shutdown.load(Ordering::Acquire) {
                break;
            }
            let now = unix_ms(SystemTime::now()).ok_or(MediaError::Unavailable)?;
            let producer = MediaProducer::new(&self.store);
            if transition == RecoveryTransition::Retirement {
                producer.retire_at(id, now)?;
                return Ok(PublicationProgress::Accepted);
            }
            let preview_parent = || {
                self.preview_continuations
                    .lock()
                    .expect("preview continuations")
                    .iter()
                    .find(|retry| retry.active(id))
                    .map(|retry| retry.parent)
            };
            let live_retry = || {
                preview_parent().is_some()
                    || self
                        .continuation
                        .lock()
                        .expect("continuation lock")
                        .as_ref()
                        .is_some_and(|continuation| continuation.active(id))
            };
            if let Some(parent) = preview_parent()
                && producer.rollover(id)?.is_none()
            {
                let progress = prepare_preview_rollover_turn(
                    &producer,
                    parent,
                    &|| shutdown.load(Ordering::Acquire) || preview_parent() != Some(parent),
                    &mut self.replay,
                )?;
                match progress {
                    HandoffProgress::More => {
                        self.resume_replay = !resuming;
                        return Ok(PublicationProgress::Accepted);
                    }
                    HandoffProgress::WaitingForSuccessor => continue,
                    _ => {}
                }
            }
            match publish_rollover_turn(
                &producer,
                id,
                recording_limits(&self.settings),
                now,
                live_retry,
                &|| shutdown.load(Ordering::Acquire),
                &mut self.replay,
            ) {
                Ok(HandoffProgress::Advanced) => return Ok(PublicationProgress::Accepted),
                Ok(HandoffProgress::NoPrefix(gaps)) => {
                    self.coverage = Some(gaps);
                    return Ok(PublicationProgress::Accepted);
                }
                Ok(HandoffProgress::More) => {
                    self.resume_replay = !resuming;
                    return Ok(PublicationProgress::Accepted);
                }
                Err(_) if self.replay.pending_scan => {
                    self.resume_replay = !resuming;
                    return Ok(PublicationProgress::Accepted);
                }
                Err(ArchivePublicationError::Storage(MediaError::Pressure)) => {
                    producer.report_writer_replay_pressure(id)?;
                    return Ok(PublicationProgress::Idle);
                }
                Ok(HandoffProgress::WaitingForSuccessor)
                | Err(ArchivePublicationError::Storage(MediaError::State(
                    crate::storage::StorageError::Busy,
                ))) => return Ok(PublicationProgress::Idle),
                Ok(HandoffProgress::PublishOriginal) => {}
                Err(_) => return Ok(PublicationProgress::Retry),
            }
            return Ok(
                match publish_archive_service_turn(
                    &producer,
                    id,
                    &self.settings,
                    now,
                    &mut self.replay,
                    shutdown,
                ) {
                    Err(_) if self.replay.pending_scan => {
                        self.resume_replay = !resuming;
                        PublicationProgress::Accepted
                    }
                    Ok(ArchiveServicePublication::Accepted {
                        ready: true, gaps, ..
                    }) => {
                        if live_retry() {
                            // Installing this predecessor can free the only
                            // writer slot. Revisit it on the next publisher
                            // turn instead of waiting for the page to wrap.
                            self.after = id.previous();
                        }
                        self.coverage = gaps;
                        self.before = None;
                        self.snapshot_io_error = false;
                        let incident = self
                            .store
                            .lock()
                            .map_err(|_| crate::storage::StorageError::Busy)?
                            .handoff_incident(id)?;
                        self.ready = incident.map(|incident| ReadyEvent {
                            incident,
                            kind: EventMediaKind::Recording,
                        });
                        PublicationProgress::Accepted
                    }
                    Ok(ArchiveServicePublication::NoPrefix { gaps }) => {
                        self.coverage = Some(gaps);
                        PublicationProgress::Accepted
                    }
                    Ok(
                        ArchiveServicePublication::NoPlayablePrefix
                        | ArchiveServicePublication::Deferred,
                    ) => PublicationProgress::Accepted,
                    Err(ArchivePublicationError::Storage(MediaError::Pressure)) => {
                        producer.report_writer_replay_pressure(id)?;
                        PublicationProgress::Retry
                    }
                    Ok(ArchiveServicePublication::Accepted { ready: false, .. }) | Err(_) => {
                        PublicationProgress::Retry
                    }
                },
            );
        }
        Ok(PublicationProgress::Idle)
    }
}

impl Publication for ArchivePublisher {
    fn publish_next(&mut self, shutdown: &AtomicBool) -> PublicationProgress {
        self.publish_one(shutdown)
            .unwrap_or(PublicationProgress::Retry)
    }

    fn status(&mut self, shutdown: &AtomicBool) -> PublicationStatus {
        if shutdown.load(Ordering::Acquire) {
            return PublicationStatus::default();
        }
        let count = &mut self.delivery_count;
        let (after, upper) = count
            .cursor
            .map_or((0, None), |(after, upper)| (after, Some(upper)));
        if let Some(page) = self
            .store
            .lock()
            .ok()
            .and_then(|store| store.pending_delivery_page(after, upper).ok())
        {
            count.total = count.total.saturating_add(page.count);
            count.cursor = page.next;
            if count.cursor.is_none() {
                count.cached = Some(std::mem::take(&mut count.total));
            }
        }
        PublicationStatus {
            archive_free_bytes: MediaProducer::new(&self.store).archive_free_bytes().ok(),
            pending_deliveries: count.cached,
        }
    }

    fn last_ready_event(&mut self, shutdown: &AtomicBool) -> Option<Option<Incident>> {
        let page = self
            .store
            .lock()
            .ok()?
            .ready_snapshot_page(self.before)
            .ok()?;
        self.before = page.next;
        if page.next.is_none() {
            return if std::mem::take(&mut self.snapshot_io_error) {
                None
            } else {
                Some(None)
            };
        }
        for media in page.media {
            if shutdown.load(Ordering::Acquire) {
                break;
            }
            match media.open() {
                Ok(Some(_)) => {
                    self.before = None;
                    self.snapshot_io_error = false;
                    return Some(Some(media.incident));
                }
                Ok(None) => {}
                Err(_) => self.snapshot_io_error = true,
            }
        }
        None
    }

    fn take_ready_event(&mut self, _: &AtomicBool) -> Option<ReadyEvent> {
        self.ready.take()
    }

    fn automatic_availability(&self, mut availability: EventAvailability) -> EventAvailability {
        if let Some(recording) = &mut availability.recording {
            recording.revision = None;
        }
        availability
    }

    fn event_availability(
        &mut self,
        event: IncidentId,
        shutdown: &AtomicBool,
    ) -> EventAvailability {
        let mut availability = EventAvailability::default();
        for media in self.event_media(event, None).unwrap_or_default() {
            if shutdown.load(Ordering::Acquire) {
                break;
            }
            let revision = media
                .open()
                .is_ok_and(|file| file.is_some())
                .then_some(media.revision());
            if media.preview {
                availability.preview_revision = revision;
            } else if availability.recording.is_none()
                && let Some(total_duration) = media.duration
            {
                availability.recording = Some(FinalizedRecording {
                    total_duration,
                    revision,
                });
            }
        }
        availability
    }

    fn open_event_reader(
        &mut self,
        requested: EventMedia,
        shutdown: &AtomicBool,
    ) -> io::Result<Option<EventReader>> {
        MediaProducer::new(&self.store)
            .open_event_playback(
                requested.event,
                requested.revision,
                requested.kind == EventMediaKind::Preview,
                shutdown,
            )
            .map_err(|error| match error {
                MediaError::State(crate::storage::StorageError::Busy) => {
                    io::Error::new(io::ErrorKind::WouldBlock, error)
                }
                _ => io::Error::other(error),
            })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::mpsc::{self, Receiver},
        time::Instant,
    };

    use super::*;
    use crate::{
        orchestrator::{DesiredState, MediaCompletion, MediaEffect, Orchestrator},
        service::{
            RecordingAttempt, Trigger, flush_preview_closures,
            tests::Fixture,
            workers::{self, RecordOperation, RecordReport},
        },
    };

    const WAIT: Duration = Duration::from_secs(5);

    fn sec(seconds: u64) -> Duration {
        Duration::from_secs(seconds)
    }

    #[track_caller]
    fn eventually<T>(mut inspect: impl FnMut() -> Option<T>) -> T {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(result) = inspect() {
                return result;
            }
            assert!(Instant::now() < deadline, "timed out waiting for recorder");
            thread::sleep(POLL);
        }
    }

    /// A storage stall that reports entry and holds until opened.
    fn gate() -> (impl FnOnce() + Send + 'static, Receiver<()>, Sender<()>) {
        let (entered, held) = mpsc::channel();
        let (open, opened) = mpsc::channel();
        let stall = move || {
            entered.send(()).unwrap();
            opened.recv_timeout(WAIT).unwrap();
        };
        (stall, held, open)
    }

    /// Hold shared storage on another thread while `work` runs, and require
    /// that the work finishes without it.
    fn without_storage<T: Send>(store: &Mutex<MediaStorage>, work: impl FnOnce() -> T + Send) -> T {
        let (locked, held) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        thread::scope(|scope| {
            let holder = scope.spawn(move || {
                let _storage = store.lock().unwrap();
                locked.send(()).unwrap();
                let _ = released.recv_timeout(WAIT);
            });
            held.recv_timeout(WAIT).unwrap();
            let (done, finished) = mpsc::channel();
            let worker = scope.spawn(move || {
                let result = work();
                done.send(()).unwrap();
                result
            });
            let progressed = finished.recv_timeout(WAIT);
            release.send(()).unwrap();
            holder.join().unwrap();
            progressed.expect("progressed while storage was held");
            worker.join().unwrap()
        })
    }

    // Fields drop in order: the recorder joins its writers before the
    // fixture removes their directory.
    struct Harness {
        recorder: ArchiveRecorder,
        store: Arc<Mutex<MediaStorage>>,
        session: SessionId,
        id: RecordingId,
        selection: Arc<SelectionClock>,
        fixture: Fixture,
    }

    fn harness(live_preview: bool, now: Duration) -> Harness {
        let fixture = Fixture::new();
        let settings = Arc::new(fixture.archive_settings_with_bounds(false, 5, 2));
        let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
        let (mut recorder, _) = ports(Arc::clone(&settings), Arc::clone(&store), live_preview);
        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, &[])
        else {
            panic!("expected acquisition");
        };
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(id)) = core.start_recording() else {
            panic!("expected recording");
        };
        let selection = Arc::new(SelectionClock::default());
        selection.generation.store(1, Ordering::Release);
        selection.active.store(true, Ordering::Release);
        selection.advance(now);
        recorder.begin_session(
            session,
            CaptureEpoch::sample(now),
            Duration::ZERO,
            Arc::clone(&selection),
        );
        Harness {
            recorder,
            store,
            session,
            id,
            selection,
            fixture,
        }
    }

    impl Harness {
        /// Feed distinct leases through ingress and its progress polling.
        fn ingress(&mut self, times: &[Duration]) -> Vec<u64> {
            times
                .iter()
                .map(|&at| {
                    let lease = MediaLease::history_fixture(at);
                    let ordinal = lease.session_ordinal();
                    self.recorder.observe(self.session, lease).unwrap();
                    self.recorder.poll().unwrap();
                    ordinal
                })
                .collect()
        }

        fn retained(&self) -> Vec<u64> {
            let history = &self.recorder.session.as_ref().unwrap().history;
            history.units().map(MediaLease::session_ordinal).collect()
        }

        fn settled_start(&mut self, cancelled: bool) -> RecorderStart {
            eventually(|| match self.recorder.poll_start(cancelled) {
                StartProgress::Settled(result) => Some(result),
                _ => None,
            })
        }

        fn drain_seals(&mut self) {
            eventually(|| {
                while self.recorder.take_seal_settlement().is_some() {}
                self.recorder.sealing.is_empty().then_some(())
            });
        }
    }

    #[derive(Clone, Copy)]
    enum Blocked {
        Reservation,
        WriterOpen,
        JournalSync,
    }

    #[test]
    fn ingress_reaches_history_while_reservation_blocks() {
        check_blocked_admission(Blocked::Reservation);
    }

    #[test]
    fn ingress_reaches_history_while_writer_open_blocks() {
        check_blocked_admission(Blocked::WriterOpen);
    }

    #[test]
    fn ingress_reaches_history_while_initial_journal_sync_blocks() {
        check_blocked_admission(Blocked::JournalSync);
    }

    fn check_blocked_admission(blocked: Blocked) {
        let mut harness = harness(false, sec(6));
        let (stall, entered, open) = gate();
        {
            let mut store = harness.store.lock().unwrap();
            match blocked {
                Blocked::Reservation => store.stall_next_recording_admission(stall),
                Blocked::WriterOpen => store.stall_next_handoff_open(stall),
                Blocked::JournalSync => store.stall_next_journal_sync(stall),
            }
        }
        let mut expected = harness.ingress(&[sec(5)]);
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness.recorder.begin_start(harness.id, sec(6), &cancelled),
            None
        );
        entered.recv_timeout(WAIT).unwrap();

        expected.extend(harness.ingress(&[sec(6), sec(7), sec(8)]));
        assert_eq!(harness.recorder.poll_start(false), StartProgress::Pending);
        assert!(harness.recorder.active.is_none());
        assert_eq!(harness.retained(), expected);

        open.send(()).unwrap();
        assert_eq!(harness.settled_start(false), RecorderStart::Started);
        // The owner initialized storage before settling. The writer thread
        // publishes its readiness flag independently.
        let active = harness.recorder.active.as_ref().unwrap();
        eventually(|| (active.stage.archive_ready() == Some(true)).then_some(()));
        assert_eq!(harness.retained(), expected);
    }

    #[test]
    fn durable_stop_keeps_ingress_and_due_preview_maintenance_off_storage() {
        let trigger = sec(1);
        let quiet = sec(2);
        let end = trigger + Duration::from_secs(crate::config::PREVIEW_SECONDS.into());
        let mut harness = harness(true, end + sec(4));
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness.recorder.start(harness.id, trigger, &cancelled),
            RecorderStart::Started
        );
        harness.recorder.prepare_seal(quiet, false);
        let (stall, entered, open) = gate();
        harness
            .store
            .lock()
            .unwrap()
            .stall_next_recording_stop(stall);
        assert_eq!(harness.recorder.begin_finalize(harness.id), None);
        entered.recv_timeout(WAIT).unwrap();

        // The stop holds the shared storage lock. Ingress, progress polling
        // and the due preview window must not wait for it.
        let (done, ingress) = mpsc::channel();
        let expected = thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let expected = harness.ingress(&[end + sec(3), end + sec(4)]);
                let pending = harness.recorder.poll_finalize(false);
                done.send(()).unwrap();
                (expected, pending)
            });
            let held = ingress.recv_timeout(WAIT);
            open.send(()).unwrap();
            held.expect("ingress progressed while the durable stop held storage");
            let (expected, pending) = worker.join().unwrap();
            assert_eq!(pending, None);
            expected
        });
        assert_eq!(harness.retained(), expected);

        let outcome = eventually(|| harness.recorder.poll_finalize(false));
        assert_eq!(outcome, EffectOutcome::Succeeded);
        let db = harness.fixture.connect();
        let stop: i64 = db
            .query_row("SELECT recording_stop_ns FROM media", [], |row| row.get(0))
            .unwrap();
        assert_eq!(stop, capture_ns(quiet));

        // Deferred preview maintenance resumes on owner progress and keeps
        // the capture-clock deadline. The seal settles exactly once.
        let (sealed, _, outcome) = eventually(|| {
            harness.recorder.poll().unwrap();
            harness.recorder.take_seal_settlement()
        });
        assert_eq!((sealed, outcome), (harness.id, EffectOutcome::Succeeded));
        harness.drain_seals();
        assert!(harness.recorder.take_seal_settlement().is_none());
        flush_preview_closures(&harness.store).unwrap();
        let (closed, interrupted): (i64, bool) = db
            .query_row(
                "SELECT closed_ns, interrupted FROM owned_preview_requests",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((closed, interrupted), (capture_ns(end), false));
    }

    struct Successor {
        allocation: RecordingAllocation,
        cut: Duration,
    }

    /// Defer a live preview tail whose successor retry needs confirmation.
    fn deferred_successor(harness: &mut Harness) -> Successor {
        let recorder = &mut harness.recorder;
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            recorder.start(harness.id, sec(1), &cancelled),
            RecorderStart::Started
        );
        let outgoing = recorder.active.take().unwrap();
        let allocation = outgoing.stage.archive_allocation().unwrap();
        let cut = sec(2);
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        let producer = MediaProducer::new(&harness.store);
        recorder.defer_preview_tail(&outgoing, cut);
        recorder
            .close(
                outgoing.stage,
                cut,
                recorder.session.as_ref().unwrap().epoch,
                None,
                false,
            )
            .unwrap()
            .wait()
            .unwrap();
        producer.prepare_rollover(parent).unwrap();
        producer
            .reserve_rollover(parent, recorder.limits, unix_ms(SystemTime::now()).unwrap())
            .unwrap();
        producer
            .rollover_outcome(allocation.media, parent.cut, true)
            .unwrap();
        *recorder.continuation.lock().unwrap() = Some(LiveContinuation {
            parent,
            capture: Arc::downgrade(&harness.selection),
            generation: 1,
            activity: 0,
            rollover_boundary: Some(capture_ns(cut)..capture_ns(sec(3))),
            preview: None,
        });
        Successor { allocation, cut }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Retirement {
        Confirmed,
        DiscardAfterReady,
        DiscardBeforeConfirmation,
        CancelBeforeConfirmation,
        CancelDuringInitialization,
    }

    #[test]
    fn preview_successor_reports_success_only_after_confirmed_initialization() {
        check_gated_successor(Retirement::Confirmed);
    }

    #[test]
    fn superseded_ready_preview_successor_returns_its_tail_to_the_preview() {
        check_gated_successor(Retirement::DiscardAfterReady);
    }

    #[test]
    fn superseded_preview_successor_releases_its_gate_before_initialization() {
        check_gated_successor(Retirement::DiscardBeforeConfirmation);
    }

    #[test]
    fn cancelled_preview_successor_retires_before_confirmation() {
        check_gated_successor(Retirement::CancelBeforeConfirmation);
    }

    #[test]
    fn cancelled_preview_successor_retires_during_initialization() {
        check_gated_successor(Retirement::CancelDuringInitialization);
    }

    fn check_gated_successor(retirement: Retirement) {
        let mut harness = harness(true, sec(4));
        let Successor { allocation, cut } = deferred_successor(&mut harness);
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        let admission = MediaProducer::new(&harness.store)
            .rollover_admission(parent)
            .unwrap();
        assert!(admission.is_some());
        let (stall, initializing, open) = gate();
        harness
            .store
            .lock()
            .unwrap()
            .stall_next_successor_init(stall);
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness
                .recorder
                .begin_successor(harness.id, sec(1), allocation, cut, &cancelled),
            None
        );
        let progress = eventually(|| match harness.recorder.poll_start(false) {
            StartProgress::Pending => None,
            progress => Some(progress),
        });
        assert_eq!(progress, StartProgress::AwaitingConfirmation);
        let expected = harness.ingress(&[sec(3), sec(4)]);
        assert!(harness.retained().ends_with(&expected));
        assert!(initializing.try_recv().is_err());

        match retirement {
            Retirement::DiscardBeforeConfirmation => {
                assert_eq!(
                    harness.recorder.discard(harness.id),
                    EffectOutcome::Succeeded
                );
                assert_eq!(harness.settled_start(false), RecorderStart::Cancelled);
            }
            Retirement::CancelBeforeConfirmation => {
                assert_eq!(harness.settled_start(true), RecorderStart::Cancelled);
            }
            Retirement::Confirmed
            | Retirement::DiscardAfterReady
            | Retirement::CancelDuringInitialization => {
                harness.recorder.confirm_start();
                initializing.recv_timeout(WAIT).unwrap();
                assert_eq!(harness.recorder.poll_start(false), StartProgress::Pending);
                assert!(harness.recorder.active.is_none());
                if retirement != Retirement::CancelDuringInitialization {
                    open.send(()).unwrap();
                    assert_eq!(harness.settled_start(false), RecorderStart::Started);
                    let active = harness.recorder.active.as_ref().unwrap();
                    assert_eq!(active.stage.archive_ready(), Some(true));
                    assert!(harness.retained().ends_with(&expected));
                    if retirement == Retirement::Confirmed {
                        // Acceptance transfers the preview tail for good.
                        harness.recorder.confirm_start();
                        assert!(harness.recorder.active.as_ref().unwrap().preview.is_none());
                        assert!(harness.recorder.preview_windows[0].continuation.is_none());
                        return;
                    }
                    // The coordinator supersedes the retry before accepting it.
                    // The ready writer becomes the preview's tail without
                    // ingress waiting on storage for the parent's stop.
                    let store = Arc::clone(&harness.store);
                    let (discarded, expected) = without_storage(&store, || {
                        let discarded = harness.recorder.discard(harness.id);
                        let mut expected = expected;
                        expected.extend(harness.ingress(&[sec(4) + POLL, sec(4) + 2 * POLL]));
                        (discarded, expected)
                    });
                    assert_eq!(discarded, EffectOutcome::Succeeded);
                    assert!(harness.recorder.active.is_none());
                    assert!(harness.recorder.sealing.is_empty());
                    assert!(harness.retained().ends_with(&expected));
                    let stop = eventually(|| {
                        harness.recorder.poll().unwrap();
                        let tail = harness.recorder.preview_windows[0].detached.as_ref()?;
                        tail.parent.is_none().then_some(tail.stop)
                    });
                    assert_eq!(stop, Some(cut));
                    let window = &harness.recorder.preview_windows[0];
                    assert!(window.interrupted_at.is_none() && !window.closure_queued);
                    let tail = window.detached.as_ref().expect("preview tail");
                    assert_eq!(
                        tail.stage.archive_allocation(),
                        admission.map(|(next, _)| next)
                    );
                    assert!(harness.recorder.sealing.is_empty());
                    assert!(harness.retained().ends_with(&expected));
                    return;
                }
                // Cancellation settles without waiting for initialization.
                assert_eq!(
                    harness.recorder.poll_start(true),
                    StartProgress::Settled(RecorderStart::Cancelled)
                );
            }
        }
        assert!(harness.recorder.transition.is_none());
        assert!(harness.recorder.active.is_none());
        let _ = open.send(());
        harness.drain_seals();
        // The retired attempt returns the successor reservation to replay.
        assert_eq!(
            MediaProducer::new(&harness.store)
                .rollover_admission(parent)
                .unwrap(),
            admission
        );
        // The preview keeps custody of its tail and resumes collecting it
        // from the same successor once the recording no longer needs it.
        let window = &harness.recorder.preview_windows[0];
        assert!(window.continuation.is_some());
        assert!(window.interrupted_at.is_none() && !window.closure_queued);
        harness.selection.active.store(false, Ordering::Release);
        let tail = eventually(|| {
            harness.recorder.poll().unwrap();
            let window = &harness.recorder.preview_windows[0];
            window
                .detached
                .as_ref()
                .and_then(|tail| tail.stage.archive_allocation())
        });
        assert_eq!(Some(tail), admission.map(|(next, _)| next));
        assert!(harness.retained().ends_with(&expected));
    }

    #[test]
    fn rollover_successor_starts_while_storage_is_held_after_the_link() {
        let mut harness = harness(false, sec(3));
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness.recorder.start(harness.id, sec(1), &cancelled),
            RecorderStart::Started
        );
        let cut = sec(2);
        let active = harness.recorder.active.as_mut().unwrap();
        let parent = active.media();
        active.rollover = Some(PendingRollover {
            cut,
            linked: None,
            cancelled: Arc::new(AtomicBool::new(false)),
        });
        let mut expected = harness.ingress(&[sec(3)]);
        // The outgoing writer reserved the successor and its writer slot.
        let producer = MediaProducer::new(&harness.store);
        let successor = eventually(|| {
            let successor = producer.rollover(parent).unwrap()?.successor?;
            harness
                .store
                .lock()
                .unwrap()
                .writer_held(successor)
                .then_some(successor)
        });
        let store = Arc::clone(&harness.store);
        expected.extend(without_storage(&store, || {
            let mut leases = Vec::new();
            let mut at = sec(4);
            eventually(|| {
                leases.extend(harness.ingress(&[at]));
                at += Duration::from_millis(100);
                (harness.recorder.active.as_ref().unwrap().media() == successor).then_some(())
            });
            leases
        }));
        assert_eq!(harness.retained(), expected);
        let active = harness.recorder.active.as_ref().unwrap();
        assert!(active.successor);
        assert_eq!(active.floor, cut);
        assert_eq!(harness.recorder.sealing.len(), 1);
    }

    #[test]
    fn admission_outlasting_the_history_window_keeps_pre_roll_for_collection() {
        let mut harness = harness(false, sec(3));
        let (stall, entered, open) = gate();
        harness
            .store
            .lock()
            .unwrap()
            .stall_next_recording_admission(stall);
        let expected = harness.ingress(&[sec(3), sec(4), sec(5)]);
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness.recorder.begin_start(harness.id, sec(6), &cancelled),
            None
        );
        entered.recv_timeout(WAIT).unwrap();
        // The reservation outlasts the normal history window.
        harness.recorder.session.as_mut().unwrap().epoch = CaptureEpoch::sample(sec(60));
        harness.recorder.poll().unwrap();
        assert_eq!(harness.retained(), expected);

        open.send(()).unwrap();
        assert_eq!(harness.settled_start(false), RecorderStart::Started);
        let protected = harness
            .recorder
            .active
            .as_ref()
            .unwrap()
            .rollover_boundary
            .clone();
        assert!(protected.is_some_and(|range| range.start == capture_ns(sec(3))));
        // Expiry runs before the first collection and keeps the pre-roll.
        let _ = harness.recorder.poll();
        assert_eq!(harness.retained(), expected);
    }

    #[test]
    fn interrupted_seal_settles_without_storage_after_the_owner_queues_its_preview() {
        let trigger = sec(1);
        let stop = sec(2);
        let mut harness = harness(true, sec(3));
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness.recorder.start(harness.id, trigger, &cancelled),
            RecorderStart::Started
        );
        harness.recorder.prepare_seal(stop, true);
        let (stall, entered, open) = gate();
        harness
            .store
            .lock()
            .unwrap()
            .stall_next_recording_stop(stall);
        assert_eq!(harness.recorder.begin_finalize(harness.id), None);
        entered.recv_timeout(WAIT).unwrap();
        open.send(()).unwrap();
        eventually(|| match &mut harness.recorder.transition {
            Some(ArchiveTransition::Stop(pending)) => pending
                .task
                .as_mut()
                .is_none_or(ArchiveTask::finished)
                .then_some(()),
            _ => None,
        });

        // Hold shared storage. Settling the seal and its final report must
        // not wait for it.
        let held = harness.store.lock().unwrap();
        let recorder = &mut harness.recorder;
        let (done, settled) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let outcome = recorder.poll_finalize(false);
                let progress = recorder.take_final_progress();
                done.send((outcome, progress)).unwrap();
            });
            let result = settled.recv_timeout(WAIT);
            drop(held);
            assert_eq!(
                result.expect("seal settled while storage was held"),
                (Some(EffectOutcome::Succeeded), Ok(RecorderInput::Buffered))
            );
        });

        let (sealed, _, outcome) = eventually(|| {
            harness.recorder.poll().unwrap();
            harness.recorder.take_seal_settlement()
        });
        assert_eq!((sealed, outcome), (harness.id, EffectOutcome::Succeeded));
        harness.drain_seals();
        assert!(harness.recorder.take_seal_settlement().is_none());
        flush_preview_closures(&harness.store).unwrap();
        let (closed, interrupted): (i64, bool) = harness
            .fixture
            .connect()
            .query_row(
                "SELECT closed_ns, interrupted FROM owned_preview_requests",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((closed, interrupted), (capture_ns(stop), true));
    }

    /// Fails every write and holds its durable stop until released.
    struct FailingWrites {
        history: Arc<Mutex<Vec<u64>>>,
        stopping: Option<Sender<()>>,
        stop: Receiver<()>,
    }

    impl Recorder for FailingWrites {
        fn observe(
            &mut self,
            _: SessionId,
            unit: MediaLease,
        ) -> Result<RecorderInput, RecordingWriteError> {
            self.history.lock().unwrap().push(unit.session_ordinal());
            Err(RecordingWriteError::StagingWrite)
        }

        fn start(&mut self, _: RecordingId, _: Duration, _: &AtomicBool) -> RecorderStart {
            RecorderStart::Started
        }

        fn capacity_available(&mut self, _: SessionId) -> bool {
            true
        }

        fn finalize(&mut self, _: RecordingId) -> EffectOutcome {
            unreachable!("the worker begins finalization")
        }

        fn begin_finalize(&mut self, _: RecordingId) -> Option<EffectOutcome> {
            self.stopping.take().unwrap().send(()).unwrap();
            None
        }

        fn poll_finalize(&mut self, _: bool) -> Option<EffectOutcome> {
            self.stop.try_recv().ok().map(|()| EffectOutcome::Succeeded)
        }

        fn release(&mut self, _: SessionId) {}
    }

    #[test]
    fn worker_drains_ingress_after_a_write_failure_while_the_stop_is_held() {
        let history = Arc::new(Mutex::new(Vec::new()));
        let (stopping, stop_begun) = mpsc::channel();
        let (finish, stop) = mpsc::channel();
        let recorder = FailingWrites {
            history: Arc::clone(&history),
            stopping: Some(stopping),
            stop,
        };
        let (mut worker, port) = workers::worker_with_capacity(2, 3);
        // Spare room keeps a regression from blocking the fixture's sends.
        let (units, ingress) = mpsc::sync_channel(32);
        let shutdown = AtomicBool::new(false);
        let harness = harness(false, sec(6));
        let (session, id) = (harness.session, harness.id);
        let ordinal = |lease: &MediaLease| lease.session_ordinal();
        let wake = Arc::new(workers::Wake::default());
        worker.wake_on_send(Arc::clone(&wake));
        thread::scope(|scope| {
            scope.spawn(|| workers::record(port, ingress, recorder, &shutdown, &wake));
            let attempt = RecordingAttempt {
                id,
                trigger: Trigger {
                    at: sec(6),
                    generation: 1,
                },
                retry: false,
                parent: None,
            };
            worker.send(RecordOperation::Start(
                attempt,
                Arc::new(AtomicBool::new(false)),
            ));
            assert!(matches!(
                eventually(|| worker.receive()),
                RecordReport::Started(_, EffectOutcome::Succeeded)
            ));
            units
                .send((session, MediaLease::history_fixture(sec(6))))
                .unwrap();
            assert!(matches!(
                eventually(|| worker.receive()),
                RecordReport::WriteFailed(failed, RecordingWriteError::StagingWrite)
                    if failed == id
            ));
            worker.send(RecordOperation::Finalize {
                id,
                through: sec(7),
                interrupted: false,
                stopping: Arc::new(AtomicBool::new(false)),
            });
            stop_begun.recv_timeout(WAIT).unwrap();

            let leases: Vec<_> = (8..24)
                .map(|at| MediaLease::history_fixture(sec(at)))
                .collect();
            let expected: Vec<_> = leases.iter().map(ordinal).collect();
            for lease in leases {
                units.send((session, lease)).unwrap();
            }
            eventually(|| history.lock().unwrap().ends_with(&expected).then_some(()));
            assert!(worker.receive().is_none());

            finish.send(()).unwrap();
            assert!(matches!(
                eventually(|| worker.receive()),
                RecordReport::Finalized(sealed, EffectOutcome::Succeeded) if sealed == id
            ));
            drop(worker);
        });
    }

    #[test]
    fn discard_while_successor_preparation_waits_on_storage_keeps_ingress_live() {
        let mut harness = harness(true, sec(4));
        let Successor { allocation, cut } = deferred_successor(&mut harness);
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        let admission = MediaProducer::new(&harness.store)
            .rollover_admission(parent)
            .unwrap();
        let (session, id) = (harness.session, harness.id);
        let held = harness.store.lock().unwrap();
        let recorder = &mut harness.recorder;
        let (done, finished) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let cancelled = AtomicBool::new(false);
                let begun = recorder.begin_successor(id, sec(1), allocation, cut, &cancelled);
                let discarded = recorder.discard(id);
                let expected: Vec<_> = [sec(3), sec(4)]
                    .into_iter()
                    .map(|at| {
                        let lease = MediaLease::history_fixture(at);
                        let ordinal = lease.session_ordinal();
                        recorder.observe(session, lease).unwrap();
                        recorder.poll().unwrap();
                        ordinal
                    })
                    .collect();
                let progress = recorder.poll_start(false);
                let history = &recorder.session.as_ref().unwrap().history;
                let retained = history
                    .units()
                    .map(MediaLease::session_ordinal)
                    .collect::<Vec<_>>();
                done.send((begun, discarded, progress, retained.ends_with(&expected)))
                    .unwrap();
            });
            let result = finished.recv_timeout(WAIT);
            drop(held);
            assert_eq!(
                result.expect("ingress progressed while preparation waited on storage"),
                (None, EffectOutcome::Succeeded, StartProgress::Pending, true)
            );
        });
        // The attempt retires once its owner completes, and its custody
        // returns to replay and to the preview.
        assert_eq!(harness.settled_start(false), RecorderStart::Cancelled);
        harness.drain_seals();
        assert_eq!(
            MediaProducer::new(&harness.store)
                .rollover_admission(parent)
                .unwrap(),
            admission
        );
        assert!(harness.recorder.preview_windows[0].continuation.is_some());
    }

    #[test]
    fn capacity_check_and_initial_discard_run_on_the_owner_while_storage_is_held() {
        let mut harness = harness(false, sec(4));
        let cancelled = AtomicBool::new(false);
        let (session, id) = (harness.session, harness.id);
        assert_eq!(
            harness.recorder.start(id, sec(1), &cancelled),
            RecorderStart::Started
        );
        let allocation = harness
            .recorder
            .active
            .as_ref()
            .unwrap()
            .stage
            .archive_allocation()
            .unwrap();
        *harness.recorder.continuation.lock().unwrap() = Some(LiveContinuation {
            parent: ArchiveParent {
                allocation,
                cut: capture_ns(sec(2)),
            },
            capture: Arc::downgrade(&harness.selection),
            generation: 1,
            activity: harness.selection.activity.load(Ordering::Acquire),
            rollover_boundary: None,
            preview: None,
        });
        let writing = || -> i64 {
            harness
                .fixture
                .connect()
                .query_row(
                    "SELECT count(*) FROM media WHERE phase = 'writing'",
                    [],
                    |row| row.get(0),
                )
                .unwrap()
        };
        assert_eq!(writing(), 1);
        let held = harness.store.lock().unwrap();
        let recorder = &mut harness.recorder;
        let (done, finished) = mpsc::channel();
        thread::scope(|scope| {
            scope.spawn(move || {
                let available = recorder.capacity_available(session);
                let discarded = recorder.discard(id);
                let lease = MediaLease::history_fixture(sec(3));
                let ordinal = lease.session_ordinal();
                recorder.observe(session, lease).unwrap();
                recorder.poll().unwrap();
                let history = &recorder.session.as_ref().unwrap().history;
                let retained = history
                    .units()
                    .any(|unit| unit.session_ordinal() == ordinal);
                done.send((available, discarded, retained)).unwrap();
            });
            let result = finished.recv_timeout(WAIT);
            drop(held);
            assert_eq!(
                result.expect("ingress progressed while storage was held"),
                (false, EffectOutcome::Succeeded, true)
            );
        });
        // The owner retires the discarded writer, which disposes the parent.
        eventually(|| harness.recorder.capacity_available(session).then_some(()));
        assert_eq!(writing(), 0);
    }

    #[test]
    fn deferred_preview_maintenance_runs_on_the_owner_while_storage_is_held() {
        let trigger = sec(1);
        let quiet = sec(2);
        let end = trigger + Duration::from_secs(crate::config::PREVIEW_SECONDS.into());
        let mut harness = harness(true, end + sec(4));
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            harness.recorder.start(harness.id, trigger, &cancelled),
            RecorderStart::Started
        );
        harness.recorder.prepare_seal(quiet, false);
        assert_eq!(harness.recorder.begin_finalize(harness.id), None);
        let outcome = eventually(|| harness.recorder.poll_finalize(false));
        assert_eq!(outcome, EffectOutcome::Succeeded);
        assert!(harness.recorder.preview_windows[0].detached.is_some());

        // The stop owner has completed, but no coordinator has read
        // Finalized. The due window needs its tail marked and its closure
        // queued. Both wait on the owner while ingress keeps retaining
        // distinct leases.
        let store = Arc::clone(&harness.store);
        let expected = without_storage(&store, || {
            let expected = harness.ingress(&[end + sec(3), end + sec(4)]);
            assert!(harness.recorder.maintenance.is_some());
            expected
        });
        assert!(harness.retained().ends_with(&expected));
        let window = &harness.recorder.preview_windows[0];
        assert!(!window.detached.as_ref().unwrap().marked && !window.closure_queued);

        let (sealed, _, outcome) = eventually(|| {
            harness.recorder.poll().unwrap();
            harness.recorder.take_seal_settlement()
        });
        assert_eq!((sealed, outcome), (harness.id, EffectOutcome::Succeeded));
        eventually(|| {
            harness.recorder.poll().unwrap();
            harness.recorder.preview_windows.is_empty().then_some(())
        });
        harness.drain_seals();
        flush_preview_closures(&harness.store).unwrap();
        let db = harness.fixture.connect();
        let (closed, interrupted): (i64, bool) = db
            .query_row(
                "SELECT closed_ns, interrupted FROM owned_preview_requests",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((closed, interrupted), (capture_ns(end), false));
    }

    #[test]
    fn worker_wakes_on_commands_media_and_owner_completion() {
        let mut harness = harness(false, sec(6));
        let capacity = queue_limits(&harness.recorder.settings)
            .into_iter()
            .sum::<usize>();
        let (stall, entered, open) = gate();
        harness
            .store
            .lock()
            .unwrap()
            .stall_next_recording_admission(stall);
        let settings = Arc::clone(&harness.recorder.settings);
        let idle = ports(settings, Arc::clone(&harness.store), false).0;
        let recorder = std::mem::replace(&mut harness.recorder, idle);
        let (worker, port) = workers::worker_with_capacity(2, 3);
        let (units, ingress) = mpsc::sync_channel(capacity);
        let shutdown = AtomicBool::new(false);
        // No tick elapses during the test, so only wakeups make progress.
        let tick = Duration::from_secs(3600);
        let wake = Arc::new(workers::Wake::default());
        // On any exit the worker stops waiting without the notification
        // under test and then sees its disconnected commands.
        struct Interrupt(Arc<workers::Wake>);
        impl Drop for Interrupt {
            fn drop(&mut self) {
                self.0.interrupt();
            }
        }
        thread::scope(|scope| {
            let _interrupt = Interrupt(Arc::clone(&wake));
            scope.spawn(|| {
                workers::record_with_tick(port, ingress, recorder, &shutdown, &wake, tick)
            });
            let mut worker = worker;
            worker.wake_on_send(Arc::clone(&wake));
            let attempt = RecordingAttempt {
                id: harness.id,
                trigger: Trigger {
                    at: sec(6),
                    generation: 1,
                },
                retry: false,
                parent: None,
            };
            worker.send(RecordOperation::Start(
                attempt,
                Arc::new(AtomicBool::new(false)),
            ));
            entered.recv_timeout(WAIT).unwrap();
            for index in 0..2 * capacity + 1 {
                let mut lease = Some(MediaLease::history_fixture(
                    sec(6) + Duration::from_millis(index as u64),
                ));
                eventually(
                    || match units.try_send((harness.session, lease.take().unwrap())) {
                        Ok(()) => {
                            worker.wake();
                            Some(())
                        }
                        Err(mpsc::TrySendError::Full((_, unit))) => {
                            lease = Some(unit);
                            None
                        }
                        Err(mpsc::TrySendError::Disconnected(_)) => panic!("recorder exited"),
                    },
                );
            }
            assert!(worker.receive().is_none());
            // Only the owner's completion can wake the waiting worker now.
            eventually(|| wake.idle().then_some(()));
            open.send(()).unwrap();
            let report = eventually(|| worker.receive());
            assert!(matches!(
                report,
                RecordReport::Started(started, EffectOutcome::Succeeded) if started == attempt
            ));
            worker.send(RecordOperation::Release(harness.session));
            eventually(|| match worker.receive() {
                Some(RecordReport::Released(_)) => Some(()),
                _ => None,
            });
        });
    }

    #[test]
    fn failed_durable_stop_keeps_the_old_writer_while_the_stop_is_retried() {
        check_failed_stop(StopRelease::Saved);
    }

    #[test]
    fn disarm_after_a_failed_stop_fences_replay_across_restart() {
        check_failed_stop(StopRelease::Disarm);
    }

    #[test]
    fn shutdown_after_a_failed_stop_fences_replay_across_restart() {
        check_failed_stop(StopRelease::Shutdown);
    }

    #[test]
    fn expired_stop_retry_fences_replay_across_restart() {
        check_failed_stop(StopRelease::Expired);
    }

    /// How the old writer leaves a durable stop that SQLite rejects.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum StopRelease {
        /// The rejection clears within the retry window.
        Saved,
        /// Disarm cancels the seal while both writes stay rejected.
        Disarm,
        /// Teardown waits while both writes stay rejected, then settles
        /// once the journal fence clears.
        Shutdown,
        /// The retry window expires while both writes stay rejected.
        Expired,
    }

    /// Runs its cleanup on every exit, including a failed assertion.
    struct Cleanup<F: FnMut()>(F);

    impl<F: FnMut()> Drop for Cleanup<F> {
        fn drop(&mut self) {
            (self.0)();
        }
    }

    fn clear_stop_fault(store: &Mutex<MediaStorage>) {
        store
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .fail_stop_fences(0);
    }

    fn check_failed_stop(release: StopRelease) {
        let Harness {
            mut recorder,
            store,
            id,
            fixture,
            ..
        } = harness(false, sec(3));
        let settings = Arc::clone(&recorder.settings);
        let cancelled = AtomicBool::new(false);
        assert_eq!(
            recorder.start(id, sec(1), &cancelled),
            RecorderStart::Started
        );
        let media = recorder.active.as_ref().unwrap().media();
        let stop = capture_ns(sec(2));
        recorder.prepare_seal(sec(2), false);
        let db = fixture.connect();
        // Rejects both the durable stop and the writer's fallback closure.
        db.execute_batch(
            "CREATE TRIGGER reject_stop BEFORE UPDATE OF recording_stop_ns ON media
             BEGIN SELECT RAISE(FAIL, 'refuse stop'); END;",
        )
        .unwrap();
        assert_eq!(recorder.begin_finalize(id), None);
        eventually(|| {
            store
                .lock()
                .unwrap()
                .has_pending_rollover_stops()
                .then_some(())
        });
        let durable = || -> (Option<i64>, i64) {
            db.query_row(
                "SELECT recording_stop_ns, seal_bytes FROM media",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap()
        };
        let replayable = |store: &Mutex<MediaStorage>| {
            store
                .lock()
                .unwrap()
                .handoff_work_after(None)
                .unwrap()
                .into_iter()
                .find(|(found, _)| *found == media)
                .and_then(|(_, transition)| transition)
                .is_some()
        };
        // The old writer stays open while the stop is retried.
        assert_eq!(recorder.poll_finalize(false), None);
        assert!(matches!(
            recorder.transition,
            Some(ArchiveTransition::Stop(_))
        ));
        assert_eq!(durable(), (None, 0));
        assert!(!replayable(&store));
        // Past the retry, hold a SQLite write lock so the closure, the
        // writeback guard and the seal metadata are all refused as well.
        let mut blocker = fixture.connect();
        let mut lock = (release != StopRelease::Saved).then(|| {
            blocker
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .unwrap()
        });

        match release {
            StopRelease::Saved => {
                db.execute_batch("DROP TRIGGER reject_stop").unwrap();
                let outcome = eventually(|| recorder.poll_finalize(false));
                assert_eq!(outcome, EffectOutcome::Succeeded);
                assert_eq!(durable().0, Some(stop));
                // The saved retry clears its replay fence.
                assert!(!store.lock().unwrap().has_pending_rollover_stops());
                let producer = MediaProducer::new(&store);
                assert_eq!(producer.requested_recording_stop(media), Ok(Some(stop)));
                let (sealed, _, outcome) = eventually(|| recorder.take_seal_settlement());
                assert_eq!((sealed, outcome), (id, EffectOutcome::Succeeded));
                assert_eq!(durable().0, Some(stop));
                assert!(durable().1 > 0);
                drop(recorder);
            }
            StopRelease::Disarm | StopRelease::Expired => {
                let stopping = release == StopRelease::Disarm;
                // Disarm fails the journal fence itself. Expiry displaces the
                // journal from the claim that restart opens.
                let journal = settings
                    .storage()
                    .archive_path
                    .join(format!("media-{}.journal", media.revision()));
                let displaced = journal.with_extension("displaced");
                if stopping {
                    store.lock().unwrap().fail_stop_fences(usize::MAX);
                } else {
                    std::fs::rename(&journal, &displaced).unwrap();
                }
                // A failed assertion must not leave teardown retrying forever.
                let fault = Cleanup(|| {
                    if stopping {
                        clear_stop_fault(&store);
                    } else {
                        let _ = std::fs::rename(&displaced, &journal);
                    }
                });
                let outcome = eventually(|| recorder.poll_finalize(stopping));
                assert_eq!(outcome, EffectOutcome::Failed);
                assert_eq!(
                    recorder.take_final_progress(),
                    Err(RecordingWriteError::ArchiveWrite)
                );
                // Without a saved stop or durable fence the writer keeps
                // custody, so its seal does not settle.
                thread::sleep(Duration::from_millis(100));
                assert!(recorder.take_seal_settlement().is_none());
                assert_eq!(recorder.sealing.len(), 1);
                drop(fault);
                // The released writer journals its stop but cannot seal.
                let (sealed, _, outcome) = eventually(|| recorder.take_seal_settlement());
                assert_eq!((sealed, outcome), (id, EffectOutcome::Failed));
                assert!(recorder.sealing.is_empty());
                drop(recorder);
            }
            StopRelease::Shutdown => {
                store.lock().unwrap().fail_stop_fences(usize::MAX);
                thread::scope(|scope| {
                    // A failed assertion or timeout releases both faults
                    // before the scope joins the teardown.
                    let _fault = Cleanup(|| {
                        clear_stop_fault(&store);
                        if thread::panicking() {
                            lock.take();
                            let _ = db.execute_batch("DROP TRIGGER IF EXISTS reject_stop");
                        }
                    });
                    let teardown = scope.spawn(move || drop(recorder));
                    // Graceful teardown keeps the old writer and its retry
                    // after the stop and its fence have both failed.
                    eventually(|| {
                        (store.lock().unwrap().stop_fence_faults() < usize::MAX).then_some(())
                    });
                    assert!(!teardown.is_finished());
                    assert!(store.lock().unwrap().writer_held(media));
                    assert_eq!(durable(), (None, 0));
                    // SQLite stays blocked, so only the fence can settle it.
                    clear_stop_fault(&store);
                    eventually(|| teardown.is_finished().then_some(()));
                    teardown.join().unwrap();
                });
                assert!(!store.lock().unwrap().writer_held(media));
            }
        }
        if release != StopRelease::Saved {
            // Custody is released with the queued stop as the replay fence.
            assert_eq!(durable(), (None, 0));
            assert!(store.lock().unwrap().has_pending_rollover_stops());
            assert_eq!(
                MediaProducer::new(&store).requested_recording_stop(media),
                Err(MediaError::State(crate::storage::StorageError::Busy))
            );
            assert!(!replayable(&store));
            // The service flush reports a stop it still cannot save.
            assert!(crate::service::flush_rollover_stops(&store).is_err());
            assert!(store.lock().unwrap().has_pending_rollover_stops());
        }

        // Restart before any flush saves the stop. The opener refuses the
        // test schema trigger, so the rejection ends with the process.
        drop(store);
        drop(lock);
        if release != StopRelease::Saved {
            db.execute_batch("DROP TRIGGER reject_stop").unwrap();
            // A startup that cannot read the journal fails instead of
            // admitting replay without the fence.
            crate::storage::FAIL_FENCE_READ.set(true);
            assert!(MediaStorage::open(&settings).is_err());
        }
        let store = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&store);
        if release != StopRelease::Saved {
            // The journaled stop restores the replay fence until it is saved.
            assert_eq!(durable(), (None, 0));
            assert!(store.lock().unwrap().has_pending_rollover_stops());
            assert_eq!(
                producer.requested_recording_stop(media),
                Err(MediaError::State(crate::storage::StorageError::Busy))
            );
            assert!(!replayable(&store));
            crate::service::flush_rollover_stops(&store).unwrap();
            assert!(replayable(&store));
        }
        // The durable stop precedes replay of the released writer.
        assert!(!store.lock().unwrap().has_pending_rollover_stops());
        assert_eq!(durable().0, Some(stop));
        assert_eq!(producer.requested_recording_stop(media), Ok(Some(stop)));
    }

    #[test]
    fn worker_drains_ingress_beyond_queue_capacity_while_admission_blocks() {
        let mut harness = harness(false, sec(6));
        let capacity = queue_limits(&harness.recorder.settings)
            .into_iter()
            .sum::<usize>();
        let (stall, entered, open) = gate();
        harness
            .store
            .lock()
            .unwrap()
            .stall_next_recording_admission(stall);
        let settings = Arc::clone(&harness.recorder.settings);
        let idle = ports(settings, Arc::clone(&harness.store), false).0;
        let recorder = std::mem::replace(&mut harness.recorder, idle);
        let (mut worker, port) = workers::worker_with_capacity(2, 3);
        let (units, ingress) = mpsc::sync_channel(capacity);
        let shutdown = AtomicBool::new(false);
        let wake = Arc::new(workers::Wake::default());
        worker.wake_on_send(Arc::clone(&wake));
        thread::scope(|scope| {
            scope.spawn(|| workers::record(port, ingress, recorder, &shutdown, &wake));
            let attempt = RecordingAttempt {
                id: harness.id,
                trigger: Trigger {
                    at: sec(6),
                    generation: 1,
                },
                retry: false,
                parent: None,
            };
            worker.send(RecordOperation::Start(
                attempt,
                Arc::new(AtomicBool::new(false)),
            ));
            entered.recv_timeout(WAIT).unwrap();
            for index in 0..2 * capacity + 1 {
                let mut lease = Some(MediaLease::history_fixture(
                    sec(6) + Duration::from_millis(index as u64),
                ));
                eventually(
                    || match units.try_send((harness.session, lease.take().unwrap())) {
                        Ok(()) => Some(()),
                        Err(mpsc::TrySendError::Full((_, unit))) => {
                            lease = Some(unit);
                            None
                        }
                        Err(mpsc::TrySendError::Disconnected(_)) => panic!("recorder exited"),
                    },
                );
            }
            assert!(worker.receive().is_none());
            // Only the owner's completion can wake the waiting worker now.
            eventually(|| wake.idle().then_some(()));
            open.send(()).unwrap();
            let report = eventually(|| worker.receive());
            assert!(matches!(
                report,
                RecordReport::Started(started, EffectOutcome::Succeeded) if started == attempt
            ));
            worker.send(RecordOperation::Release(harness.session));
            eventually(|| match worker.receive() {
                Some(RecordReport::Released(_)) => Some(()),
                _ => None,
            });
            drop(worker);
        });
    }

    #[test]
    fn deferred_preview_successor_keeps_history_beyond_the_first_gop() {
        let fixture = Fixture::new();
        let settings = Arc::new(fixture.archive_settings_with_bounds(false, 5, 2));
        let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
        let (mut recorder, _) = ports(Arc::clone(&settings), Arc::clone(&store), true);
        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, &[])
        else {
            panic!("expected acquisition");
        };
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(id)) = core.start_recording() else {
            panic!("expected recording");
        };
        let sec = Duration::from_secs;
        let selection = Arc::new(SelectionClock::default());
        selection.generation.store(1, Ordering::Release);
        selection.active.store(true, Ordering::Release);
        selection.advance(sec(6));
        recorder.begin_session(
            session,
            CaptureEpoch::sample(sec(12)),
            Duration::ZERO,
            Arc::clone(&selection),
        );

        let cancelled = AtomicBool::new(false);
        assert_eq!(
            recorder.start(id, sec(1), &cancelled),
            RecorderStart::Started
        );
        let outgoing = recorder.active.take().unwrap();
        let allocation = outgoing.stage.archive_allocation().unwrap();
        let cut = sec(2);
        let parent = ArchiveParent {
            allocation,
            cut: capture_ns(cut),
        };
        let producer = MediaProducer::new(&store);
        recorder.defer_preview_tail(&outgoing, cut);
        recorder
            .close(
                outgoing.stage,
                cut,
                recorder.session.as_ref().unwrap().epoch,
                None,
                false,
            )
            .unwrap()
            .wait()
            .unwrap();
        producer.prepare_rollover(parent).unwrap();
        producer
            .reserve_rollover(parent, recorder.limits, unix_ms(SystemTime::now()).unwrap())
            .unwrap();
        producer
            .rollover_outcome(allocation.media, parent.cut, true)
            .unwrap();
        *recorder.continuation.lock().unwrap() = Some(LiveContinuation {
            parent,
            capture: Arc::downgrade(&selection),
            generation: 1,
            activity: 0,
            rollover_boundary: Some(capture_ns(cut)..capture_ns(sec(3))),
            preview: None,
        });

        let history = &mut recorder.session.as_mut().unwrap().history;
        for at in [sec(2), sec(4), sec(5)] {
            history.retain_ingress(MediaLease::history_fixture(at), at);
        }
        let pending = recorder.history_boundaries();
        recorder
            .session
            .as_mut()
            .unwrap()
            .history
            .settle_ingress(sec(12), false, &pending);
        let retained = |history: &RecordingMonitor| {
            history
                .units()
                .map(|unit| unit.info().timing.presentation_ns)
                .collect::<Vec<_>>()
        };
        let expected = [capture_ns(sec(2)), capture_ns(sec(4)), capture_ns(sec(5))];
        assert_eq!(
            retained(&recorder.session.as_ref().unwrap().history),
            expected
        );
        assert_eq!(
            recorder.start_successor(id, sec(1), allocation, cut, &cancelled),
            RecorderStart::Started
        );
        let resumed = recorder.history_boundaries();
        let history = &mut recorder.session.as_mut().unwrap().history;
        history.settle_ingress(sec(12), false, &resumed);
        assert_eq!(retained(history), expected);
        assert_eq!(recorder.active.as_ref().unwrap().floor, cut);
        recorder.poll().unwrap();
    }
}
