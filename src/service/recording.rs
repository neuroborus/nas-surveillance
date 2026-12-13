//! Automatic staging and publication adapters for the assembled service.

use std::{
    io,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
        mpsc::{Sender, TryRecvError, channel},
    },
    time::{Duration, SystemTime},
};

use crate::{
    camera::{MediaLease, queue_limits},
    config::{PREVIEW_SECONDS, Settings},
    encoding::AAC_SAMPLES,
    orchestrator::{EffectOutcome, RecordingId, RecordingWriteError, SessionId},
    recording::{
        ArchiveClosure, ArchiveLinkReply, ArchivePublicationError, ArchiveServicePublication,
        ArchiveStageError, ArchiveStageRequest, CutPlanner, HandoffProgress, PartStager,
        PendingArchiveSeal, PreviewCollection, RecordingMonitor, RolloverReplay, StageLossReason,
        prepare_preview_rollover_turn, publish_archive_service_turn, publish_rollover_turn,
    },
    storage::{
        ArchiveParent, EventPartId, Incident, IncidentId, MediaError, MediaId, MediaProducer,
        MediaStorage, OwnedPreviewRequest, PreviewCustody, ReadyMedia, RecordingAllocation,
        RecordingLimits, RecordingStart, RecoveryTransition,
    },
};

use super::{
    CaptureEpoch, DeferredRollover, EventAvailability, EventMedia, EventMediaKind, EventReader,
    FinalizedRecording, Publication, PublicationProgress, PublicationStatus, ReadyEvent, Recorder,
    RecorderInput, RecorderRollover, RecorderStart, SelectionClock, unix_ms,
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
    // Dropping the permit before the stage lets an unconfirmed writer exit.
    confirm_writer: Option<Sender<()>>,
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

fn has_committed_media(store: &Mutex<MediaStorage>, media: MediaId) -> bool {
    store
        .lock()
        .ok()
        .and_then(|store| store.recording_state(media).ok().flatten())
        .and_then(|state| state.checkpoint)
        .is_some_and(|checkpoint| checkpoint.source_bytes != 0)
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
}

impl PreviewWindow {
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
    marked: bool,
    mark_failed: bool,
    activity: u64,
    boundary: Option<std::ops::Range<i64>>,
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
    continuation: Arc<Mutex<Option<LiveContinuation>>>,
    preview_continuations: Arc<Mutex<Vec<LiveContinuation>>>,
}

pub(super) fn capture_ns(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX / 2)
}

fn persist_stop(
    store: &Mutex<MediaStorage>,
    media: MediaId,
    stop: Duration,
) -> Result<(), RecordingWriteError> {
    MediaProducer::new(store)
        .persist_handoff_stop(media, capture_ns(stop))
        .map_err(archive_write_error)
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

    fn start_recording(
        &mut self,
        id: RecordingId,
        trigger: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart {
        let Some(session) = self
            .session
            .as_ref()
            .filter(|session| session.id == id.session())
        else {
            return RecorderStart::Failed;
        };
        let (Some(triggered_at_ms), Some(now_ms)) =
            (session.epoch.unix_ms(trigger), unix_ms(SystemTime::now()))
        else {
            return RecorderStart::Failed;
        };
        if cancelled.load(Ordering::Acquire) {
            return RecorderStart::Cancelled;
        }
        self.admitting.store(true, Ordering::Release);
        let producer = MediaProducer::new(&self.store);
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
        #[cfg(test)]
        let request = {
            let mut request = request;
            if let Some(limit) = self
                .store
                .lock()
                .unwrap()
                .initial_archive_journal_limit
                .take()
            {
                request.limits.journal_fragments = limit;
            }
            request
        };
        let mut allocation = None;
        let stage = PartStager::start_archive_observed(
            id,
            &session.history,
            trigger,
            &producer,
            request,
            true,
            |saved| allocation = Some(saved),
        );
        let cancelled = cancelled.load(Ordering::Acquire);
        if let Some(allocation) = allocation
            && let Some(preview) = preview
            && let PreviewCustody::Live { generation, .. } = preview.custody
        {
            if cancelled || stage.is_err() {
                if let Ok(mut store) = self.store.lock() {
                    store.queue_preview_closure(
                        allocation.part.incident,
                        id.session(),
                        capture_ns(trigger),
                        true,
                        None,
                    );
                }
            } else {
                self.preview_windows.push(PreviewWindow {
                    incident: allocation.part.incident,
                    session: id.session(),
                    generation,
                    trigger,
                    end: Duration::from_nanos(preview.end_ns as u64),
                    detached: None,
                    continuation: None,
                    interrupted_at: None,
                    closure_queued: false,
                });
            }
        }
        if cancelled {
            drop(stage);
            if let Some(allocation) = allocation {
                let _ = producer.retire_at(allocation.media, now_ms);
            }
            self.admitting.store(false, Ordering::Release);
            return RecorderStart::Cancelled;
        }
        self.admitting.store(false, Ordering::Release);
        let stage = match stage {
            Ok(stage) => stage,
            Err(ArchiveStageError::Storage(
                MediaError::Pressure | MediaError::State(crate::storage::StorageError::Busy),
            )) => return RecorderStart::CapacityRejected,
            Err(_) => return RecorderStart::Failed,
        };
        let config = self.settings.recording();
        let floor = trigger.saturating_sub(Duration::from_secs(config.pre_roll_seconds.into()));
        if let Some(trace) = producer.diagnostic_trace() {
            if let Some((generation, since, at)) = *session.selection.confirmation.lock().unwrap() {
                trace.activated(id.session(), generation, since, at);
            }
            trace.allocated(
                id.session(),
                generation,
                trigger,
                stage.archive_allocation().expect("archive stager"),
            );
        }
        self.active = Some(Active {
            confirm_writer: None,
            id,
            stage,
            through: trigger,
            written: false,
            floor,
            planner: CutPlanner::default(),
            successor: false,
            generation,
            activity: session.selection.activity.load(Ordering::Acquire),
            rollover: None,
            rollover_boundary: None,
            trigger,
            seal: None,
            interrupted: false,
        });
        RecorderStart::Started
    }

    fn history_boundaries(&self) -> Vec<std::ops::Range<i64>> {
        let retry = self.continuation.lock().expect("continuation lock");
        self.preview_windows
            .iter()
            .filter_map(PreviewWindow::history_boundary)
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

    fn settle_preview_windows(&mut self, interrupted: bool) {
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
        let audio_running = session.selection.audio_running.load(Ordering::Acquire);
        let mut closed = Vec::new();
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
        let producer = MediaProducer::new(store);
        self.preview_windows.retain_mut(|window| {
            let active_stage = active
                .filter(|(incident, _)| *incident == window.incident)
                .map(|(_, stage)| stage);
            let camera_loss = session.selection.camera_loss_at(window.generation);
            let lost = interrupted || camera_loss.is_some() || generation != window.generation;
            if lost {
                window.interrupted_at.get_or_insert(
                    camera_loss
                        .unwrap_or(through)
                        .clamp(window.trigger, window.end),
                );
            }
            if window.interrupted_at.is_none()
                && let Some(continuation) = &window.continuation
            {
                let parent = continuation.retry.parent;
                if !window.closure_queued
                    && now >= window.end
                    && let Ok(mut store) = store.lock()
                {
                    store.queue_preview_closure(
                        window.incident,
                        window.session,
                        capture_ns(window.end),
                        false,
                        Some(audio_running),
                    );
                    window.closure_queued = true;
                }
                if window.closure_queued && producer.has_live_preview(window.incident) == Ok(false)
                {
                    return false;
                }
                if active_stage.is_some() || continuation.retry.recording_active(&session.selection)
                {
                    return true;
                }
                match producer.rollover_admission(parent) {
                    Ok(Some((next, floor))) => {
                        let (Ok(stop), Some(now_ms)) = (
                            producer.requested_recording_stop(parent.allocation.media),
                            unix_ms(SystemTime::now()),
                        ) else {
                            return true;
                        };
                        let capture = Arc::clone(&session.selection);
                        let generation = window.generation;
                        let Ok(stage) = PartStager::start_archive_successor(
                            continuation.id,
                            &session.history,
                            floor,
                            Arc::clone(store),
                            ArchiveStageRequest {
                                start: RecordingStart::Successor(window.incident),
                                limits,
                                now_ms,
                                queue_slots,
                            },
                            (next, None),
                            move || capture.camera_current(generation),
                        ) else {
                            return true;
                        };
                        window.detached = Some(PreviewTail {
                            id: continuation.id,
                            stage,
                            cut: window.end,
                            rollover_cut: None,
                            stop: Some(Duration::from_nanos(stop.unwrap_or(parent.cut) as u64)),
                            marked: false,
                            mark_failed: false,
                            activity: continuation.retry.activity,
                            boundary: continuation.retry.rollover_boundary.clone(),
                        });
                        window.continuation = None;
                    }
                    Ok(None)
                        if producer.preview_continuation_finished(parent.allocation.media)
                            == Ok(true) =>
                    {
                        window.interrupted_at = Some(now.max(window.trigger).min(window.end));
                    }
                    _ => return true,
                }
            }
            if let Some(tail) = window.detached.as_mut() {
                let allocation = tail.stage.archive_allocation().expect("archive stager");
                if !tail.marked && !lost {
                    let marked = store
                        .lock()
                        .map_err(|_| MediaError::File)
                        .and_then(|store| store.mark_live_preview_tail(allocation.media));
                    match marked {
                        Ok(()) => tail.marked = true,
                        Err(MediaError::State(crate::storage::StorageError::Busy))
                            if now < window.end =>
                        {
                            return true;
                        }
                        Err(_) => {
                            tail.mark_failed = true;
                            window
                                .interrupted_at
                                .get_or_insert(tail.cut.clamp(window.trigger, window.end));
                        }
                    }
                }
                if tail.marked {
                    #[cfg(test)]
                    if store.lock().is_ok_and(|mut store| {
                        std::mem::take(&mut store.exhaust_journal_on_detach)
                            || (tail.stage.pressure_cut(i64::MAX) > capture_ns(tail.cut)
                                && std::mem::take(&mut store.exhaust_journal_after_detached_cut))
                    }) {
                        tail.stage.exhaust_journal();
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
                            let Ok(rollover) = producer.rollover(allocation.media) else {
                                return true;
                            };
                            let parent = ArchiveParent {
                                allocation,
                                cut: rollover.map_or_else(
                                    || tail.rollover_cut.unwrap_or(cut),
                                    |state| state.cut,
                                ),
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
            let saved = window.closure_queued
                || self.store.lock().ok().is_some_and(|mut store| {
                    store.queue_preview_closure(
                        window.incident,
                        window.session,
                        capture_ns(at),
                        window.interrupted_at.is_some(),
                        Some(audio_running),
                    );
                    true
                });
            let mark_failed = window
                .detached
                .as_ref()
                .is_some_and(|tail| tail.mark_failed);
            let done = saved || interrupted || mark_failed;
            if done {
                closed.extend(window.detached.take());
            }
            !done
        });
        self.preview_continuations
            .lock()
            .expect("preview continuations")
            .retain(|retry| retry.preview.iter().any(|ticket| ticket.strong_count() > 0));
        let epoch = session.epoch;
        for tail in closed {
            match self.close(tail.stage, tail.cut, epoch, tail.stop, tail.mark_failed) {
                Ok(seal) => self.sealing.push((Some(tail.id), seal)),
                Err(_) => self.failed_seals.push(tail.id),
            }
        }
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
            marked: false,
            mark_failed: false,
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
            Ok(Ok(next)) => Some(next),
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
                PartStager::start_archive_successor(
                    active.id,
                    &session.history,
                    parent.cut,
                    Arc::clone(&self.store),
                    request,
                    (next, None),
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
                confirm_writer: None,
                stage,
                trigger: cut,
                through: cut,
                floor: cut,
                planner: CutPlanner::default(),
                successor: true,
                seal: outgoing.seal,
                interrupted: outgoing.interrupted,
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
        self.settle_preview_windows(true);
        for (_, seal) in self.sealing.drain(..) {
            let _ = seal.wait();
        }
    }
}

impl Recorder for ArchiveRecorder {
    fn begin_session(
        &mut self,
        id: SessionId,
        epoch: CaptureEpoch,
        video_wait: Duration,
        selection: Arc<SelectionClock>,
    ) {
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
        // The worker does not poll a retry until its confirmation arrives.
        if let Some(active) = &mut self.active
            && let Some(confirm) = active.confirm_writer.take()
        {
            let incident = active.stage.archive_allocation().unwrap().part.incident;
            for window in &mut self.preview_windows {
                if window.incident == incident {
                    window.continuation = None;
                }
            }
            let _ = confirm.send(());
        }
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
        active.written = has_committed_media(&self.store, active.media());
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
        self.start_recording(id, trigger, cancelled)
    }

    fn start_successor(
        &mut self,
        id: RecordingId,
        _: Duration,
        allocation: RecordingAllocation,
        cut: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart {
        let Some(session) = self.session.as_ref().filter(|s| s.id == id.session()) else {
            return RecorderStart::Cancelled;
        };
        let Some(now_ms) = unix_ms(SystemTime::now()) else {
            return RecorderStart::Failed;
        };
        let producer = MediaProducer::new(&self.store);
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
            return RecorderStart::Cancelled;
        };
        let Some((next, floor)) = producer.rollover_admission(parent).ok().flatten() else {
            if continuation_disposed(&producer, allocation.media) {
                self.continuation.lock().expect("continuation lock").take();
                return RecorderStart::Cancelled;
            }
            return RecorderStart::CapacityRejected;
        };
        let request = self.request(RecordingStart::Successor(allocation.part.incident), now_ms);
        if cancelled.load(Ordering::Acquire) {
            return RecorderStart::Cancelled;
        }
        let (generation, activity) = (retry.generation, retry.activity);
        let preview = self
            .preview_windows
            .iter()
            .filter_map(|window| window.continuation.as_ref())
            .find(|next| next.retry.parent == parent);
        let preview_boundary = preview.and_then(|next| next.retry.rollover_boundary.clone());
        let (confirm, gate) = preview.map(|_| channel()).unzip();
        let writer_retry = retry.clone();
        let capture = Arc::clone(&session.selection);
        let live_preview = preview.is_some();
        self.admitting.store(true, Ordering::Release);
        let result = PartStager::start_archive_successor(
            id,
            &session.history,
            floor,
            Arc::clone(&self.store),
            request,
            (next, gate),
            move || {
                writer_retry.active(allocation.media)
                    || (live_preview && capture.camera_current(generation))
            },
        );
        self.admitting.store(false, Ordering::Release);
        match result {
            Ok(stage) => {
                let floor = Duration::from_nanos(floor as u64);
                self.continuation.lock().expect("continuation lock").take();
                self.active = Some(Active {
                    confirm_writer: confirm,
                    id,
                    stage,
                    through: floor,
                    written: false,
                    trigger: floor,
                    floor,
                    planner: CutPlanner::default(),
                    successor: true,
                    seal: None,
                    interrupted: false,
                    generation,
                    activity,
                    rollover: None,
                    rollover_boundary: merge_boundaries(retry.rollover_boundary, preview_boundary),
                });
                RecorderStart::Started
            }
            Err(_) if cancelled.load(Ordering::Acquire) || !retry.active(allocation.media) => {
                RecorderStart::Cancelled
            }
            Err(ArchiveStageError::Storage(
                MediaError::Pressure
                | MediaError::Unavailable
                | MediaError::State(crate::storage::StorageError::Busy),
            )) => RecorderStart::CapacityRejected,
            Err(_) => RecorderStart::Failed,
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
        parent.is_none_or(|parent| {
            let producer = MediaProducer::new(&self.store);
            continuation_disposed(&producer, parent.allocation.media)
                || producer.rollover_admission(parent).ok().flatten().is_some()
        })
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
        if self.active.as_ref().is_none_or(|active| active.id != id) {
            return if self.closed_recording == Some(id) {
                EffectOutcome::Succeeded
            } else {
                EffectOutcome::Failed
            };
        }
        let active = self.active.take().expect("matching recording");
        let through = active.rollover.as_ref().map_or_else(
            || active.seal.expect("seal prepared by worker"),
            |pending| pending.cut,
        );
        let epoch = self.session.as_ref().expect("active ingress").epoch;
        // The staging worker can still be opening the successor or draining
        // a link. Persist the stop or fence replay before releasing the writer.
        let stop_persisted = active.seal.map_or(Ok(()), |stop| {
            persist_stop(&self.store, active.media(), stop)
        });
        let incident = active
            .stage
            .archive_allocation()
            .expect("archive stager")
            .part
            .incident;
        if active.interrupted {
            if let Some(window) = self
                .preview_windows
                .iter_mut()
                .find(|w| w.incident == incident)
            {
                let selection = &self.session.as_ref().expect("active ingress").selection;
                let stop = active.seal.unwrap_or(through);
                let at = selection
                    .camera_loss_at(window.generation)
                    .map_or(stop, |loss| loss.min(stop));
                window
                    .interrupted_at
                    .get_or_insert(at.clamp(window.trigger, window.end));
            }
            self.settle_preview_windows(false);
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

    fn discard(&mut self, id: RecordingId) -> EffectOutcome {
        let Some(mut active) = self.active.take().filter(|active| active.id == id) else {
            return EffectOutcome::Failed;
        };
        if active.successor {
            active.confirm_writer.take();
            self.sealing.push((None, active.stage.abandon_archive()));
            return EffectOutcome::Succeeded;
        }
        let incident = active
            .stage
            .archive_allocation()
            .expect("archive stager")
            .part
            .incident;
        if let Some(window) = self
            .preview_windows
            .iter_mut()
            .find(|window| window.incident == incident)
        {
            window.interrupted_at = Some(window.trigger);
        }
        self.settle_preview_windows(false);
        let media = active.media();
        // A superseded admission has no accepted recording. Fence the
        // publisher until the writer closes and retirement is registered.
        self.admitting.store(true, Ordering::Release);
        drop(active);
        let result = MediaProducer::new(&self.store).retire(media);
        self.admitting.store(false, Ordering::Release);
        if result.is_ok() {
            EffectOutcome::Succeeded
        } else {
            EffectOutcome::Failed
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
            self.settle_preview_windows(true);
            if let Some(active) = self.active.take() {
                self.sealing.push((None, active.stage.abandon_archive()));
            }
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
    use super::*;
    use crate::{
        orchestrator::{DesiredState, MediaCompletion, MediaEffect, Orchestrator},
        service::tests::Fixture,
    };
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
            recorder.start_recording(id, sec(1), &cancelled),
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
