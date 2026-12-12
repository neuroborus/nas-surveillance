//! Automatic staging and publication adapters for the assembled service.

use std::{
    fs::File,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use crate::{
    camera::{MediaLease, queue_limits},
    config::Settings,
    encoding::AAC_SAMPLES,
    orchestrator::{EffectOutcome, RecordingId, RecordingWriteError, SessionId},
    recording::{
        ArchivePublication, ArchiveStageError, ArchiveStageRequest, PartStager, RecordingMonitor,
        StageLossReason, publish_archive,
    },
    storage::{
        EventPartId, Incident, IncidentId, MediaError, MediaId, MediaProducer, MediaStorage,
        ReadyMedia, RecordingLimits, RecordingStart, RecoveryTransition,
    },
};

use super::{
    CaptureEpoch, EventAvailability, EventMedia, EventMediaKind, FinalizedRecording, Publication,
    PublicationProgress, PublicationStatus, ReadyEvent, Recorder, RecorderInput, RecorderStart,
    SelectionClock, unix_ms,
};

pub(super) fn ports(
    settings: Arc<Settings>,
    store: Arc<Mutex<MediaStorage>>,
) -> (impl Recorder, impl Publication) {
    // The recorder is the only service admission owner. Fence discovery from
    // allocation through writer registration, when no writer claim exists yet.
    let admitting = Arc::new(AtomicBool::new(false));
    (
        ArchiveRecorder {
            limits: recording_limits(&settings),
            settings: Arc::clone(&settings),
            store: Arc::clone(&store),
            admitting: Arc::clone(&admitting),
            session: None,
            active: None,
            final_progress: None,
        },
        ArchivePublisher {
            settings,
            store,
            admitting,
            after: None,
            before: None,
            snapshot_io_error: false,
            delivery_count: DeliveryCount::default(),
            ready: None,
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

fn write_error(error: MediaError) -> RecordingWriteError {
    match error {
        MediaError::Pressure => RecordingWriteError::StorageFull,
        _ => RecordingWriteError::WriteFailed,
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
    cap: Duration,
    seal: Option<Duration>,
    interrupted: bool,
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

struct ArchiveRecorder {
    settings: Arc<Settings>,
    store: Arc<Mutex<MediaStorage>>,
    admitting: Arc<AtomicBool>,
    limits: RecordingLimits,
    session: Option<Ingress>,
    active: Option<Active>,
    final_progress: Option<Result<RecorderInput, RecordingWriteError>>,
}

impl Recorder for ArchiveRecorder {
    fn begin_session(
        &mut self,
        id: SessionId,
        epoch: CaptureEpoch,
        video_wait: Duration,
        selection: Arc<SelectionClock>,
    ) {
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
        if let Some(progress) = self.final_progress.take() {
            return progress;
        }
        let Some(session) = &mut self.session else {
            return Ok(RecorderInput::Buffered);
        };
        let now = session.epoch.elapsed();
        let Some(active) = &mut self.active else {
            session.history.settle_ingress(now, false);
            return Ok(RecorderInput::Buffered);
        };
        let through = active.seal.unwrap_or_else(|| {
            session
                .selection
                .through()
                .clamp(active.trigger, active.cap)
        });
        session.history.settle_ingress(
            if active.interrupted { through } else { now },
            active.interrupted,
        );
        active.through = active.through.max(through);
        let loss = active
            .stage
            .collect(&session.history, active.through)
            .map_err(|_| RecordingWriteError::WriteFailed)?;
        if let Some(loss) = loss {
            return Err(match loss.reason {
                StageLossReason::ReservationFull => RecordingWriteError::StorageFull,
                _ => RecordingWriteError::WriteFailed,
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
        let stage = PartStager::start_archive(
            id,
            &session.history,
            trigger,
            &producer,
            ArchiveStageRequest {
                start: RecordingStart::Incident { triggered_at_ms },
                limits: self.limits,
                now_ms,
                queue_slots: queue_limits(&self.settings)
                    .into_iter()
                    .sum::<usize>()
                    .min(1024),
            },
        );
        if cancelled.load(Ordering::Acquire)
            && let Ok(stage) = stage
        {
            let media = stage.archive_allocation().expect("archive stager").media;
            drop(stage);
            let _ = producer.retire_at(media, now_ms);
            self.admitting.store(false, Ordering::Release);
            return RecorderStart::Cancelled;
        }
        self.admitting.store(false, Ordering::Release);
        let stage = match stage {
            Ok(stage) => stage,
            Err(_) if cancelled.load(Ordering::Acquire) => return RecorderStart::Cancelled,
            Err(ArchiveStageError::Storage(MediaError::Pressure)) => {
                return RecorderStart::CapacityRejected;
            }
            Err(_) => return RecorderStart::Failed,
        };
        let config = self.settings.recording();
        let cap = trigger.saturating_sub(Duration::from_secs(config.pre_roll_seconds.into()))
            + Duration::from_secs(config.max_recording_seconds.into());
        self.active = Some(Active {
            id,
            stage,
            through: trigger,
            written: false,
            cap,
            trigger,
            seal: None,
            interrupted: false,
        });
        // A successful admission that raced cancellation still owns a grant.
        // Return it to the core so it takes the normal finalize/release path.
        RecorderStart::Started
    }

    fn capacity_available(&mut self, _: SessionId) -> bool {
        // After the worker backoff, recheck through retention-first admission.
        // A rejected probe allocates neither a slot nor an incident.
        true
    }

    fn prepare_seal(&mut self, through: Duration, interrupted: bool) {
        if let Some(active) = &mut self.active {
            active.seal = Some(through.clamp(active.through, active.cap));
            active.interrupted = interrupted;
        }
    }

    fn seal_ready(&self) -> bool {
        self.active
            .as_ref()
            .is_none_or(|active| active.interrupted || active.stage.ready_to_seal())
    }

    fn finalize(&mut self, id: RecordingId) -> EffectOutcome {
        let Some(active) = self.active.take().filter(|active| active.id == id) else {
            return EffectOutcome::Failed;
        };
        let through = active.seal.expect("seal prepared by worker");
        let epoch = self.session.as_ref().expect("active ingress").epoch;
        let Some(closed_ms) = epoch.unix_ms(through) else {
            return EffectOutcome::Failed;
        };
        let cap_ns = i64::from(self.settings.recording().max_recording_seconds) * 1_000_000_000;
        let media = active.media();
        let producer = MediaProducer::new(&self.store);
        if let Err(error) = producer.set_handoff_closure(media, cap_ns, closed_ms) {
            self.final_progress = Some(Err(write_error(error)));
            return EffectOutcome::Failed;
        }
        // Keep discovery from crossing the writer-close boundary before
        // observing the first committed write.
        self.admitting.store(true, Ordering::Release);
        let result = active.stage.seal_archive(Some(through));
        self.final_progress = Some(match result {
            Ok(_) if !active.written && has_committed_media(&self.store, media) => {
                Ok(RecorderInput::Written)
            }
            Ok(_) => Ok(RecorderInput::Buffered),
            Err(ArchiveStageError::Storage(error)) => Err(write_error(error)),
            Err(ArchiveStageError::Stage(_)) => Err(RecordingWriteError::WriteFailed),
        });
        self.admitting.store(false, Ordering::Release);
        if result.is_ok() {
            EffectOutcome::Succeeded
        } else {
            EffectOutcome::Failed
        }
    }

    fn discard(&mut self, id: RecordingId) -> EffectOutcome {
        let Some(active) = self.active.take().filter(|active| active.id == id) else {
            return EffectOutcome::Failed;
        };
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

    fn release(&mut self, id: SessionId) {
        if self
            .session
            .as_ref()
            .is_some_and(|session| session.id == id)
        {
            self.active = None;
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

struct ArchivePublisher {
    settings: Arc<Settings>,
    store: Arc<Mutex<MediaStorage>>,
    admitting: Arc<AtomicBool>,
    after: Option<MediaId>,
    before: Option<(IncidentId, Option<EventPartId>)>,
    snapshot_io_error: bool,
    delivery_count: DeliveryCount,
    ready: Option<ReadyEvent>,
}

impl ArchivePublisher {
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
        let page = {
            let store = self
                .store
                .lock()
                .map_err(|_| crate::storage::StorageError::Busy)?;
            if self.admitting.load(Ordering::Acquire) || shutdown.load(Ordering::Acquire) {
                return Ok(PublicationProgress::Idle);
            }
            match store.handoff_work_after(self.after) {
                Err(MediaError::State(crate::storage::StorageError::Busy)) => {
                    return Ok(PublicationProgress::Idle);
                }
                page => page?,
            }
        };
        if page.is_empty() {
            self.after = None;
            return Ok(PublicationProgress::Idle);
        }
        for (id, transition) in page {
            self.after = Some(id);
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
            return Ok(match publish_archive(&producer, id, &self.settings, now) {
                Ok(ArchivePublication::Accepted { ready: true, .. }) => {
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
                Ok(ArchivePublication::NoPlayablePrefix) => PublicationProgress::Accepted,
                Ok(ArchivePublication::Accepted { ready: false, .. }) | Err(_) => {
                    PublicationProgress::Retry
                }
            });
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

    fn open_event_media(
        &mut self,
        requested: EventMedia,
        shutdown: &AtomicBool,
    ) -> io::Result<Option<File>> {
        let query = || {
            self.event_media(requested.event, Some(requested.revision))
                .map_err(io::Error::other)
        };
        let mut media = query()?;
        let Some(media) = media.pop() else {
            return Ok(None);
        };
        if shutdown.load(Ordering::Acquire)
            || media.preview != (requested.kind == EventMediaKind::Preview)
        {
            return Ok(None);
        }
        let file = media.open().map_err(io::Error::other)?;
        if file.is_none() || shutdown.load(Ordering::Acquire) || query()?.is_empty() {
            return Ok(None);
        }
        Ok(file)
    }
}
