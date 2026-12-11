use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SendError, SyncSender},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    camera::{
        Capture, CaptureError, CaptureEvent, CaptureSession, CaptureStatus, GraySample, MediaLease,
    },
    config::Settings,
    orchestrator::{EffectOutcome, IntentWrite, RecordingId, RecordingWriteError, SessionId},
    storage::{Incident, Storage, StorageError},
};

use super::{
    MEDIA_BATCH, POLL, Publication, PublicationProgress, PublicationStatus, Recorder,
    RecorderInput, RecorderStart, STATUS_REFRESH, WORKER_RETRY,
};

/// Each worker has a dedicated operation mailbox and a reserved terminal reply.
/// Ordinary media and transport work cannot occupy either slot.
pub(super) struct Worker<Q, R> {
    commands: SyncSender<Q>,
    reports: Receiver<R>,
}

pub(super) struct Port<Q, R> {
    pub(super) commands: Receiver<Q>,
    pub(super) reports: SyncSender<R>,
}

pub(super) fn worker<Q, R>() -> (Worker<Q, R>, Port<Q, R>) {
    worker_with_reports(1)
}

pub(super) fn worker_with_reports<Q, R>(capacity: usize) -> (Worker<Q, R>, Port<Q, R>) {
    let (commands, requests) = mpsc::sync_channel(1);
    let (replies, reports) = mpsc::sync_channel(capacity);
    (
        Worker { commands, reports },
        Port {
            commands: requests,
            reports: replies,
        },
    )
}

impl<Q, R> Worker<Q, R> {
    pub(super) fn send(&self, command: Q) {
        assert!(
            self.commands.try_send(command).is_ok(),
            "reserved worker command slot"
        );
    }

    pub(super) fn receive(&self) -> Option<R> {
        match self.reports.try_recv() {
            Ok(report) => Some(report),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => panic!("service worker exited unexpectedly"),
        }
    }
}

pub(super) type WriteResult = (IntentWrite, Result<(), StorageError>);

pub(super) fn storage(
    port: Port<IntentWrite, WriteResult>,
    mut storage: Storage,
    mut write: impl FnMut(&mut Storage, IntentWrite) -> Result<(), StorageError>,
    last_event: &Mutex<Option<Incident>>,
) {
    let mut refresh_at = Instant::now() + STATUS_REFRESH;
    loop {
        match port
            .commands
            .recv_timeout(refresh_at.saturating_duration_since(Instant::now()))
        {
            Ok(intent) => {
                let result = write(&mut storage, intent);
                if port.reports.send((intent, result)).is_err() {
                    break;
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
            Err(RecvTimeoutError::Timeout) => {
                if let Ok(incident) = storage.latest_incident() {
                    *last_event.lock().unwrap() = incident;
                }
                refresh_at = Instant::now() + STATUS_REFRESH;
            }
        }
    }
}

/// Nonblocking reads from the active session. Start and stop run on the source
/// worker. The coordinator is the single consumer while capture is running.
pub(super) trait SourceSession: Send {
    fn status(&self) -> CaptureStatus;
    fn elapsed(&self) -> Duration;
    fn first_video_ready_at(&self) -> Option<Duration>;
    fn take_event(&self) -> Option<CaptureEvent>;
    fn take_gray(&self) -> Option<GraySample>;
    fn take_unit(&self) -> Option<MediaLease>;
    fn stop(&mut self) -> Result<(), CaptureError>;
}

impl SourceSession for CaptureSession {
    fn status(&self) -> CaptureStatus {
        self.status()
    }
    fn elapsed(&self) -> Duration {
        self.elapsed()
    }
    fn first_video_ready_at(&self) -> Option<Duration> {
        self.first_video_ready_at()
    }
    fn take_event(&self) -> Option<CaptureEvent> {
        self.take_event()
    }
    fn take_gray(&self) -> Option<GraySample> {
        self.take_gray()
    }
    fn take_unit(&self) -> Option<MediaLease> {
        self.take_unit()
    }
    fn stop(&mut self) -> Result<(), CaptureError> {
        self.stop()
    }
}

pub(super) enum SourceOperation {
    Open(SessionId, Arc<AtomicBool>),
    Close(SessionId, Box<dyn SourceSession>),
}

pub(super) enum SourceReport {
    Opened(SessionId, Option<Box<dyn SourceSession>>),
    Closed(SessionId),
    CloseFailed(SessionId, Box<dyn SourceSession>),
}

pub(super) fn source(
    port: Port<SourceOperation, SourceReport>,
    settings: &Settings,
    mut start: impl FnMut(&mut Capture<'_>, &AtomicBool) -> Result<Box<dyn SourceSession>, CaptureError>,
    shutdown: &AtomicBool,
) {
    let mut capture = Capture::new(settings);
    while let Ok(command) = port.commands.recv() {
        let report = match command {
            SourceOperation::Open(id, cancelled) => {
                let source =
                    if cancelled.load(Ordering::Acquire) || shutdown.load(Ordering::Acquire) {
                        None
                    } else {
                        start(&mut capture, &cancelled).ok()
                    };
                if source.is_none() {
                    // A partial spawn can leave a source completing its own
                    // cleanup. Wait for its scratch owner before reporting.
                    while capture.has_active_session() {
                        thread::sleep(POLL);
                    }
                }
                SourceReport::Opened(id, source)
            }
            SourceOperation::Close(id, mut source) => {
                if source.stop().is_ok() {
                    drop(source);
                    SourceReport::Closed(id)
                } else {
                    SourceReport::CloseFailed(id, source)
                }
            }
        };
        if port.reports.send(report).is_err() {
            break;
        }
    }
}

pub(super) enum RecordOperation {
    Start(RecordingId, Duration, Arc<AtomicBool>),
    Finalize(RecordingId),
    Release(SessionId),
}

pub(super) enum RecordReport {
    Started(RecordingId, EffectOutcome),
    CapacityRejected(RecordingId),
    CapacityAvailable(RecordingId),
    WriteConfirmed(RecordingId),
    WriteFailed(RecordingId, RecordingWriteError),
    Finalized(RecordingId, EffectOutcome),
    Released(SessionId),
}

struct RecordingWrites {
    id: RecordingId,
    confirmed: bool,
    failed: bool,
}

pub(super) fn record(
    port: Port<RecordOperation, RecordReport>,
    units: Receiver<(SessionId, MediaLease)>,
    mut recorder: impl Recorder,
) {
    let mut active = None;
    let mut capacity_wait = None;
    loop {
        let report = match port.commands.recv_timeout(POLL) {
            Ok(RecordOperation::Start(id, triggered_at, cancelled)) => {
                capacity_wait = None;
                for (session, unit) in units.try_iter().take(MEDIA_BATCH) {
                    if cancelled.load(Ordering::Acquire) {
                        break;
                    }
                    let _ = recorder.observe(session, unit);
                }
                let result = if cancelled.load(Ordering::Acquire) {
                    RecorderStart::Cancelled
                } else {
                    recorder.start(id, triggered_at, &cancelled)
                };
                active = (result == RecorderStart::Started).then_some(RecordingWrites {
                    id,
                    confirmed: false,
                    failed: false,
                });
                match result {
                    RecorderStart::Started => RecordReport::Started(id, EffectOutcome::Succeeded),
                    RecorderStart::Failed => RecordReport::Started(id, EffectOutcome::Failed),
                    RecorderStart::Cancelled => RecordReport::Started(id, EffectOutcome::Cancelled),
                    RecorderStart::CapacityRejected => {
                        capacity_wait = Some((id, Instant::now() + WORKER_RETRY));
                        RecordReport::CapacityRejected(id)
                    }
                }
            }
            Ok(RecordOperation::Finalize(id)) => {
                // Ingress pauses during sealing. Drain accepted input unless
                // the recording has already failed a write.
                if observe_units(
                    &mut recorder,
                    units.try_iter(),
                    active.as_mut(),
                    &port.reports,
                )
                .is_err()
                {
                    break;
                }
                units.try_iter().for_each(drop);
                active = None;
                RecordReport::Finalized(id, recorder.finalize(id))
            }
            Ok(RecordOperation::Release(id)) => {
                capacity_wait = None;
                units.try_iter().for_each(drop);
                recorder.release(id);
                RecordReport::Released(id)
            }
            Err(RecvTimeoutError::Timeout) => {
                if observe_units(
                    &mut recorder,
                    units.try_iter().take(MEDIA_BATCH),
                    active.as_mut(),
                    &port.reports,
                )
                .is_err()
                {
                    break;
                }
                let Some((id, due)) = capacity_wait else {
                    continue;
                };
                if Instant::now() < due {
                    continue;
                }
                if !recorder.capacity_available(id.session()) {
                    capacity_wait = Some((id, Instant::now() + WORKER_RETRY));
                    continue;
                }
                capacity_wait = None;
                RecordReport::CapacityAvailable(id)
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };
        if port.reports.send(report).is_err() {
            break;
        }
    }
}

fn observe_units(
    recorder: &mut impl Recorder,
    units: impl Iterator<Item = (SessionId, MediaLease)>,
    mut active: Option<&mut RecordingWrites>,
    reports: &SyncSender<RecordReport>,
) -> Result<(), SendError<RecordReport>> {
    if active.as_ref().is_some_and(|recording| recording.failed) {
        return Ok(());
    }
    for (session, unit) in units {
        let result = recorder.observe(session, unit);
        let Some(recording) = active
            .as_deref_mut()
            .filter(|recording| recording.id.session() == session)
        else {
            continue;
        };
        match result {
            Ok(RecorderInput::Written) if !recording.confirmed => {
                recording.confirmed = true;
                reports.send(RecordReport::WriteConfirmed(recording.id))?;
            }
            Ok(_) => {}
            Err(error) => {
                recording.failed = true;
                reports.send(RecordReport::WriteFailed(recording.id, error))?;
                break;
            }
        }
    }
    Ok(())
}

pub(super) struct PublicationReport {
    pub(super) progress: PublicationProgress,
    pub(super) status: PublicationStatus,
}

pub(super) fn publish(
    port: Port<(), PublicationReport>,
    mut publication: impl Publication,
    shutdown: &AtomicBool,
) {
    while port.commands.recv().is_ok() {
        if shutdown.load(Ordering::Acquire) {
            // Keep the worker alive until the coordinator closes its mailbox.
            // Any in-flight part remains recoverable at its durable owner.
            continue;
        }
        let progress = publication.publish_next(shutdown);
        let status = publication.status(shutdown);
        if port
            .reports
            .send(PublicationReport { progress, status })
            .is_err()
        {
            break;
        }
    }
}
