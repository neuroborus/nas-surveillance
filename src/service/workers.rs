use std::{
    cell::Cell,
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SendError, SyncSender, TryRecvError},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    camera::{
        Capture, CaptureError, CaptureSession, CaptureStatus, GraySample, LeaseDrain, MediaLease,
        MediaObservation,
    },
    config::Settings,
    orchestrator::{EffectOutcome, IntentWrite, RecordingId, RecordingWriteError, SessionId},
    storage::{Incident, MediaStorage, Storage, StorageError},
};

use super::{
    CaptureEpoch, EventMedia, EventMediaKind, EventReader, MEDIA_BATCH, POLL, Publication,
    PublicationProgress, PublicationStatus, Recorder, RecorderInput, RecorderStart,
    RecordingAttempt, SelectionClock, WORKER_RETRY, events::EventUpdate,
};

/// Each worker has a dedicated operation mailbox and a reserved terminal reply.
/// Ordinary media and transport work cannot occupy either slot.
pub(super) struct Worker<Q, R> {
    commands: SyncSender<Q>,
    reports: Receiver<R>,
    // A worker that also waits on media sleeps on this signal between
    // commands, so each command wakes it.
    waker: Option<Arc<Wake>>,
}

/// A wakeup owned by one worker. Unlike the thread park token, blocking
/// calls made on the worker thread cannot consume it.
#[derive(Default)]
pub(super) struct Wake {
    state: Mutex<WakeState>,
    signal: Condvar,
}

#[derive(Default)]
struct WakeState {
    ready: bool,
    waiting: bool,
    // Fixtures stop a worker without relying on the notification under test.
    #[cfg(test)]
    interrupted: bool,
}

impl WakeState {
    fn interrupted(&self) -> bool {
        #[cfg(test)]
        return self.interrupted;
        #[cfg(not(test))]
        false
    }
}

impl Wake {
    pub(super) fn notify(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ready = true;
        self.signal.notify_one();
    }

    /// Wait until notified or until the tick elapses, then clear the wakeup.
    fn wait(&self, tick: Duration) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.waiting = true;
        let (mut state, _) = self
            .signal
            .wait_timeout_while(state, tick, |state| !state.ready && !state.interrupted())
            .unwrap_or_else(PoisonError::into_inner);
        state.ready = false;
        state.waiting = false;
    }

    /// End every current and later wait.
    #[cfg(test)]
    pub(super) fn interrupt(&self) {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .interrupted = true;
        self.signal.notify_all();
    }

    /// The worker is blocked in its wait with no wakeup pending.
    #[cfg(test)]
    pub(super) fn idle(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.waiting && !state.ready
    }
}

pub(super) struct Port<Q, R> {
    pub(super) commands: Receiver<Q>,
    pub(super) reports: SyncSender<R>,
}

pub(super) fn worker<Q, R>() -> (Worker<Q, R>, Port<Q, R>) {
    worker_with_capacity(1, 1)
}

pub(super) fn worker_with_capacity<Q, R>(
    capacity: usize,
    reports: usize,
) -> (Worker<Q, R>, Port<Q, R>) {
    let (commands, requests) = mpsc::sync_channel(capacity);
    let (replies, reports) = mpsc::sync_channel(reports);
    (
        Worker {
            commands,
            reports,
            waker: None,
        },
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
        self.wake();
    }

    pub(super) fn wake_on_send(&mut self, wake: Arc<Wake>) {
        self.waker = Some(wake);
    }

    /// Wake a waiting worker after handing it work outside the command slot.
    pub(super) fn wake(&self) {
        if let Some(wake) = &self.waker {
            wake.notify();
        }
    }

    pub(super) fn receive(&self) -> Option<R> {
        match self.reports.try_recv() {
            Ok(report) => Some(report),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(mpsc::TryRecvError::Disconnected) => panic!("service worker exited unexpectedly"),
        }
    }
}

pub(super) enum StorageOperation {
    Write(IntentWrite),
    History,
}

pub(super) enum StorageReport {
    Written(IntentWrite, Result<(), StorageError>),
    History(Result<Vec<Incident>, StorageError>),
}

pub(super) enum ServiceStorage {
    Standalone(Storage),
    Archive(Arc<Mutex<MediaStorage>>),
}

impl ServiceStorage {
    pub(super) fn access<T>(
        &mut self,
        f: impl FnOnce(&mut Storage) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        match self {
            Self::Standalone(store) => f(store),
            Self::Archive(store) => f(store.lock().map_err(|_| StorageError::Busy)?.storage_mut()),
        }
    }
}

pub(super) fn storage(
    port: Port<StorageOperation, StorageReport>,
    mut storage: ServiceStorage,
    mut write: impl FnMut(&mut Storage, IntentWrite) -> Result<(), StorageError>,
) {
    while let Ok(command) = port.commands.recv() {
        let report = match command {
            StorageOperation::Write(intent) => {
                StorageReport::Written(intent, storage.access(|store| write(store, intent)))
            }
            StorageOperation::History => {
                StorageReport::History(storage.access(|store| store.recent_incidents()))
            }
        };
        if port.reports.send(report).is_err() {
            break;
        }
    }
}

/// Nonblocking reads from the active session. Start and stop run on the source
/// worker. The coordinator is the single consumer while capture is running.
pub(super) trait SourceSession: Send {
    fn status(&self) -> CaptureStatus;
    fn elapsed(&self) -> Duration;
    fn video_publication_wait(&self) -> Duration {
        Duration::ZERO
    }
    fn first_video_ready_at(&self) -> Option<Duration>;
    fn observe_media(&self, limit: usize) -> MediaObservation;
    fn take_gray(&self) -> Option<GraySample>;
    #[cfg(test)]
    fn uses_qualified_video_fixture(&self) -> bool {
        false
    }
    fn take_unit(&self) -> Option<MediaLease>;
    fn set_manual_consumer(&self, _active: bool) {}
    fn quiesce(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError>;
    fn drain(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError>;
    fn stop(&mut self) -> Result<(), CaptureError>;
}

impl SourceSession for CaptureSession {
    fn status(&self) -> CaptureStatus {
        self.status()
    }
    fn elapsed(&self) -> Duration {
        self.elapsed()
    }
    fn video_publication_wait(&self) -> Duration {
        self.video_publication_wait()
    }
    fn first_video_ready_at(&self) -> Option<Duration> {
        self.first_video_ready_at()
    }
    fn observe_media(&self, limit: usize) -> MediaObservation {
        self.observe_media(limit)
    }
    fn take_gray(&self) -> Option<GraySample> {
        self.take_gray()
    }
    fn take_unit(&self) -> Option<MediaLease> {
        self.take_unit()
    }
    fn set_manual_consumer(&self, active: bool) {
        self.set_manual_consumer(active);
    }
    fn quiesce(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.quiesce(drain)
    }
    fn drain(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.drain(drain)
    }
    fn stop(&mut self) -> Result<(), CaptureError> {
        self.stop()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum SourceOwner {
    Surveillance(SessionId),
    Manual(u64),
}

#[derive(Clone, Copy)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(super) enum SourceMode {
    Surveillance,
    Snapshot,
    Clip,
}

pub(super) enum SourceOperation {
    Open(SourceOwner, SourceMode, Arc<AtomicBool>),
    Close(SourceOwner, Box<dyn SourceSession>),
    Quiesce(SessionId, Box<dyn SourceSession>, Arc<LeaseDrain>),
}

pub(super) enum SourceReport {
    Opened(SourceOwner, Result<Box<dyn SourceSession>, CaptureError>),
    Closed(SourceOwner),
    CloseFailed(SourceOwner, Box<dyn SourceSession>),
}

impl SourceReport {
    pub(super) fn owner(&self) -> SourceOwner {
        match self {
            Self::Opened(owner, _) | Self::Closed(owner) | Self::CloseFailed(owner, _) => *owner,
        }
    }
}

pub(super) fn source(
    port: Port<SourceOperation, SourceReport>,
    settings: &Settings,
    checked: Option<&crate::storage::StoragePreflight>,
    mut start: impl FnMut(
        &mut Capture<'_>,
        SourceMode,
        &Arc<AtomicBool>,
    ) -> Result<Box<dyn SourceSession>, CaptureError>,
    shutdown: &AtomicBool,
) {
    let mut capture = Capture::with_checked_storage(settings, checked);
    while let Ok(command) = port.commands.recv() {
        let report = match command {
            SourceOperation::Open(id, mode, cancelled) => {
                let source =
                    if cancelled.load(Ordering::Acquire) || shutdown.load(Ordering::Acquire) {
                        Err(CaptureError::Cancelled)
                    } else {
                        start(&mut capture, mode, &cancelled)
                    };
                if source.is_err() {
                    // A partial spawn can leave a source completing its own
                    // cleanup. Wait for its scratch owner before reporting.
                    while capture.has_active_session() {
                        thread::sleep(POLL);
                    }
                }
                SourceReport::Opened(id, source)
            }
            SourceOperation::Close(id, mut source) => close_report(id, source.stop(), source),
            SourceOperation::Quiesce(id, mut source, drain) => {
                let result = if drain.sources_stopped() {
                    Ok(())
                } else {
                    source
                        .quiesce(&drain)
                        .inspect(|()| drain.mark_sources_stopped())
                };
                let result = result.and_then(|()| source.drain(&drain));
                close_report(SourceOwner::Surveillance(id), result, source)
            }
        };
        if port.reports.send(report).is_err() {
            break;
        }
    }
}

fn close_report(
    owner: SourceOwner,
    result: Result<(), CaptureError>,
    source: Box<dyn SourceSession>,
) -> SourceReport {
    if result.is_ok() {
        drop(source);
        SourceReport::Closed(owner)
    } else {
        SourceReport::CloseFailed(owner, source)
    }
}

pub(super) enum RecordOperation {
    Begin(SessionId, CaptureEpoch, Duration, Arc<SelectionClock>),
    Start(RecordingAttempt, Arc<AtomicBool>),
    Finalize {
        id: RecordingId,
        through: Duration,
        interrupted: bool,
        stopping: Arc<AtomicBool>,
    },
    Confirm(RecordingAttempt),
    Discard(RecordingAttempt),
    Release(SessionId),
}

pub(super) enum RecordReport {
    Started(RecordingAttempt, EffectOutcome),
    Discarded(RecordingAttempt),
    CapacityRejected(RecordingAttempt),
    CapacityAvailable(RecordingAttempt),
    Rollover(RecordingId, super::RecorderRollover),
    WriteConfirmed(RecordingId),
    WriteFailed(RecordingId, RecordingWriteError),
    Finalized(RecordingId, EffectOutcome),
    SealSettled(RecordingId, bool, EffectOutcome),
    Released(SessionId),
}

struct RecordingWrites {
    id: RecordingId,
    confirmed: bool,
    failed: bool,
}

impl RecordingWrites {
    fn report(
        &mut self,
        result: Result<RecorderInput, RecordingWriteError>,
        reports: &SyncSender<RecordReport>,
    ) -> Result<(), SendError<RecordReport>> {
        match result {
            Ok(RecorderInput::Written) if !self.confirmed => {
                self.confirmed = true;
                reports.send(RecordReport::WriteConfirmed(self.id))
            }
            Err(error) if !self.failed => {
                self.failed = true;
                reports.send(RecordReport::WriteFailed(self.id, error))
            }
            _ => Ok(()),
        }
    }
}

pub(super) fn record(
    port: Port<RecordOperation, RecordReport>,
    units: Receiver<(SessionId, MediaLease)>,
    recorder: impl Recorder,
    shutdown: &AtomicBool,
    wake: &Wake,
) {
    record_with_tick(port, units, recorder, shutdown, wake, POLL);
}

/// Take one media batch. A full batch marks a backlog so the rest drains
/// without waiting for a wakeup or the next tick.
fn batch<'a>(
    units: &'a Receiver<(SessionId, MediaLease)>,
    backlog: &'a Cell<bool>,
) -> impl Iterator<Item = (SessionId, MediaLease)> + 'a {
    let mut taken = 0;
    units.try_iter().take(MEDIA_BATCH).inspect(move |_| {
        taken += 1;
        if taken == MEDIA_BATCH {
            backlog.set(true);
        }
    })
}

/// Commands keep priority. A media backlog drains next; otherwise commands
/// and forwarded media wake the worker. The tick remains the existing
/// deadline for cancellation flags, retry timers and seal readiness.
fn next_command<Q>(
    commands: &Receiver<Q>,
    wake: &Wake,
    backlog: &Cell<bool>,
    tick: Duration,
) -> Result<Q, RecvTimeoutError> {
    let received = |result| match result {
        Ok(command) => Some(Ok(command)),
        Err(TryRecvError::Empty) => None,
        Err(TryRecvError::Disconnected) => Some(Err(RecvTimeoutError::Disconnected)),
    };
    if let Some(command) = received(commands.try_recv()) {
        return command;
    }
    if !backlog.take() {
        wake.wait(tick);
    }
    received(commands.try_recv()).unwrap_or(Err(RecvTimeoutError::Timeout))
}

pub(super) fn record_with_tick(
    port: Port<RecordOperation, RecordReport>,
    units: Receiver<(SessionId, MediaLease)>,
    mut recorder: impl Recorder,
    shutdown: &AtomicBool,
    wake: &Wake,
    tick: Duration,
) {
    let backlog = Cell::new(false);
    let mut active = None;
    let mut awaiting_retry = None;
    let mut capacity_wait = None;
    loop {
        if let Some((id, committed, outcome)) = recorder.take_seal_settlement()
            && port
                .reports
                .send(RecordReport::SealSettled(id, committed, outcome))
                .is_err()
        {
            break;
        }
        let report = match next_command(&port.commands, wake, &backlog, tick) {
            Ok(RecordOperation::Begin(session, epoch, video_wait, selection)) => {
                recorder.begin_session(session, epoch, video_wait, selection);
                continue;
            }
            Ok(RecordOperation::Start(attempt, cancelled)) => {
                capacity_wait = None;
                let stopping =
                    || shutdown.load(Ordering::Acquire) || cancelled.load(Ordering::Acquire);
                for (session, unit) in batch(&units, &backlog) {
                    if stopping() {
                        break;
                    }
                    let _ = recorder.observe(session, unit);
                }
                let id = attempt.id;
                let result = if stopping() {
                    RecorderStart::Cancelled
                } else if let Some((parent, cut)) = attempt.parent {
                    recorder.start_successor(id, attempt.trigger.at, parent, cut, &cancelled)
                } else {
                    match recorder.start(id, attempt.trigger.at, &cancelled) {
                        RecorderStart::Failed | RecorderStart::CapacityRejected if stopping() => {
                            RecorderStart::Cancelled
                        }
                        result => result,
                    }
                };
                if result == RecorderStart::Started {
                    if attempt.retry {
                        awaiting_retry = Some(attempt);
                    } else {
                        active = Some(RecordingWrites {
                            id,
                            confirmed: false,
                            failed: false,
                        });
                    }
                }
                match result {
                    RecorderStart::Started => {
                        RecordReport::Started(attempt, EffectOutcome::Succeeded)
                    }
                    RecorderStart::Failed => RecordReport::Started(attempt, EffectOutcome::Failed),
                    RecorderStart::Cancelled => {
                        RecordReport::Started(attempt, EffectOutcome::Cancelled)
                    }
                    RecorderStart::CapacityRejected => {
                        capacity_wait = Some((attempt, Instant::now() + WORKER_RETRY, cancelled));
                        RecordReport::CapacityRejected(attempt)
                    }
                }
            }
            Ok(RecordOperation::Finalize {
                id,
                through,
                interrupted,
                stopping,
            }) => {
                recorder.prepare_seal(through, interrupted);
                loop {
                    if observe_units(
                        &mut recorder,
                        units.try_iter(),
                        active.as_mut(),
                        &port.reports,
                    )
                    .is_err()
                    {
                        return;
                    }
                    if recorder.seal_ready()
                        || stopping.load(Ordering::Acquire)
                        || active.as_ref().is_some_and(|active| active.failed)
                    {
                        break;
                    }
                    wake.wait(tick);
                }
                let result = recorder.finalize(id);
                if let Some(mut recording) = active.take()
                    && recording.report(recorder.poll(), &port.reports).is_err()
                {
                    break;
                }
                RecordReport::Finalized(id, result)
            }
            Ok(RecordOperation::Confirm(attempt)) => {
                assert_eq!(awaiting_retry.take(), Some(attempt));
                active = Some(RecordingWrites {
                    id: attempt.id,
                    confirmed: false,
                    failed: false,
                });
                continue;
            }
            Ok(RecordOperation::Discard(attempt)) => {
                assert_eq!(awaiting_retry.take(), Some(attempt));
                let _ = recorder.discard(attempt.id);
                RecordReport::Discarded(attempt)
            }
            Ok(RecordOperation::Release(id)) => {
                capacity_wait = None;
                units.try_iter().for_each(drop);
                recorder.release(id);
                RecordReport::Released(id)
            }
            Err(RecvTimeoutError::Timeout) if awaiting_retry.is_some() => continue,
            Err(RecvTimeoutError::Timeout) => {
                if observe_units(
                    &mut recorder,
                    batch(&units, &backlog),
                    active.as_mut(),
                    &port.reports,
                )
                .is_err()
                {
                    break;
                }
                let Some((attempt, due, cancelled)) = &mut capacity_wait else {
                    continue;
                };
                if shutdown.load(Ordering::Acquire) || cancelled.load(Ordering::Acquire) {
                    capacity_wait = None;
                    continue;
                }
                if Instant::now() < *due {
                    continue;
                }
                if !recorder.capacity_available(attempt.id.session()) {
                    *due = Instant::now() + WORKER_RETRY;
                    continue;
                }
                let attempt = *attempt;
                capacity_wait = None;
                RecordReport::CapacityAvailable(attempt)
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
        if let Some(recording) = active
            .as_deref_mut()
            .filter(|recording| recording.id.session() == session)
        {
            recording.report(result, reports)?;
            if recording.failed {
                return Ok(());
            }
        }
    }
    let progress = recorder.poll();
    if let Some(recording) = active {
        recording.report(progress, reports)?;
        if let Some(disposition) = recorder.take_rollover() {
            reports.send(RecordReport::Rollover(recording.id, disposition))?;
        }
    }

    Ok(())
}

pub(super) enum PublicationOperation {
    Poll,
    Snapshot,
    Inspect(Vec<Incident>),
    Open(EventMedia),
}

pub(super) enum PublicationReport {
    Polled(PublicationProgress, Option<EventUpdate>),
    Snapshot(PublicationStatus, Option<Option<Incident>>),
    Inspected(Vec<(Incident, super::EventAvailability)>),
    Opened(std::io::Result<Option<EventReader>>),
}

pub(super) fn publish(
    port: Port<PublicationOperation, PublicationReport>,
    mut publication: impl Publication,
    shutdown: &AtomicBool,
) {
    while let Ok(command) = port.commands.recv() {
        let report = match command {
            PublicationOperation::Poll => {
                if shutdown.load(Ordering::Acquire) {
                    continue;
                }
                let progress = publication.publish_next(shutdown);
                let event = if shutdown.load(Ordering::Acquire) {
                    None
                } else {
                    publication.take_ready_event(shutdown).and_then(|ready| {
                        let availability =
                            publication.event_availability(ready.incident.id, shutdown);
                        let announced = match ready.kind {
                            EventMediaKind::Preview => availability.preview_revision.is_some(),
                            EventMediaKind::Recording => availability.recording.is_some(),
                        };
                        announced.then_some(EventUpdate {
                            ready,
                            availability: publication.automatic_availability(availability),
                        })
                    })
                };
                PublicationReport::Polled(progress, event)
            }
            PublicationOperation::Snapshot => PublicationReport::Snapshot(
                publication.status(shutdown),
                publication.last_ready_event(shutdown),
            ),
            PublicationOperation::Inspect(incidents) => {
                let mut events = Vec::with_capacity(incidents.len());
                for incident in incidents {
                    if shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    events.push((
                        incident,
                        publication.event_availability(incident.id, shutdown),
                    ));
                }
                PublicationReport::Inspected(events)
            }
            PublicationOperation::Open(media) => {
                let result = if shutdown.load(Ordering::Acquire) {
                    Ok(None)
                } else {
                    publication.open_event_reader(media, shutdown)
                };
                PublicationReport::Opened(result)
            }
        };
        if port.reports.send(report).is_err() {
            break;
        }
    }
}
