use std::{
    cell::Cell,
    collections::VecDeque,
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError},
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
    RecordingAttempt, SelectionClock, StartProgress, WORKER_RETRY, events::EventUpdate,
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

impl std::task::Wake for Wake {
    fn wake(self: Arc<Self>) {
        self.notify();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notify();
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
    /// A gated successor retry waits for confirmation before its writer
    /// initializes storage.
    ConfirmRequested(RecordingAttempt),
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

/// Reports wait here in order instead of blocking ingress on the coordinator.
/// Each command, recording and settlement adds at most a fixed number.
struct Outbox<'a> {
    reports: &'a SyncSender<RecordReport>,
    queued: VecDeque<RecordReport>,
}

impl Outbox<'_> {
    fn post(&mut self, report: RecordReport) {
        self.queued.push_back(report);
    }

    fn flush(&mut self) -> Result<(), ()> {
        while let Some(report) = self.queued.pop_front() {
            match self.reports.try_send(report) {
                Ok(()) => {}
                Err(TrySendError::Full(report)) => {
                    self.queued.push_front(report);
                    break;
                }
                Err(TrySendError::Disconnected(_)) => return Err(()),
            }
        }
        Ok(())
    }
}

struct RecordingWrites {
    id: RecordingId,
    confirmed: bool,
    failed: bool,
}

impl RecordingWrites {
    fn new(id: RecordingId) -> Self {
        Self {
            id,
            confirmed: false,
            failed: false,
        }
    }

    fn report(&mut self, result: Result<RecorderInput, RecordingWriteError>, outbox: &mut Outbox) {
        match result {
            Ok(RecorderInput::Written) if !self.confirmed => {
                self.confirmed = true;
                outbox.post(RecordReport::WriteConfirmed(self.id));
            }
            Err(error) if !self.failed => {
                self.failed = true;
                outbox.post(RecordReport::WriteFailed(self.id, error));
            }
            _ => {}
        }
    }
}

/// Archive work the recorder left pending while ingress keeps draining.
enum Transition {
    Starting {
        attempt: RecordingAttempt,
        cancelled: Arc<AtomicBool>,
        confirmation: Confirmation,
        // The coordinator discarded the attempt. It retires once the
        // archive owner hands back its custody.
        discarded: bool,
    },
    Finalizing {
        id: RecordingId,
        stopping: Arc<AtomicBool>,
        begun: bool,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Confirmation {
    Unrequested,
    Requested,
    Confirmed,
}

#[derive(Default)]
struct Recording {
    active: Option<RecordingWrites>,
    awaiting_retry: Option<RecordingAttempt>,
    capacity_wait: Option<(RecordingAttempt, Instant, Arc<AtomicBool>)>,
}

impl Recording {
    fn started(
        &mut self,
        attempt: RecordingAttempt,
        result: RecorderStart,
        cancelled: Arc<AtomicBool>,
    ) -> RecordReport {
        if result == RecorderStart::Started {
            // A retry still waits for the coordinator to accept its success.
            if attempt.retry {
                self.awaiting_retry = Some(attempt);
            } else {
                self.active = Some(RecordingWrites::new(attempt.id));
            }
        }
        match result {
            RecorderStart::Started => RecordReport::Started(attempt, EffectOutcome::Succeeded),
            RecorderStart::Failed => RecordReport::Started(attempt, EffectOutcome::Failed),
            RecorderStart::Cancelled => RecordReport::Started(attempt, EffectOutcome::Cancelled),
            RecorderStart::CapacityRejected => {
                self.capacity_wait = Some((attempt, Instant::now() + WORKER_RETRY, cancelled));
                RecordReport::CapacityRejected(attempt)
            }
        }
    }

    fn discard(&mut self, recorder: &mut impl Recorder, attempt: RecordingAttempt) {
        let current = self
            .awaiting_retry
            .take_if(|retry| *retry == attempt)
            .is_some()
            || self
                .active
                .take_if(|active| active.id == attempt.id)
                .is_some();
        if current {
            let _ = recorder.discard(attempt.id);
        }
    }
}

pub(super) fn record(
    port: Port<RecordOperation, RecordReport>,
    units: Receiver<(SessionId, MediaLease)>,
    recorder: impl Recorder,
    shutdown: &AtomicBool,
    wake: &Arc<Wake>,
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

/// Commands keep priority. A media backlog drains next; otherwise commands,
/// forwarded media and archive-owner completions wake the worker. The tick remains the existing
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
    wake: &Arc<Wake>,
    tick: Duration,
) {
    recorder.wake_on_completion(Arc::clone(wake).into());
    let backlog = Cell::new(false);
    let mut outbox = Outbox {
        reports: &port.reports,
        queued: VecDeque::new(),
    };
    let mut recording = Recording::default();
    let mut transition = None;
    // A command that arrived while a transition settles runs after it.
    let mut held = None;
    loop {
        if outbox.flush().is_err() {
            break;
        }
        if outbox.queued.is_empty()
            && let Some((id, committed, outcome)) = recorder.take_seal_settlement()
        {
            outbox.post(RecordReport::SealSettled(id, committed, outcome));
            continue;
        }
        if let Some(pending) = &mut transition {
            if advance(
                pending,
                &mut recorder,
                &units,
                &backlog,
                &mut recording,
                &mut outbox,
                shutdown,
            ) {
                transition = None;
                continue;
            }
            let command = if held.is_some() {
                if !backlog.take() {
                    wake.wait(tick);
                }
                None
            } else {
                match next_command(&port.commands, wake, &backlog, tick) {
                    Ok(command) => Some(command),
                    Err(RecvTimeoutError::Timeout) => None,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            };
            let Transition::Starting {
                attempt,
                confirmation,
                discarded,
                ..
            } = pending
            else {
                held = held.or(command);
                continue;
            };
            match command {
                Some(RecordOperation::Confirm(confirmed)) => {
                    if confirmed == *attempt && *confirmation == Confirmation::Requested {
                        recorder.confirm_start();
                        *confirmation = Confirmation::Confirmed;
                    }
                }
                Some(RecordOperation::Discard(superseded)) if superseded == *attempt => {
                    // Release the gate now. The attempt retires with its
                    // custody when the archive owner completes.
                    let _ = recorder.discard(superseded.id);
                    *discarded = true;
                }
                Some(RecordOperation::Discard(superseded)) => {
                    recording.discard(&mut recorder, superseded);
                    outbox.post(RecordReport::Discarded(superseded));
                }
                command => held = held.or(command),
            }
            continue;
        }
        let command = match held.take() {
            Some(command) => Ok(command),
            None => next_command(&port.commands, wake, &backlog, tick),
        };
        let report = match command {
            Ok(RecordOperation::Begin(session, epoch, video_wait, selection)) => {
                recorder.begin_session(session, epoch, video_wait, selection);
                continue;
            }
            Ok(RecordOperation::Start(attempt, cancelled)) => {
                recording.capacity_wait = None;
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
                    Some(RecorderStart::Cancelled)
                } else if let Some((parent, cut)) = attempt.parent {
                    recorder.begin_successor(id, attempt.trigger.at, parent, cut, &cancelled)
                } else {
                    recorder.begin_start(id, attempt.trigger.at, &cancelled)
                };
                let Some(result) = result else {
                    transition = Some(Transition::Starting {
                        attempt,
                        cancelled,
                        confirmation: Confirmation::Unrequested,
                        discarded: false,
                    });
                    continue;
                };
                let result = initial_cancellation(attempt, result, stopping());
                recording.started(attempt, result, cancelled)
            }
            Ok(RecordOperation::Finalize {
                id,
                through,
                interrupted,
                stopping,
            }) => {
                recorder.prepare_seal(through, interrupted);
                transition = Some(Transition::Finalizing {
                    id,
                    stopping,
                    begun: false,
                });
                continue;
            }
            Ok(RecordOperation::Confirm(attempt)) => {
                if recording
                    .awaiting_retry
                    .take_if(|retry| *retry == attempt)
                    .is_some()
                {
                    recorder.confirm_start();
                    recording.active = Some(RecordingWrites::new(attempt.id));
                }
                continue;
            }
            Ok(RecordOperation::Discard(attempt)) => {
                recording.discard(&mut recorder, attempt);
                RecordReport::Discarded(attempt)
            }
            Ok(RecordOperation::Release(id)) => {
                recording.capacity_wait = None;
                units.try_iter().for_each(drop);
                recorder.release(id);
                RecordReport::Released(id)
            }
            Err(RecvTimeoutError::Timeout) if recording.awaiting_retry.is_some() => {
                // Keep ingress in bounded history until the coordinator
                // accepts or discards the retry.
                for (session, unit) in batch(&units, &backlog) {
                    let _ = recorder.observe(session, unit);
                }
                continue;
            }
            Err(RecvTimeoutError::Timeout) => {
                observe_units(
                    &mut recorder,
                    batch(&units, &backlog),
                    recording.active.as_mut(),
                    &mut outbox,
                );
                let Some((attempt, due, cancelled)) = &mut recording.capacity_wait else {
                    continue;
                };
                if shutdown.load(Ordering::Acquire) || cancelled.load(Ordering::Acquire) {
                    recording.capacity_wait = None;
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
                recording.capacity_wait = None;
                RecordReport::CapacityAvailable(attempt)
            }
            Err(RecvTimeoutError::Disconnected) => break,
        };
        outbox.post(report);
    }
}

/// A failed initial admission raced by cancellation reports cancellation.
fn initial_cancellation(
    attempt: RecordingAttempt,
    result: RecorderStart,
    stopping: bool,
) -> RecorderStart {
    match result {
        RecorderStart::Failed | RecorderStart::CapacityRejected
            if stopping && attempt.parent.is_none() =>
        {
            RecorderStart::Cancelled
        }
        result => result,
    }
}

/// Drain ingress into bounded history and settle a pending transition.
/// Return whether it completed.
fn advance(
    transition: &mut Transition,
    recorder: &mut impl Recorder,
    units: &Receiver<(SessionId, MediaLease)>,
    backlog: &Cell<bool>,
    recording: &mut Recording,
    outbox: &mut Outbox,
    shutdown: &AtomicBool,
) -> bool {
    match transition {
        Transition::Starting {
            attempt,
            cancelled,
            confirmation,
            discarded,
        } => {
            observe_units(recorder, batch(units, backlog), None, outbox);
            let stopping =
                *discarded || shutdown.load(Ordering::Acquire) || cancelled.load(Ordering::Acquire);
            match recorder.poll_start(stopping) {
                StartProgress::Pending => false,
                StartProgress::AwaitingConfirmation => {
                    if *confirmation == Confirmation::Unrequested {
                        *confirmation = Confirmation::Requested;
                        outbox.post(RecordReport::ConfirmRequested(*attempt));
                    }
                    false
                }
                StartProgress::Settled(result) if *discarded => {
                    // A start that won the race retires like an accepted one.
                    if result == RecorderStart::Started {
                        let _ = recorder.discard(attempt.id);
                    }
                    outbox.post(RecordReport::Discarded(*attempt));
                    true
                }
                StartProgress::Settled(result) => {
                    let result = initial_cancellation(*attempt, result, stopping);
                    let report = recording.started(*attempt, result, Arc::clone(cancelled));
                    outbox.post(report);
                    true
                }
            }
        }
        Transition::Finalizing {
            id,
            stopping,
            begun,
        } => {
            // Once the seal begins the recording is closed, so a write
            // failure no longer stops leases reaching bounded history.
            let active = if *begun {
                None
            } else {
                recording.active.as_mut()
            };
            observe_units(recorder, units.try_iter(), active, outbox);
            let outcome = if *begun {
                recorder.poll_finalize(
                    stopping.load(Ordering::Acquire) || shutdown.load(Ordering::Acquire),
                )
            } else if recorder.seal_ready()
                || stopping.load(Ordering::Acquire)
                || recording
                    .active
                    .as_ref()
                    .is_some_and(|active| active.failed)
            {
                *begun = true;
                recorder.begin_finalize(*id)
            } else {
                None
            };
            let Some(outcome) = outcome else {
                return false;
            };
            if let Some(mut active) = recording.active.take() {
                active.report(recorder.take_final_progress(), outbox);
            }
            outbox.post(RecordReport::Finalized(*id, outcome));
            true
        }
    }
}

fn observe_units(
    recorder: &mut impl Recorder,
    units: impl Iterator<Item = (SessionId, MediaLease)>,
    mut active: Option<&mut RecordingWrites>,
    outbox: &mut Outbox,
) {
    if active.as_ref().is_some_and(|recording| recording.failed) {
        return;
    }
    for (session, unit) in units {
        let result = recorder.observe(session, unit);
        if let Some(recording) = active
            .as_deref_mut()
            .filter(|recording| recording.id.session() == session)
        {
            recording.report(result, outbox);
            if recording.failed {
                return;
            }
        }
    }
    let progress = recorder.poll();
    if let Some(recording) = active {
        recording.report(progress, outbox);
        if let Some(disposition) = recorder.take_rollover() {
            outbox.post(RecordReport::Rollover(recording.id, disposition));
        }
    }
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
