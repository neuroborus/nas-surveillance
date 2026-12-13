//! Transport-independent control and media lifecycle decisions.

use std::time::Duration;

const RETRY_BACKOFF_MS: [u64; 3] = [100, 200, 400];

/// A transport-neutral actor identifier. Zero is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActorId(pub u64);

/// A transport-neutral route identifier. Zero is invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteId(pub u64);

/// Origin asserted by a trusted control adapter after verifying the request.
/// An adapter must leave an unverified identifier absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlOrigin {
    pub actor: Option<ActorId>,
    pub route: Option<RouteId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Arm,
    Disarm,
    Status,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Denial {
    MissingActor,
    InvalidActor,
    MissingRoute,
    InvalidRoute,
    Unauthorized,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DesiredState {
    Disarmed,
    Armed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActualState {
    Disarmed,
    Initializing,
    Armed,
    StartingRecording,
    Recording,
    Finalizing,
    Stopping,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdapterAvailability {
    Unavailable,
    Available,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    pub desired: DesiredState,
    pub actual: ActualState,
    pub adapter: AdapterAvailability,
    pub last_media_failure: Option<MediaFailure>,
    pub recording_write_failure: Option<RecordingWriteError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlResult {
    Denied(Denial),
    Busy,
    Status(Status),
    Acknowledged(DesiredState),
    WriteIntent(IntentWrite),
}

/// A pending storage effect. Report success only after committing `desired()`.
/// On failure the storage adapter must preserve the previous stored value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IntentWrite {
    operation: u64,
    desired: DesiredState,
}

impl IntentWrite {
    pub fn desired(self) -> DesiredState {
        self.desired
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntentCompletion {
    Acknowledged {
        desired: DesiredState,
        media: Option<MediaEffect>,
    },
    WriteFailed,
}

/// Opaque identifier for one attempt to acquire and own media resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionId(u64);

impl SessionId {
    pub(crate) fn persisted(self) -> i64 {
        self.0.cast_signed()
    }

    pub(crate) fn restore(value: i64) -> Self {
        Self(value.cast_unsigned())
    }
}

/// Opaque identifier for the single retry timer following a failed session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RetryId(SessionId);

/// Opaque identifier for one recording operation within a media session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RecordingId {
    session: SessionId,
    operation: u64,
}

impl RecordingId {
    pub fn session(self) -> SessionId {
        self.session
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaEffect {
    Acquire(SessionId),
    CancelAcquisition(SessionId),
    ScheduleRetry { retry: RetryId, delay: Duration },
    CancelRetry(RetryId),
    StartRecording(RecordingId),
    CancelRecordingStart(RecordingId),
    Finalize(RecordingId),
    Release(SessionId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EffectOutcome {
    Succeeded,
    Failed,
    /// Acquisition or recording start honoured cancellation and cleaned up.
    Cancelled,
}

/// A report from the adapter that owns the corresponding operation or session.
///
/// Report one terminal result for acquisition, recording start and
/// finalization. Cancellation still requires the original operation's result.
/// Report acquisition or recording-start failure after cleaning up its partial
/// resources. Finalization closes the recorder even on failure.
/// Report terminal source loss for the owning session. Report timer expiry
/// after the requested delay. Timer cancellation does not require a report.
/// A failed release keeps teardown pending until the adapter reports a
/// successful release for that same session after quiescing its workers and
/// closing its resources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaCompletion {
    Acquisition(SessionId, EffectOutcome),
    SourceLost(SessionId),
    RetryElapsed(RetryId),
    RecordingStart(RecordingId, EffectOutcome),
    /// The recorder could not reserve space or a pending part slot.
    RecordingCapacityRejected(RecordingId),
    RecordingWriteConfirmed(RecordingId),
    RecordingWriteFailed(RecordingId, RecordingWriteError),
    Finalization(RecordingId, EffectOutcome),
    Release(SessionId, EffectOutcome),
}

/// A failure writing media for an active recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingWriteError {
    StorageFull,
    WriteFailed,
    CaptureRead,
    StagingWrite,
    StagingFull,
    ArchiveWrite,
    ArchiveFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaFailure {
    Acquisition,
    SourceLost,
    RecordingStart,
    Finalization,
    Release,
}

#[derive(Debug, Clone, Copy)]
enum MediaState {
    Idle,
    Acquiring {
        session: SessionId,
        cancelled: bool,
    },
    Ready(SessionId),
    Starting {
        recording: RecordingId,
        cancelled: bool,
    },
    Recording(RecordingId),
    Finalizing {
        recording: RecordingId,
        release: bool,
    },
    Releasing(SessionId),
    Backoff(RetryId),
    AcquisitionFailed,
}

impl MediaState {
    fn actual(self) -> ActualState {
        match self {
            Self::Idle => ActualState::Disarmed,
            Self::Acquiring {
                cancelled: false, ..
            } => ActualState::Initializing,
            Self::Ready(_) => ActualState::Armed,
            Self::Starting {
                cancelled: false, ..
            } => ActualState::StartingRecording,
            Self::Recording(_) => ActualState::Recording,
            Self::Finalizing { release: false, .. } => ActualState::Finalizing,
            Self::Acquiring {
                cancelled: true, ..
            }
            | Self::Starting {
                cancelled: true, ..
            }
            | Self::Finalizing { release: true, .. }
            | Self::Releasing(_) => ActualState::Stopping,
            Self::Backoff(_) | Self::AcquisitionFailed => ActualState::Error,
        }
    }

    fn active_session(self) -> Option<SessionId> {
        match self {
            Self::Acquiring {
                session,
                cancelled: false,
            }
            | Self::Ready(session) => Some(session),
            Self::Starting {
                recording,
                cancelled: false,
            }
            | Self::Recording(recording)
            | Self::Finalizing {
                recording,
                release: false,
            } => Some(recording.session()),
            _ => None,
        }
    }
}

/// Owns lifecycle decisions while adapters execute I/O.
///
/// Dispatch returned effects once in order and report completions to the same
/// instance. Effect identifiers are local to that instance.
pub struct Orchestrator<'a> {
    allowed_origins: &'a [(ActorId, RouteId)],
    desired: DesiredState,
    adapter: AdapterAvailability,
    media: MediaState,
    last_media_failure: Option<MediaFailure>,
    recording_write_failure: Option<(RecordingId, RecordingWriteError)>,
    pending_intent: Option<IntentWrite>,
    detector_active: bool,
    deferred_admission: bool,
    stop_after_start: bool,
    restart_after_finalize: bool,
    shutting_down: bool,
    surveillance_admitted: bool,
    lost_session: Option<SessionId>,
    retries: usize,
    operation: u64,
}

impl<'a> Orchestrator<'a> {
    /// Begin from intent already restored by the caller's storage adapter.
    /// Armed intent returns an acquisition effect without a storage write.
    pub fn new(
        restored: DesiredState,
        allowed_origins: &'a [(ActorId, RouteId)],
    ) -> (Self, Option<MediaEffect>) {
        Self::with_admission(restored, allowed_origins, true)
    }

    pub(crate) fn with_admission(
        restored: DesiredState,
        allowed_origins: &'a [(ActorId, RouteId)],
        surveillance_admitted: bool,
    ) -> (Self, Option<MediaEffect>) {
        let mut core = Self {
            allowed_origins,
            desired: restored,
            adapter: AdapterAvailability::Unavailable,
            media: MediaState::Idle,
            last_media_failure: None,
            recording_write_failure: None,
            pending_intent: None,
            detector_active: false,
            deferred_admission: false,
            stop_after_start: false,
            restart_after_finalize: false,
            shutting_down: false,
            surveillance_admitted,
            lost_session: None,
            retries: 0,
            operation: 0,
        };
        let effect = core.resume_if_armed();
        (core, effect)
    }

    pub fn set_adapter_availability(&mut self, availability: AdapterAvailability) {
        self.adapter = availability;
    }

    pub(crate) fn status(&self) -> Status {
        Status {
            desired: self.desired,
            actual: self.media.actual(),
            adapter: self.adapter,
            last_media_failure: self.last_media_failure,
            recording_write_failure: self.recording_write_failure.map(|(_, error)| error),
        }
    }

    pub(crate) fn recording_write_failure(&self) -> Option<(RecordingId, RecordingWriteError)> {
        self.recording_write_failure
    }

    pub fn request(&mut self, origin: ControlOrigin, command: Command) -> ControlResult {
        if let Err(denial) = self.authorize(origin) {
            return ControlResult::Denied(denial);
        }
        let desired = match command {
            Command::Arm => DesiredState::Armed,
            Command::Disarm => DesiredState::Disarmed,
            Command::Status => return ControlResult::Status(self.status()),
        };
        if self.shutting_down || self.pending_intent.is_some() {
            return ControlResult::Busy;
        }
        if desired == self.desired {
            return ControlResult::Acknowledged(desired);
        }
        let write = IntentWrite {
            operation: self.next_operation(),
            desired,
        };
        self.pending_intent = Some(write);
        ControlResult::WriteIntent(write)
    }

    /// Apply a matching write's result. Unmatched reports have no effect.
    pub fn complete_intent(
        &mut self,
        write: IntentWrite,
        outcome: EffectOutcome,
    ) -> Option<IntentCompletion> {
        if !self.is_pending_intent(write) {
            return None;
        }
        self.pending_intent = None;
        if outcome != EffectOutcome::Succeeded {
            return Some(IntentCompletion::WriteFailed);
        }
        self.desired = write.desired;
        let media = match self.desired {
            DesiredState::Disarmed => {
                self.lost_session = None;
                self.retries = 0;
                self.stop_session()
            }
            DesiredState::Armed if matches!(self.media, MediaState::Idle) => self.resume_if_armed(),
            DesiredState::Armed => None,
        };
        Some(IntentCompletion::Acknowledged {
            desired: self.desired,
            media,
        })
    }

    pub(crate) fn is_pending_intent(&self, write: IntentWrite) -> bool {
        self.pending_intent == Some(write)
    }

    /// Begin teardown without changing stored intent. Settle any intent write
    /// already accepted by continuing to report its matching completion.
    pub fn begin_shutdown(&mut self) -> Option<MediaEffect> {
        self.shutting_down = true;
        self.lost_session = None;
        self.stop_session()
    }

    /// Shutdown completes once media is quiescent and the intent write has settled.
    pub fn is_shutdown_complete(&self) -> bool {
        self.shutting_down
            && self.pending_intent.is_none()
            && matches!(self.media, MediaState::Idle)
    }

    /// Start a recording in response to a local trigger while monitoring.
    pub fn start_recording(&mut self) -> Option<MediaEffect> {
        let MediaState::Ready(session) = self.media else {
            return None;
        };
        let recording = RecordingId {
            session,
            operation: self.next_operation(),
        };
        self.deferred_admission = false;
        self.stop_after_start = false;
        self.restart_after_finalize = false;
        self.media = MediaState::Starting {
            recording,
            cancelled: false,
        };
        Some(MediaEffect::StartRecording(recording))
    }

    /// Finish a recording, including a start that succeeds after this request.
    pub fn stop_recording(&mut self) -> Option<MediaEffect> {
        match self.media {
            MediaState::Recording(recording) => Some(self.finalize(recording, false)),
            MediaState::Starting {
                cancelled: false, ..
            } => {
                self.stop_after_start = true;
                None
            }
            _ => None,
        }
    }

    /// Apply detector activity for the current monitoring session.
    pub fn detector_activity(&mut self, session: SessionId, active: bool) -> Option<MediaEffect> {
        if !self.wants_media()
            || self.media.active_session() != Some(session)
            || matches!(self.media, MediaState::Acquiring { .. })
        {
            return None;
        }
        let activated = active && !self.detector_active;
        let stabilized = !active && self.detector_active;
        self.detector_active = active;
        self.deferred_admission &= active;
        self.restart_after_finalize &= active;
        match self.media {
            MediaState::Starting { .. } | MediaState::Recording(_) if stabilized => {
                self.stop_recording()
            }
            MediaState::Starting { .. } if activated && self.stop_after_start => {
                self.restart_after_finalize = true;
                None
            }
            MediaState::Finalizing { .. } if activated => {
                self.restart_after_finalize = true;
                None
            }
            MediaState::Ready(_) if activated => self.start_recording(),
            _ => None,
        }
    }

    pub(crate) fn defer_rollover(&mut self, recording: RecordingId) -> bool {
        if !matches!(self.media, MediaState::Recording(active) if active == recording) {
            return false;
        }
        self.media = MediaState::Ready(recording.session());
        self.deferred_admission = self.detector_active;
        true
    }

    /// Reevaluate rejected admission in the same armed, ready and active session.
    pub fn recording_capacity_available(&mut self, session: SessionId) -> Option<MediaEffect> {
        if self.recording_admission_deferred(session) {
            self.start_recording()
        } else {
            None
        }
    }

    pub(crate) fn recording_admission_deferred(&self, session: SessionId) -> bool {
        self.wants_media()
            && matches!(self.media, MediaState::Ready(current) if current == session)
            && self.detector_active
            && self.deferred_admission
    }

    /// Apply a report only to its matching session or in-flight operation.
    pub fn complete_media(&mut self, completion: MediaCompletion) -> Option<MediaEffect> {
        match (self.media, completion) {
            (state, MediaCompletion::SourceLost(session))
                if state.active_session() == Some(session) =>
            {
                self.last_media_failure = Some(MediaFailure::SourceLost);
                self.lost_session = Some(session);
                self.stop_session()
            }
            (MediaState::Backoff(retry), MediaCompletion::RetryElapsed(elapsed))
                if retry == elapsed =>
            {
                self.resume_if_armed()
            }
            (
                MediaState::Starting {
                    recording,
                    cancelled,
                },
                MediaCompletion::RecordingCapacityRejected(completed),
            ) if completed == recording => {
                if cancelled {
                    return Some(self.release(recording.session()));
                }
                self.media = MediaState::Ready(recording.session());
                self.deferred_admission = self.detector_active;
                self.stop_after_start = false;
                self.restart_after_finalize = false;
                None
            }
            (
                MediaState::Acquiring { session, cancelled },
                MediaCompletion::Acquisition(completed, outcome),
            ) if completed == session => match outcome {
                EffectOutcome::Succeeded if cancelled => Some(self.release(session)),
                EffectOutcome::Succeeded => {
                    self.media = MediaState::Ready(session);
                    self.last_media_failure = None;
                    self.retries = 0;
                    None
                }
                EffectOutcome::Cancelled if cancelled => self.after_stop(session),
                EffectOutcome::Failed | EffectOutcome::Cancelled => {
                    if self.lost_session != Some(session) {
                        self.last_media_failure = Some(MediaFailure::Acquisition);
                    }
                    if cancelled {
                        self.after_stop(session)
                    } else {
                        self.schedule_retry(session)
                    }
                }
            },
            (
                MediaState::Starting {
                    recording,
                    cancelled,
                },
                MediaCompletion::RecordingStart(completed, outcome),
            ) if completed == recording => match outcome {
                EffectOutcome::Succeeded if cancelled => Some(self.finalize(recording, true)),
                EffectOutcome::Succeeded if self.stop_after_start => {
                    self.stop_after_start = false;
                    Some(self.finalize(recording, false))
                }
                EffectOutcome::Succeeded => {
                    self.media = MediaState::Recording(recording);
                    None
                }
                EffectOutcome::Cancelled if cancelled => Some(self.release(recording.session())),
                EffectOutcome::Failed | EffectOutcome::Cancelled => {
                    self.last_media_failure = Some(MediaFailure::RecordingStart);
                    if cancelled {
                        Some(self.release(recording.session()))
                    } else {
                        self.media = MediaState::Ready(recording.session());
                        self.stop_after_start = false;
                        if self.restart_after_finalize {
                            self.start_recording()
                        } else {
                            None
                        }
                    }
                }
            },
            (
                MediaState::Recording(recording) | MediaState::Finalizing { recording, .. },
                MediaCompletion::RecordingWriteConfirmed(id),
            ) if recording == id => {
                if self
                    .recording_write_failure
                    .is_some_and(|(failed, _)| failed != id)
                {
                    self.recording_write_failure = None;
                }
                None
            }
            (
                MediaState::Recording(recording),
                MediaCompletion::RecordingWriteFailed(id, error),
            ) if recording == id => {
                self.recording_write_failure = Some((id, error));
                Some(self.finalize(recording, false))
            }
            (
                MediaState::Finalizing { recording, .. },
                MediaCompletion::RecordingWriteFailed(id, error),
            ) if recording == id => {
                self.recording_write_failure = Some((id, error));
                None
            }
            (
                MediaState::Finalizing { recording, release },
                MediaCompletion::Finalization(completed, outcome),
            ) if completed == recording => {
                if outcome != EffectOutcome::Succeeded {
                    self.last_media_failure = Some(MediaFailure::Finalization);
                }
                if release {
                    Some(self.release(recording.session()))
                } else {
                    self.media = MediaState::Ready(recording.session());
                    if self.restart_after_finalize {
                        self.start_recording()
                    } else {
                        None
                    }
                }
            }
            (MediaState::Releasing(session), MediaCompletion::Release(completed, outcome))
                if completed == session =>
            {
                match outcome {
                    EffectOutcome::Succeeded => self.after_stop(session),
                    EffectOutcome::Failed | EffectOutcome::Cancelled => {
                        self.last_media_failure = Some(MediaFailure::Release);
                        None
                    }
                }
            }
            _ => None,
        }
    }

    pub(crate) fn complete_seal(
        &mut self,
        id: RecordingId,
        committed: bool,
        outcome: EffectOutcome,
    ) {
        if committed
            && self
                .recording_write_failure
                .is_some_and(|(failed, _)| failed.operation < id.operation)
        {
            self.recording_write_failure = None;
        }
        if outcome == EffectOutcome::Failed {
            self.last_media_failure = Some(MediaFailure::Finalization);
        }
    }

    pub(crate) fn authorize(&self, origin: ControlOrigin) -> Result<(), Denial> {
        authorize_origin(origin, |actor, route| {
            self.allowed_origins.contains(&(actor, route))
        })
    }

    fn next_operation(&mut self) -> u64 {
        self.operation = self
            .operation
            .checked_add(1)
            .expect("operation identifiers exhausted");
        self.operation
    }

    fn acquire(&mut self) -> MediaEffect {
        let session = SessionId(self.next_operation());
        self.media = MediaState::Acquiring {
            session,
            cancelled: false,
        };
        MediaEffect::Acquire(session)
    }

    pub(crate) fn surveillance_admitted(&self) -> bool {
        self.surveillance_admitted
    }

    pub(crate) fn admit_surveillance(&mut self) -> Option<MediaEffect> {
        self.surveillance_admitted = true;
        self.resume_if_armed()
    }

    fn wants_media(&self) -> bool {
        self.surveillance_admitted && !self.shutting_down && self.desired == DesiredState::Armed
    }

    fn resume_if_armed(&mut self) -> Option<MediaEffect> {
        if self.wants_media() {
            Some(self.acquire())
        } else {
            self.media = MediaState::Idle;
            None
        }
    }

    fn after_stop(&mut self, session: SessionId) -> Option<MediaEffect> {
        if self.lost_session.take() == Some(session) {
            self.schedule_retry(session)
        } else {
            self.resume_if_armed()
        }
    }

    fn schedule_retry(&mut self, session: SessionId) -> Option<MediaEffect> {
        if !self.wants_media() {
            self.media = MediaState::Idle;
            return None;
        }
        let Some(&delay) = RETRY_BACKOFF_MS.get(self.retries) else {
            self.media = MediaState::AcquisitionFailed;
            return None;
        };
        self.retries += 1;
        let retry = RetryId(session);
        self.media = MediaState::Backoff(retry);
        Some(MediaEffect::ScheduleRetry {
            retry,
            delay: Duration::from_millis(delay),
        })
    }

    fn finalize(&mut self, recording: RecordingId, release: bool) -> MediaEffect {
        self.media = MediaState::Finalizing { recording, release };
        MediaEffect::Finalize(recording)
    }

    fn release(&mut self, session: SessionId) -> MediaEffect {
        self.media = MediaState::Releasing(session);
        MediaEffect::Release(session)
    }

    fn stop_session(&mut self) -> Option<MediaEffect> {
        self.detector_active = false;
        self.deferred_admission = false;
        self.stop_after_start = false;
        self.restart_after_finalize = false;
        match self.media {
            MediaState::Idle | MediaState::AcquisitionFailed => {
                self.media = MediaState::Idle;
                None
            }
            MediaState::Backoff(retry) => {
                self.media = MediaState::Idle;
                Some(MediaEffect::CancelRetry(retry))
            }
            MediaState::Acquiring {
                session,
                cancelled: false,
            } => {
                self.media = MediaState::Acquiring {
                    session,
                    cancelled: true,
                };
                Some(MediaEffect::CancelAcquisition(session))
            }
            MediaState::Ready(session) => Some(self.release(session)),
            MediaState::Starting {
                recording,
                cancelled: false,
            } => {
                self.media = MediaState::Starting {
                    recording,
                    cancelled: true,
                };
                Some(MediaEffect::CancelRecordingStart(recording))
            }
            MediaState::Recording(recording) => Some(self.finalize(recording, true)),
            MediaState::Finalizing { recording, .. } => {
                self.media = MediaState::Finalizing {
                    recording,
                    release: true,
                };
                None
            }
            MediaState::Acquiring { .. }
            | MediaState::Starting { .. }
            | MediaState::Releasing(_) => None,
        }
    }
}

pub(crate) fn authorize_origin(
    origin: ControlOrigin,
    allowed: impl FnOnce(ActorId, RouteId) -> bool,
) -> Result<(), Denial> {
    let actor = origin.actor.ok_or(Denial::MissingActor)?;
    if actor.0 == 0 {
        return Err(Denial::InvalidActor);
    }
    let route = origin.route.ok_or(Denial::MissingRoute)?;
    if route.0 == 0 {
        return Err(Denial::InvalidRoute);
    }
    if allowed(actor, route) {
        Ok(())
    } else {
        Err(Denial::Unauthorized)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asynchronous_seal_reports_committed_media_after_intake_closes() {
        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, &[])
        else {
            panic!("expected acquisition")
        };
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(first)) = core.start_recording() else {
            panic!("expected first recording");
        };
        core.complete_media(MediaCompletion::RecordingStart(
            first,
            EffectOutcome::Succeeded,
        ));
        core.complete_media(MediaCompletion::RecordingWriteFailed(
            first,
            RecordingWriteError::WriteFailed,
        ));
        core.complete_media(MediaCompletion::Finalization(
            first,
            EffectOutcome::Succeeded,
        ));

        let Some(MediaEffect::StartRecording(second)) = core.start_recording() else {
            panic!("expected second recording");
        };
        core.complete_media(MediaCompletion::RecordingStart(
            second,
            EffectOutcome::Succeeded,
        ));
        core.stop_recording();
        core.complete_media(MediaCompletion::Finalization(
            second,
            EffectOutcome::Succeeded,
        ));
        assert_eq!(
            core.status().recording_write_failure,
            Some(RecordingWriteError::WriteFailed)
        );
        core.complete_seal(second, true, EffectOutcome::Succeeded);
        assert_eq!(core.status().recording_write_failure, None);
        assert_eq!(core.status().actual, ActualState::Armed);

        let Some(MediaEffect::StartRecording(third)) = core.start_recording() else {
            panic!("expected third recording");
        };
        core.complete_media(MediaCompletion::RecordingStart(
            third,
            EffectOutcome::Succeeded,
        ));
        core.complete_seal(second, true, EffectOutcome::Failed);
        assert_eq!(
            core.status().last_media_failure,
            Some(MediaFailure::Finalization)
        );
        assert!(matches!(core.media, MediaState::Recording(id) if id == third));
    }
}
