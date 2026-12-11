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
    Finalization(RecordingId, EffectOutcome),
    Release(SessionId, EffectOutcome),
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
    pending_intent: Option<IntentWrite>,
    shutting_down: bool,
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
        let mut core = Self {
            allowed_origins,
            desired: restored,
            adapter: AdapterAvailability::Unavailable,
            media: MediaState::Idle,
            last_media_failure: None,
            pending_intent: None,
            shutting_down: false,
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

    pub fn request(&mut self, origin: ControlOrigin, command: Command) -> ControlResult {
        if let Err(denial) = self.authorize(origin) {
            return ControlResult::Denied(denial);
        }
        let desired = match command {
            Command::Arm => DesiredState::Armed,
            Command::Disarm => DesiredState::Disarmed,
            Command::Status => {
                return ControlResult::Status(Status {
                    desired: self.desired,
                    actual: self.media.actual(),
                    adapter: self.adapter,
                    last_media_failure: self.last_media_failure,
                });
            }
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
        if outcome == EffectOutcome::Failed {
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
        self.media = MediaState::Starting {
            recording,
            cancelled: false,
        };
        Some(MediaEffect::StartRecording(recording))
    }

    /// Finish an active recording. The media session can remain armed.
    pub fn stop_recording(&mut self) -> Option<MediaEffect> {
        let MediaState::Recording(recording) = self.media else {
            return None;
        };
        Some(self.finalize(recording, false))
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
                EffectOutcome::Failed => {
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
                EffectOutcome::Succeeded => {
                    self.media = MediaState::Recording(recording);
                    None
                }
                EffectOutcome::Failed => {
                    self.last_media_failure = Some(MediaFailure::RecordingStart);
                    if cancelled {
                        Some(self.release(recording.session()))
                    } else {
                        self.media = MediaState::Ready(recording.session());
                        None
                    }
                }
            },
            (
                MediaState::Finalizing { recording, release },
                MediaCompletion::Finalization(completed, outcome),
            ) if completed == recording => {
                if outcome == EffectOutcome::Failed {
                    self.last_media_failure = Some(MediaFailure::Finalization);
                }
                if release {
                    Some(self.release(recording.session()))
                } else {
                    self.media = MediaState::Ready(recording.session());
                    None
                }
            }
            (MediaState::Releasing(session), MediaCompletion::Release(completed, outcome))
                if completed == session =>
            {
                match outcome {
                    EffectOutcome::Succeeded => self.after_stop(session),
                    EffectOutcome::Failed => {
                        self.last_media_failure = Some(MediaFailure::Release);
                        None
                    }
                }
            }
            _ => None,
        }
    }

    fn authorize(&self, origin: ControlOrigin) -> Result<(), Denial> {
        let actor = origin.actor.ok_or(Denial::MissingActor)?;
        if actor.0 == 0 {
            return Err(Denial::InvalidActor);
        }
        let route = origin.route.ok_or(Denial::MissingRoute)?;
        if route.0 == 0 {
            return Err(Denial::InvalidRoute);
        }
        if self.allowed_origins.contains(&(actor, route)) {
            Ok(())
        } else {
            Err(Denial::Unauthorized)
        }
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

    fn wants_media(&self) -> bool {
        !self.shutting_down && self.desired == DesiredState::Armed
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
