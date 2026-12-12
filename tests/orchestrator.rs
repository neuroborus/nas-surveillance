use std::time::Duration;

use nas_surveillance::orchestrator::{
    ActorId, ActualState, AdapterAvailability, Command, ControlOrigin, ControlResult, Denial,
    DesiredState, EffectOutcome, IntentCompletion, IntentWrite, MediaCompletion, MediaEffect,
    MediaFailure, Orchestrator, RecordingId, RetryId, RouteId, SessionId, Status,
};

const ALLOWED: &[(ActorId, RouteId)] = &[(ActorId(1), RouteId(10)), (ActorId(2), RouteId(20))];
const VERIFIED: ControlOrigin = ControlOrigin {
    actor: Some(ActorId(1)),
    route: Some(RouteId(10)),
};

fn origin(actor: Option<u64>, route: Option<u64>) -> ControlOrigin {
    ControlOrigin {
        actor: actor.map(ActorId),
        route: route.map(RouteId),
    }
}

struct FakeStorage {
    stored: DesiredState,
    pending: Option<IntentWrite>,
}

impl FakeStorage {
    fn finish(&mut self, outcome: EffectOutcome) -> IntentWrite {
        let write = self.pending.take().expect("pending write");
        if outcome == EffectOutcome::Succeeded {
            self.stored = write.desired();
        }
        write
    }
}

#[derive(Default)]
struct FakeMedia {
    session: Option<SessionId>,
    recorder: Option<RecordingId>,
    pending: Option<MediaEffect>,
    retry: Option<RetryId>,
}

impl FakeMedia {
    fn dispatch(&mut self, effect: MediaEffect) {
        match effect {
            MediaEffect::Acquire(session) => {
                assert!(self.retry.is_none());
                assert!(self.session.replace(session).is_none());
            }
            MediaEffect::CancelAcquisition(session) => {
                assert_eq!(self.pending, Some(MediaEffect::Acquire(session)));
                return;
            }
            MediaEffect::ScheduleRetry { retry, .. } => {
                assert!(self.pending.is_none());
                assert!(self.session.is_none());
                assert!(self.retry.replace(retry).is_none());
                return;
            }
            MediaEffect::CancelRetry(retry) => {
                assert_eq!(self.retry.take(), Some(retry));
                return;
            }
            MediaEffect::StartRecording(recording) => {
                assert_eq!(self.session, Some(recording.session()));
                assert!(self.recorder.replace(recording).is_none());
            }
            MediaEffect::CancelRecordingStart(recording) => {
                assert_eq!(self.pending, Some(MediaEffect::StartRecording(recording)));
                return;
            }
            MediaEffect::Finalize(recording) => assert_eq!(self.recorder, Some(recording)),
            MediaEffect::Release(session) => {
                assert_eq!(self.session, Some(session));
                assert_eq!(self.recorder, None);
            }
        }
        assert!(self.pending.replace(effect).is_none());
    }

    fn finish(&mut self, outcome: EffectOutcome) -> MediaCompletion {
        let effect = self.pending.take().expect("pending media operation");
        match effect {
            MediaEffect::Acquire(session) => {
                if outcome != EffectOutcome::Succeeded {
                    self.session = None;
                }
                MediaCompletion::Acquisition(session, outcome)
            }
            MediaEffect::StartRecording(recording) => {
                if outcome != EffectOutcome::Succeeded {
                    self.recorder = None;
                }
                MediaCompletion::RecordingStart(recording, outcome)
            }
            MediaEffect::Finalize(recording) => {
                self.recorder = None;
                MediaCompletion::Finalization(recording, outcome)
            }
            MediaEffect::Release(session) => {
                if outcome == EffectOutcome::Succeeded {
                    self.session = None;
                } else {
                    self.pending = Some(effect);
                }
                MediaCompletion::Release(session, outcome)
            }
            _ => panic!("expected an in-flight media operation"),
        }
    }
}

struct Fixture {
    core: Orchestrator<'static>,
    storage: FakeStorage,
    media: FakeMedia,
}

impl Fixture {
    fn restore(stored: DesiredState) -> Self {
        let (core, effect) = Orchestrator::new(stored, ALLOWED);
        let mut fixture = Self {
            core,
            storage: FakeStorage {
                stored,
                pending: None,
            },
            media: FakeMedia::default(),
        };
        fixture.dispatch(effect);
        fixture
    }

    fn status(&mut self) -> Status {
        let ControlResult::Status(status) = self.core.request(VERIFIED, Command::Status) else {
            panic!("expected status");
        };
        status
    }

    fn begin_intent(&mut self, command: Command) -> IntentWrite {
        let ControlResult::WriteIntent(write) = self.core.request(VERIFIED, command) else {
            panic!("expected intent write");
        };
        assert!(self.storage.pending.replace(write).is_none());
        write
    }

    fn finish_intent(&mut self, outcome: EffectOutcome) -> IntentCompletion {
        let write = self.storage.finish(outcome);
        let result = self
            .core
            .complete_intent(write, outcome)
            .expect("matching write");
        if let IntentCompletion::Acknowledged { desired, media } = result {
            assert_eq!(self.storage.stored, desired);
            self.dispatch(media);
        }
        result
    }

    fn commit(&mut self, command: Command) -> Option<MediaEffect> {
        self.begin_intent(command);
        let IntentCompletion::Acknowledged { media, .. } =
            self.finish_intent(EffectOutcome::Succeeded)
        else {
            panic!("expected intent acknowledgement");
        };
        media
    }

    fn dispatch(&mut self, effect: Option<MediaEffect>) {
        if let Some(effect) = effect {
            self.media.dispatch(effect);
        }
    }

    fn finish_media(&mut self, outcome: EffectOutcome) -> Option<MediaEffect> {
        let completion = self.media.finish(outcome);
        self.report_media(completion)
    }

    fn report_media(&mut self, completion: MediaCompletion) -> Option<MediaEffect> {
        let next = self.core.complete_media(completion);
        self.dispatch(next);
        next
    }

    fn expire_retry(&mut self) -> SessionId {
        let retry = self.media.retry.take().expect("pending retry");
        let Some(MediaEffect::Acquire(session)) =
            self.report_media(MediaCompletion::RetryElapsed(retry))
        else {
            panic!("expected acquisition after retry timer");
        };
        session
    }

    fn start_recording(&mut self) -> RecordingId {
        let Some(MediaEffect::StartRecording(recording)) = self.core.start_recording() else {
            panic!("expected recording start");
        };
        self.media.dispatch(MediaEffect::StartRecording(recording));
        recording
    }
}

#[test]
fn control_rejects_unverified_invalid_and_unauthorized_origins() {
    let mut f = Fixture::restore(DesiredState::Disarmed);
    let initial = f.status();
    let denied = [
        (origin(None, Some(10)), Denial::MissingActor),
        (origin(Some(0), Some(10)), Denial::InvalidActor),
        (origin(Some(1), None), Denial::MissingRoute),
        (origin(Some(1), Some(0)), Denial::InvalidRoute),
        (origin(Some(3), Some(10)), Denial::Unauthorized),
        (origin(Some(1), Some(30)), Denial::Unauthorized),
        (origin(Some(1), Some(20)), Denial::Unauthorized),
    ];
    for (origin, reason) in denied {
        for command in [Command::Arm, Command::Disarm, Command::Status] {
            assert_eq!(
                f.core.request(origin, command),
                ControlResult::Denied(reason)
            );
        }
    }
    assert_eq!(f.status(), initial);
    assert_eq!(f.storage.pending, None);
    assert_eq!(f.media.pending, None);
    let (mut core, _) = Orchestrator::new(DesiredState::Disarmed, &[]);
    assert_eq!(
        core.request(VERIFIED, Command::Arm),
        ControlResult::Denied(Denial::Unauthorized)
    );
}

#[test]
fn intent_changes_wait_for_storage_and_failed_writes_preserve_intent() {
    let mut f = Fixture::restore(DesiredState::Disarmed);
    let initial = f.status();
    assert_eq!(
        f.core.request(VERIFIED, Command::Disarm),
        ControlResult::Acknowledged(DesiredState::Disarmed)
    );

    let first = f.begin_intent(Command::Arm);
    assert_eq!(first.desired(), DesiredState::Armed);
    for command in [Command::Arm, Command::Disarm] {
        assert_eq!(f.core.request(VERIFIED, command), ControlResult::Busy);
    }
    assert_eq!(f.status(), initial);
    assert_eq!(f.storage.stored, DesiredState::Disarmed);
    assert_eq!(f.storage.pending, Some(first));
    assert_eq!(f.media.pending, None);
    assert_eq!(
        f.finish_intent(EffectOutcome::Failed),
        IntentCompletion::WriteFailed
    );
    assert_eq!(f.storage.stored, initial.desired);
    assert_eq!(f.status(), initial);
    assert_eq!(f.media.pending, None);

    let second = f.begin_intent(Command::Arm);
    assert_ne!(first, second);
    assert_eq!(
        f.core.complete_intent(first, EffectOutcome::Succeeded),
        None
    );
    assert_eq!(f.status(), initial);
    assert!(matches!(
        f.finish_intent(EffectOutcome::Succeeded),
        IntentCompletion::Acknowledged {
            desired: DesiredState::Armed,
            media: Some(MediaEffect::Acquire(_)),
        }
    ));
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    let armed = f.status();
    assert_eq!(armed.actual, ActualState::Armed);
    assert_eq!(
        f.core.request(VERIFIED, Command::Arm),
        ControlResult::Acknowledged(armed.desired)
    );

    let disarm = f.begin_intent(Command::Disarm);
    assert_eq!(disarm.desired(), DesiredState::Disarmed);
    for command in [Command::Arm, Command::Disarm] {
        assert_eq!(f.core.request(VERIFIED, command), ControlResult::Busy);
    }
    assert_eq!(f.status(), armed);
    assert_eq!(f.media.pending, None);
    assert_eq!(f.storage.pending, Some(disarm));
    assert_eq!(
        f.finish_intent(EffectOutcome::Failed),
        IntentCompletion::WriteFailed
    );
    assert_eq!(f.storage.stored, armed.desired);
    assert_eq!(f.status(), armed);
    assert_eq!(f.media.pending, None);
}

#[test]
fn restored_arm_releases_partial_acquisition_before_failure() {
    let mut f = Fixture::restore(DesiredState::Armed);
    assert_eq!(f.storage.pending, None);
    let initializing = f.status();
    assert_eq!(initializing.desired, DesiredState::Armed);
    assert_eq!(initializing.actual, ActualState::Initializing);
    assert_eq!(initializing.adapter, AdapterAvailability::Unavailable);
    assert!(f.media.session.is_some());
    f.core
        .set_adapter_availability(AdapterAvailability::Available);
    assert_eq!(
        f.status(),
        Status {
            adapter: AdapterAvailability::Available,
            ..initializing
        }
    );

    assert!(matches!(
        f.finish_media(EffectOutcome::Failed),
        Some(MediaEffect::ScheduleRetry { .. })
    ));
    assert_eq!(f.media.session, None);
    let failed = f.status();
    assert_eq!(failed.desired, DesiredState::Armed);
    assert_eq!(failed.actual, ActualState::Error);
    assert_eq!(failed.adapter, AdapterAvailability::Available);
    assert_eq!(failed.last_media_failure, Some(MediaFailure::Acquisition));
    let retry = f.media.retry.expect("pending retry");
    assert_eq!(
        f.commit(Command::Disarm),
        Some(MediaEffect::CancelRetry(retry))
    );
    assert_eq!(f.status().actual, ActualState::Disarmed);
    assert!(matches!(
        f.commit(Command::Arm),
        Some(MediaEffect::Acquire(_))
    ));
}

#[test]
fn retry_backoff_is_bounded_and_only_matching_timers_can_acquire() {
    let mut f = Fixture::restore(DesiredState::Armed);
    let mut old_retry = None;
    for delay_ms in [100, 200, 400] {
        let old_session = f.media.session.unwrap();
        let Some(MediaEffect::ScheduleRetry { retry, delay }) =
            f.finish_media(EffectOutcome::Failed)
        else {
            panic!("expected backoff after acquisition failure");
        };
        assert_eq!(delay, Duration::from_millis(delay_ms));
        assert_eq!(f.status().actual, ActualState::Error);
        assert_eq!(f.status().desired, DesiredState::Armed);
        if let Some(old_retry) = old_retry {
            assert_ne!(retry, old_retry);
            assert_eq!(
                f.report_media(MediaCompletion::RetryElapsed(old_retry)),
                None
            );
        }
        assert_ne!(f.expire_retry(), old_session);
        assert_eq!(f.report_media(MediaCompletion::RetryElapsed(retry)), None);
        assert_eq!(f.status().actual, ActualState::Initializing);
        old_retry = Some(retry);
    }
    assert_eq!(f.finish_media(EffectOutcome::Failed), None);
    assert_eq!(f.status().actual, ActualState::Error);
    assert_eq!(f.media.session, None);
    assert_eq!(f.media.retry, None);
    assert_eq!(
        f.core.request(VERIFIED, Command::Arm),
        ControlResult::Acknowledged(DesiredState::Armed)
    );
    assert_eq!(f.commit(Command::Disarm), None);
    assert!(matches!(
        f.commit(Command::Arm),
        Some(MediaEffect::Acquire(_))
    ));
    assert!(matches!(
        f.finish_media(EffectOutcome::Failed),
        Some(MediaEffect::ScheduleRetry { delay, .. }) if delay == Duration::from_millis(100)
    ));
}

#[test]
fn disarm_invalidates_a_timer_even_after_rearm() {
    let mut f = Fixture::restore(DesiredState::Armed);
    f.finish_media(EffectOutcome::Failed);
    let old = f.media.retry.unwrap();
    assert_eq!(
        f.commit(Command::Disarm),
        Some(MediaEffect::CancelRetry(old))
    );
    assert_eq!(f.report_media(MediaCompletion::RetryElapsed(old)), None);
    assert!(matches!(
        f.commit(Command::Arm),
        Some(MediaEffect::Acquire(_))
    ));
    f.finish_media(EffectOutcome::Failed);
    let current = f.media.retry.unwrap();
    assert_ne!(old, current);
    assert_eq!(f.report_media(MediaCompletion::RetryElapsed(old)), None);
    f.expire_retry();
    assert_eq!(f.status().actual, ActualState::Initializing);
}

#[test]
fn idle_source_loss_waits_for_release_and_stale_reports_cannot_stop_replacement() {
    let mut f = Fixture::restore(DesiredState::Armed);
    let old = f.media.session.unwrap();
    f.finish_media(EffectOutcome::Succeeded);
    assert_eq!(
        f.report_media(MediaCompletion::SourceLost(old)),
        Some(MediaEffect::Release(old))
    );
    assert_eq!(
        f.status().last_media_failure,
        Some(MediaFailure::SourceLost)
    );
    assert_eq!(f.report_media(MediaCompletion::SourceLost(old)), None);
    assert_eq!(f.finish_media(EffectOutcome::Failed), None);
    assert_eq!(f.status().actual, ActualState::Stopping);
    assert_eq!(f.media.retry, None);
    assert!(matches!(
        f.finish_media(EffectOutcome::Succeeded),
        Some(MediaEffect::ScheduleRetry { .. })
    ));
    let retry = f.media.retry.unwrap();
    let replacement = f.expire_retry();
    assert_ne!(old, replacement);
    f.finish_media(EffectOutcome::Succeeded);
    for stale in [
        MediaCompletion::SourceLost(old),
        MediaCompletion::Acquisition(old, EffectOutcome::Failed),
        MediaCompletion::Release(old, EffectOutcome::Succeeded),
        MediaCompletion::RetryElapsed(retry),
    ] {
        assert_eq!(f.report_media(stale), None);
    }
    assert_eq!(f.status().actual, ActualState::Armed);
    assert_eq!(f.status().last_media_failure, None);
    assert_eq!(f.media.session, Some(replacement));
    f.report_media(MediaCompletion::SourceLost(replacement));
    assert!(matches!(
        f.finish_media(EffectOutcome::Succeeded),
        Some(MediaEffect::ScheduleRetry { delay, .. }) if delay == Duration::from_millis(100)
    ));
}

#[test]
fn disarm_clears_loss_recovery_and_rearm_waits_for_release() {
    let mut f = Fixture::restore(DesiredState::Armed);
    let old = f.media.session.unwrap();
    f.finish_media(EffectOutcome::Succeeded);
    assert_eq!(
        f.report_media(MediaCompletion::SourceLost(old)),
        Some(MediaEffect::Release(old))
    );
    assert_eq!(f.commit(Command::Disarm), None);
    assert_eq!(f.commit(Command::Arm), None);
    assert_eq!(f.status().actual, ActualState::Stopping);
    let Some(MediaEffect::Acquire(new)) = f.finish_media(EffectOutcome::Succeeded) else {
        panic!("expected fresh acquisition after release");
    };
    assert_ne!(old, new);
}

#[test]
fn recording_source_loss_seals_once_then_releases_before_retry() {
    for already_finalizing in [false, true] {
        let mut f = Fixture::restore(DesiredState::Armed);
        f.finish_media(EffectOutcome::Succeeded);
        let recording = f.start_recording();
        f.finish_media(EffectOutcome::Succeeded);
        let session = recording.session();
        if already_finalizing {
            let effect = f.core.stop_recording();
            assert_eq!(effect, Some(MediaEffect::Finalize(recording)));
            f.dispatch(effect);
        }
        let expected = (!already_finalizing).then_some(MediaEffect::Finalize(recording));
        assert_eq!(
            f.report_media(MediaCompletion::SourceLost(session)),
            expected
        );
        assert_eq!(f.status().actual, ActualState::Stopping);
        assert_eq!(f.report_media(MediaCompletion::SourceLost(session)), None);
        assert_eq!(f.core.start_recording(), None);
        assert_eq!(
            f.finish_media(EffectOutcome::Failed),
            Some(MediaEffect::Release(session))
        );
        assert!(matches!(
            f.finish_media(EffectOutcome::Succeeded),
            Some(MediaEffect::ScheduleRetry { .. })
        ));
        f.expire_retry();
    }
}

#[test]
fn source_loss_during_acquisition_waits_for_cancelled_operation() {
    for outcome in [EffectOutcome::Succeeded, EffectOutcome::Failed] {
        let mut f = Fixture::restore(DesiredState::Armed);
        let session = f.media.session.unwrap();
        assert_eq!(
            f.report_media(MediaCompletion::SourceLost(session)),
            Some(MediaEffect::CancelAcquisition(session))
        );
        let mut effect = f.finish_media(outcome);
        if outcome == EffectOutcome::Succeeded {
            assert_eq!(effect, Some(MediaEffect::Release(session)));
            effect = f.finish_media(EffectOutcome::Succeeded);
        }
        assert!(matches!(effect, Some(MediaEffect::ScheduleRetry { .. })));
        assert_eq!(
            f.status().last_media_failure,
            Some(MediaFailure::SourceLost)
        );
    }
}

#[test]
fn shutdown_cancels_backoff_and_ignores_late_timer() {
    let mut f = Fixture::restore(DesiredState::Armed);
    f.finish_media(EffectOutcome::Failed);
    let retry = f.media.retry.unwrap();
    let effect = f.core.begin_shutdown();
    assert_eq!(effect, Some(MediaEffect::CancelRetry(retry)));
    f.dispatch(effect);
    assert!(f.core.is_shutdown_complete());
    assert_eq!(f.report_media(MediaCompletion::RetryElapsed(retry)), None);
    assert_eq!(f.core.begin_shutdown(), None);
    assert_eq!(f.status().desired, DesiredState::Armed);
}

#[test]
fn shutdown_during_source_loss_finishes_recording_and_waits_for_release() {
    let mut f = Fixture::restore(DesiredState::Armed);
    f.finish_media(EffectOutcome::Succeeded);
    let recording = f.start_recording();
    f.finish_media(EffectOutcome::Succeeded);
    let session = recording.session();
    assert_eq!(
        f.report_media(MediaCompletion::SourceLost(session)),
        Some(MediaEffect::Finalize(recording))
    );
    assert_eq!(f.core.begin_shutdown(), None);
    assert!(!f.core.is_shutdown_complete());
    assert_eq!(
        f.finish_media(EffectOutcome::Succeeded),
        Some(MediaEffect::Release(session))
    );
    assert!(!f.core.is_shutdown_complete());
    assert_eq!(f.finish_media(EffectOutcome::Failed), None);
    assert!(!f.core.is_shutdown_complete());
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    assert!(f.core.is_shutdown_complete());
    assert_eq!(f.status().desired, DesiredState::Armed);
}

#[test]
fn late_acquisition_success_is_released_before_rearm_can_acquire() {
    let mut f = Fixture::restore(DesiredState::Armed);
    let old = f.media.session.expect("initial acquisition");
    assert_eq!(
        f.commit(Command::Disarm),
        Some(MediaEffect::CancelAcquisition(old))
    );
    assert_eq!(f.commit(Command::Arm), None);
    assert_eq!(f.status().desired, DesiredState::Armed);
    assert_eq!(f.status().actual, ActualState::Stopping);
    assert_eq!(
        f.finish_media(EffectOutcome::Succeeded),
        Some(MediaEffect::Release(old))
    );
    assert_eq!(f.finish_media(EffectOutcome::Failed), None);
    assert_eq!(f.status().actual, ActualState::Stopping);
    assert_eq!(f.status().last_media_failure, Some(MediaFailure::Release));
    assert_eq!(f.media.session, Some(old));

    let Some(MediaEffect::Acquire(new)) = f.finish_media(EffectOutcome::Succeeded) else {
        panic!("expected acquisition after release");
    };
    assert_ne!(old, new);
    for stale in [
        MediaCompletion::Acquisition(old, EffectOutcome::Succeeded),
        MediaCompletion::Release(old, EffectOutcome::Succeeded),
    ] {
        assert_eq!(f.core.complete_media(stale), None);
    }
    assert_eq!(f.status().actual, ActualState::Initializing);
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    assert_eq!(f.status().actual, ActualState::Armed);
    assert_eq!(f.media.session, Some(new));

    assert_eq!(f.commit(Command::Disarm), Some(MediaEffect::Release(new)));
    assert_eq!(
        f.core
            .complete_media(MediaCompletion::Release(old, EffectOutcome::Succeeded)),
        None
    );
    assert_eq!(f.status().actual, ActualState::Stopping);
    assert_eq!(f.media.session, Some(new));
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    assert_eq!(f.status().actual, ActualState::Disarmed);
}

#[test]
fn cancelled_acquisition_failure_unblocks_a_rearm() {
    let mut f = Fixture::restore(DesiredState::Armed);
    assert!(matches!(
        f.commit(Command::Disarm),
        Some(MediaEffect::CancelAcquisition(_))
    ));
    assert_eq!(f.commit(Command::Arm), None);
    assert!(matches!(
        f.finish_media(EffectOutcome::Failed),
        Some(MediaEffect::Acquire(_))
    ));
    assert_eq!(f.status().actual, ActualState::Initializing);
}

#[test]
fn recording_can_finish_and_restart_within_one_session() {
    let mut f = Fixture::restore(DesiredState::Armed);
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    let failed = f.start_recording();
    assert_eq!(f.status().actual, ActualState::StartingRecording);
    assert_eq!(f.core.start_recording(), None);
    assert_eq!(f.finish_media(EffectOutcome::Failed), None);
    assert_eq!(f.status().actual, ActualState::Armed);
    assert_eq!(
        f.status().last_media_failure,
        Some(MediaFailure::RecordingStart)
    );

    let recording = f.start_recording();
    assert_ne!(recording, failed);
    assert_eq!(recording.session(), failed.session());
    assert_eq!(
        f.core.complete_media(MediaCompletion::RecordingStart(
            failed,
            EffectOutcome::Succeeded
        )),
        None
    );
    assert_eq!(f.status().actual, ActualState::StartingRecording);
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    assert_eq!(f.status().actual, ActualState::Recording);
    let effect = f.core.stop_recording();
    assert_eq!(effect, Some(MediaEffect::Finalize(recording)));
    f.dispatch(effect);
    assert_eq!(f.core.stop_recording(), None);
    assert_eq!(f.status().actual, ActualState::Finalizing);
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    assert_eq!(f.status().actual, ActualState::Armed);
    assert_eq!(f.media.session, Some(recording.session()));
    assert_eq!(f.media.recorder, None);
}

#[test]
fn late_recording_start_is_cleaned_before_rearming() {
    for outcome in [EffectOutcome::Succeeded, EffectOutcome::Failed] {
        let mut f = Fixture::restore(DesiredState::Armed);
        assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
        let old = f.start_recording();
        assert_eq!(
            f.commit(Command::Disarm),
            Some(MediaEffect::CancelRecordingStart(old))
        );
        assert_eq!(f.commit(Command::Arm), None);
        let next = f.finish_media(outcome);
        assert_eq!(f.status().actual, ActualState::Stopping);
        let release = if outcome == EffectOutcome::Succeeded {
            assert_eq!(next, Some(MediaEffect::Finalize(old)));
            let release = f.finish_media(EffectOutcome::Failed);
            assert_eq!(
                f.status().last_media_failure,
                Some(MediaFailure::Finalization)
            );
            release
        } else {
            assert_eq!(
                f.status().last_media_failure,
                Some(MediaFailure::RecordingStart)
            );
            next
        };
        assert_eq!(release, Some(MediaEffect::Release(old.session())));
        assert!(matches!(
            f.finish_media(EffectOutcome::Succeeded),
            Some(MediaEffect::Acquire(_))
        ));
        assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
        let current = f.start_recording();
        assert_ne!(current.session(), old.session());
        for stale in [
            MediaCompletion::RecordingStart(old, EffectOutcome::Succeeded),
            MediaCompletion::Finalization(old, EffectOutcome::Failed),
            MediaCompletion::Release(old.session(), EffectOutcome::Succeeded),
        ] {
            assert_eq!(f.core.complete_media(stale), None);
        }
        assert_eq!(f.status().actual, ActualState::StartingRecording);
        assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
        assert_eq!(f.status().actual, ActualState::Recording);
        assert_eq!(f.media.recorder, Some(current));
    }
}

#[test]
fn disarm_finalizes_once_and_releases_even_on_finalization_failure() {
    for already_finalizing in [false, true] {
        let mut f = Fixture::restore(DesiredState::Armed);
        assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
        let recording = f.start_recording();
        assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
        let finalize = Some(MediaEffect::Finalize(recording));
        if already_finalizing {
            let effect = f.core.stop_recording();
            assert_eq!(effect, finalize);
            f.dispatch(effect);
            assert_eq!(f.commit(Command::Disarm), None);
        } else {
            assert_eq!(f.commit(Command::Disarm), finalize);
        }
        assert_eq!(f.status().actual, ActualState::Stopping);
        assert_eq!(f.core.start_recording(), None);
        assert_eq!(
            f.finish_media(EffectOutcome::Failed),
            Some(MediaEffect::Release(recording.session()))
        );
        assert_eq!(f.status().actual, ActualState::Stopping);
        assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
        assert_eq!(f.status().actual, ActualState::Disarmed);
        assert_eq!(
            f.status().last_media_failure,
            Some(MediaFailure::Finalization)
        );
        assert_eq!(f.media.session, None);
        assert_eq!(f.media.recorder, None);
    }
}

#[test]
fn deferred_admission_requires_the_same_ready_and_active_session() {
    for stabilize in [false, true] {
        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, ALLOWED)
        else {
            panic!("expected acquisition");
        };
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(rejected)) = core.detector_activity(session, true)
        else {
            panic!("expected recording start");
        };
        assert_eq!(
            core.complete_media(MediaCompletion::RecordingCapacityRejected(rejected)),
            None
        );
        assert_eq!(core.detector_activity(session, !stabilize), None);
        let retry = core.recording_capacity_available(session);
        if stabilize {
            assert_eq!(retry, None);
            assert!(matches!(
                core.detector_activity(session, true),
                Some(MediaEffect::StartRecording(_))
            ));
        } else {
            let Some(MediaEffect::StartRecording(recording)) = retry else {
                panic!("uninterrupted activity must retry");
            };
            assert_ne!(recording, rejected);
            assert_eq!(
                core.complete_media(MediaCompletion::RecordingCapacityRejected(rejected)),
                None
            );
            assert_eq!(core.recording_capacity_available(session), None);
            core.complete_media(MediaCompletion::RecordingStart(
                recording,
                EffectOutcome::Succeeded,
            ));
            assert_eq!(
                core.stop_recording(),
                Some(MediaEffect::Finalize(recording))
            );
            assert_eq!(
                core.complete_media(MediaCompletion::Finalization(
                    recording,
                    EffectOutcome::Succeeded
                )),
                None
            );
            assert_eq!(core.recording_capacity_available(session), None);
        }
    }
}

#[test]
fn camera_loss_reuses_teardown_and_fences_old_session_reports() {
    enum LossAt {
        Idle,
        Active,
        Starting(EffectOutcome),
    }
    for case in [
        LossAt::Idle,
        LossAt::Active,
        LossAt::Starting(EffectOutcome::Succeeded),
        LossAt::Starting(EffectOutcome::Failed),
        LossAt::Starting(EffectOutcome::Cancelled),
    ] {
        let mut f = Fixture::restore(DesiredState::Armed);
        let session = f.media.session.unwrap();
        f.finish_media(EffectOutcome::Succeeded);

        match case {
            LossAt::Idle => {
                let effect = f.report_media(MediaCompletion::SourceLost(session));
                assert_eq!(effect, Some(MediaEffect::Release(session)));
            }
            LossAt::Active => {
                let recording = f.start_recording();
                f.finish_media(EffectOutcome::Succeeded);
                let effect = f.report_media(MediaCompletion::SourceLost(session));
                assert_eq!(effect, Some(MediaEffect::Finalize(recording)));
            }
            LossAt::Starting(outcome) => {
                let recording = f.start_recording();
                let effect = f.report_media(MediaCompletion::SourceLost(session));
                assert_eq!(effect, Some(MediaEffect::CancelRecordingStart(recording)));
                assert_eq!(
                    f.finish_media(outcome),
                    match outcome {
                        EffectOutcome::Succeeded => Some(MediaEffect::Finalize(recording)),
                        EffectOutcome::Failed | EffectOutcome::Cancelled => {
                            Some(MediaEffect::Release(session))
                        }
                    }
                );
            }
        }
        if let Some(MediaEffect::Finalize(_)) = f.media.pending {
            assert_eq!(f.report_media(MediaCompletion::SourceLost(session)), None);
            assert_eq!(
                f.finish_media(EffectOutcome::Succeeded),
                Some(MediaEffect::Release(session))
            );
        }
        if !matches!(case, LossAt::Starting(EffectOutcome::Failed)) {
            assert_eq!(
                f.status().last_media_failure,
                Some(MediaFailure::SourceLost)
            );
        }
        assert_eq!(f.status().desired, DesiredState::Armed);
        assert_eq!(f.finish_media(EffectOutcome::Failed), None);
        assert_eq!(f.status().actual, ActualState::Stopping);
        assert!(matches!(
            f.finish_media(EffectOutcome::Succeeded),
            Some(MediaEffect::ScheduleRetry { delay, .. }) if delay == Duration::from_millis(100)
        ));
        let replacement = f.expire_retry();
        assert_ne!(session, replacement);
        f.finish_media(EffectOutcome::Succeeded);
        assert_eq!(f.report_media(MediaCompletion::SourceLost(session)), None);
        assert_eq!(f.core.detector_activity(session, true), None);
        assert_eq!(f.status().actual, ActualState::Armed);
    }
}

#[test]
fn camera_loss_discards_deferred_admission() {
    let (mut core, Some(MediaEffect::Acquire(old))) =
        Orchestrator::new(DesiredState::Armed, ALLOWED)
    else {
        panic!("expected acquisition");
    };
    core.complete_media(MediaCompletion::Acquisition(old, EffectOutcome::Succeeded));
    let Some(MediaEffect::StartRecording(recording)) = core.detector_activity(old, true) else {
        panic!("expected recording start");
    };
    core.complete_media(MediaCompletion::RecordingCapacityRejected(recording));
    assert_eq!(
        core.complete_media(MediaCompletion::SourceLost(old)),
        Some(MediaEffect::Release(old))
    );
    assert_eq!(core.recording_capacity_available(old), None);
    let Some(MediaEffect::ScheduleRetry { retry, .. }) =
        core.complete_media(MediaCompletion::Release(old, EffectOutcome::Succeeded))
    else {
        panic!("expected backoff after release");
    };
    let Some(MediaEffect::Acquire(new)) = core.complete_media(MediaCompletion::RetryElapsed(retry))
    else {
        panic!("expected replacement session");
    };
    core.complete_media(MediaCompletion::Acquisition(new, EffectOutcome::Succeeded));
    assert_eq!(core.recording_capacity_available(old), None);
    assert_eq!(core.recording_capacity_available(new), None);
    assert!(matches!(
        core.detector_activity(new, true),
        Some(MediaEffect::StartRecording(_))
    ));
}

#[test]
fn stabilization_during_start_finalizes_the_late_success() {
    let mut f = Fixture::restore(DesiredState::Armed);
    let session = f.media.session.unwrap();
    f.finish_media(EffectOutcome::Succeeded);
    let effect = f.core.detector_activity(session, true);
    let Some(MediaEffect::StartRecording(recording)) = effect else {
        panic!("expected start");
    };
    f.dispatch(effect);
    assert_eq!(f.core.detector_activity(session, false), None);
    assert_eq!(
        f.finish_media(EffectOutcome::Succeeded),
        Some(MediaEffect::Finalize(recording))
    );
    assert_eq!(f.finish_media(EffectOutcome::Succeeded), None);
    assert_eq!(f.status().actual, ActualState::Armed);
}

#[test]
fn activation_during_finalization_restarts_only_if_still_active_and_armed() {
    for (stabilize, disarm) in [(false, false), (true, false), (false, true)] {
        let mut f = Fixture::restore(DesiredState::Armed);
        let session = f.media.session.unwrap();
        f.finish_media(EffectOutcome::Succeeded);
        let start = f.core.detector_activity(session, true);
        f.dispatch(start);
        f.finish_media(EffectOutcome::Succeeded);
        let stop = f.core.detector_activity(session, false);
        assert!(matches!(stop, Some(MediaEffect::Finalize(_))));
        f.dispatch(stop);

        assert_eq!(f.core.detector_activity(session, true), None);
        if stabilize {
            assert_eq!(f.core.detector_activity(session, false), None);
        }
        if disarm {
            assert_eq!(f.commit(Command::Disarm), None);
        }
        let next = f.finish_media(EffectOutcome::Succeeded);
        if disarm {
            assert_eq!(next, Some(MediaEffect::Release(session)));
        } else if stabilize {
            assert_eq!(next, None);
            assert_eq!(f.status().actual, ActualState::Armed);
        } else {
            assert!(
                matches!(next, Some(MediaEffect::StartRecording(id)) if id.session() == session)
            );
            assert_ne!(next, start);
        }
    }
}
