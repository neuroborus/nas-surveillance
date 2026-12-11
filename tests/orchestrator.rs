use nas_surveillance::orchestrator::{
    ActorId, ActualState, AdapterAvailability, Command, ControlOrigin, ControlResult, Denial,
    DesiredState, EffectOutcome, IntentCompletion, IntentWrite, MediaCompletion, MediaEffect,
    MediaFailure, Orchestrator, RecordingId, RouteId, SessionId, Status,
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
}

impl FakeMedia {
    fn dispatch(&mut self, effect: MediaEffect) {
        match effect {
            MediaEffect::Acquire(session) => {
                assert!(self.session.replace(session).is_none());
            }
            MediaEffect::CancelAcquisition(session) => {
                assert_eq!(self.pending, Some(MediaEffect::Acquire(session)));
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
                if outcome == EffectOutcome::Failed {
                    self.session = None;
                }
                MediaCompletion::Acquisition(session, outcome)
            }
            MediaEffect::StartRecording(recording) => {
                if outcome == EffectOutcome::Failed {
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
            _ => panic!("cancellation leaves the original operation pending"),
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
        let next = self.core.complete_media(completion);
        self.dispatch(next);
        next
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

    assert_eq!(f.finish_media(EffectOutcome::Failed), None);
    assert_eq!(f.media.session, None);
    let failed = f.status();
    assert_eq!(failed.desired, DesiredState::Armed);
    assert_eq!(failed.actual, ActualState::Error);
    assert_eq!(failed.adapter, AdapterAvailability::Available);
    assert_eq!(failed.last_media_failure, Some(MediaFailure::Acquisition));
    assert_eq!(f.commit(Command::Disarm), None);
    assert_eq!(f.status().actual, ActualState::Disarmed);
    assert!(matches!(
        f.commit(Command::Arm),
        Some(MediaEffect::Acquire(_))
    ));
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
