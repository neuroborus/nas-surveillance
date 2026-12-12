mod signals;

use super::*;
use crate::{
    camera::{PhysicalOpen, with_physical_open_probe},
    delivery::{
        CheckedDeliveryAdapter, Checkpoint, DeliveryAdapter, DeliveryLoop, DeliveryNotice,
        Dispatch, NoticeOutcome, Operation, PartRequest, PayloadError, PayloadIo, PreparedPart,
        PreparedReader, Receipt, SendOutcome, SourceReader, SourceSpan,
    },
    orchestrator::AdapterAvailability,
    service::runtime::{
        BoundInterface, CheckedArchiveRuntime as ArchiveRuntime, RuntimeError, StartupCancellation,
    },
    storage::{
        MediaError, PreflightError, PreflightFailure, StoragePreflight, StorageRole, TransferLane,
    },
};
use std::{
    io::{Cursor, Read, Seek, SeekFrom, Write},
    os::unix::fs::DirBuilderExt,
    sync::{Weak, mpsc::Sender},
};

pub(super) fn checked(settings: &Settings) -> StoragePreflight {
    drop(MediaStorage::open(settings).unwrap());
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&settings.storage().scratch_path)
        .unwrap();
    StoragePreflight::check(settings).unwrap()
}

fn reopen(settings: &Settings) -> Result<crate::storage::PreparedMediaStorage, MediaError> {
    MediaStorage::prepare(settings, StoragePreflight::check(settings).unwrap())
}

#[derive(Default)]
struct FakeDelivery {
    effects: Effects,
    bound: Mutex<Vec<(RouteId, Weak<Operation>)>>,
    secondary: Arc<AtomicUsize>,
    withdraw_proof: Arc<AtomicBool>,
    panic_on_selection: Arc<AtomicBool>,
    wait_for_stop: bool,
    cleanup: Option<Mutex<Receiver<()>>>,
    panic_on_cleanup: bool,
    selection_probe: Option<Box<dyn Fn() + Send + Sync>>,
    panic_on_attempt: Option<Arc<AtomicBool>>,
}

impl CheckedDeliveryAdapter for FakeDelivery {
    fn verify_route(&self, route: RouteId) -> bool {
        if let Some(probe) = &self.selection_probe {
            probe();
        }
        assert!(
            route != RouteId(2002) || !self.panic_on_selection.load(Ordering::Acquire),
            "fixture delivery scheduler panic"
        );
        route == RouteId(2001)
            || (route == RouteId(2002) && self.secondary.load(Ordering::Acquire) == 1)
    }

    fn bind_attempt(&self, route: RouteId, operation: &Arc<Operation>) -> bool {
        let mut bound = self.bound.lock().unwrap();
        bound.retain(|(_, operation)| operation.strong_count() > 0);
        if !self.verify_route(route) {
            return false;
        }
        bound.push((route, Arc::downgrade(operation)));
        true
    }

    fn verify_attempt(&self, route: RouteId, operation: &Operation) -> bool {
        assert!(
            !self
                .panic_on_attempt
                .as_ref()
                .is_some_and(|panic| panic.load(Ordering::Acquire)),
            "injected delivery worker panic under the store mutex"
        );
        !self.withdraw_proof.load(Ordering::Acquire)
            && self.verify_route(route)
            && self
                .bound
                .lock()
                .unwrap()
                .iter()
                .any(|(id, bound)| *id == route && std::ptr::eq(bound.as_ptr(), operation))
    }
}

struct Payload(Cursor<Vec<u8>>);

impl PayloadIo for Payload {
    fn read(&mut self, buf: &mut [u8], _: &Operation) -> io::Result<usize> {
        self.0.read(buf)
    }

    fn seek(&mut self, position: SeekFrom, _: &Operation) -> io::Result<u64> {
        self.0.seek(position)
    }
}

impl DeliveryAdapter for FakeDelivery {
    type Payload = Payload;

    fn prepare(
        &self,
        mut source: SourceReader<'_>,
        _: PartRequest,
        limit: u64,
        operation: &Operation,
    ) -> Result<PreparedPart<Payload>, PayloadError> {
        if self.verify_attempt(RouteId(2002), operation) {
            self.effects.add("second-attempt-bound");
            eventually(|| {
                (self.secondary.load(Ordering::Acquire) == 2 || operation.is_cancelled())
                    .then_some(())
            });
        }
        let end = source.byte_len();
        let mut bytes = Vec::new();
        (&mut source)
            .take(limit + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| PayloadError::Io)?;
        if bytes.len() as u64 > limit {
            return Err(PayloadError::Size);
        }
        Ok(PreparedPart {
            source: SourceSpan { start: 0, end },
            last: true,
            payload: Payload(Cursor::new(bytes)),
        })
    }

    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Payload>>,
        operation: &Operation,
    ) -> SendOutcome {
        self.effects.add("send");
        assert_eq!(dispatch.route(), RouteId(2001));
        assert!(self.verify_attempt(dispatch.route(), operation));
        if self.wait_for_stop {
            operation.wait_cancelled();
            self.effects.add("send-cancelled");
            if let Some(cleanup) = &self.cleanup {
                let _ = cleanup.lock().unwrap().recv_timeout(ARCHIVE_WAIT);
            }
            assert!(!self.panic_on_cleanup, "fixture delivery cleanup panic");
            return SendOutcome::Ambiguous;
        }
        let mut head = [0; 8];
        dispatch.read_exact(&mut head).unwrap();
        assert_eq!(&head[4..], b"ftyp");
        self.secondary.store(1, Ordering::Release);
        SendOutcome::Accepted(Receipt::new("fake-receipt".into()).unwrap())
    }

    fn notify(&self, _: DeliveryNotice, _: &Operation) -> NoticeOutcome {
        self.effects.add("notice-send");
        NoticeOutcome::Delivered
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_records_and_revalidates_the_alternate_adapter() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(true);
    let preflight = checked(&settings);
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let secondary = Arc::new(AtomicUsize::new(0));
    let delivery = FakeDelivery {
        effects: effects.clone(),
        secondary: secondary.clone(),
        ..FakeDelivery::default()
    };
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let replay = MediaStorage::prepare(&settings, preflight)
        .unwrap()
        .startup_replay();
    let store = replay.shared_storage();
    let runtime = ArchiveRuntime::start_replay(
        settings,
        replay,
        startup,
        (),
        {
            let detector = detector.clone();
            move |capture, mode, cancelled| {
                assert!(matches!(mode, SourceMode::Surveillance));
                let capture = capture
                    .start_synthetic_surveillance(SyntheticInput::default(), cancelled.clone())?;
                Ok(Box::new(GeneratedSource {
                    capture,
                    detector: detector.clone(),
                }))
            }
        },
        |_, _, _| Ok(BoundInterface::default().with_delivery(delivery)),
    )
    .unwrap();
    let transport = Transport(runtime.control());
    let wrong_pair = ControlOrigin {
        actor: ALICE.actor,
        route: BOB.route,
    };
    assert_eq!(
        transport.reply(wrong_pair, Command::Arm),
        Reply::Denied(Denial::Unauthorized)
    );
    assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
    assert_eq!(
        reopen(&fixture.archive_settings(true)).err(),
        Some(MediaError::State(StorageError::Busy))
    );

    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|status| status.camera == TrackState::Running);
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    effects.wait("capture-audio");
    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= 2).then_some(())
    });
    detector.trigger(400, 1, 100);
    transport.actual(ActualState::Recording);
    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= 3 && effects.count("capture-audio") >= 42).then_some(())
    });
    for at in [800, 1000, 1200, 1400, 1600] {
        detector.gray(at, 1, 100, true);
    }

    let db = fixture.connect();
    let part = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT part FROM media WHERE phase = 'ready' AND part IS NOT NULL",
            [],
            |row| row.get::<_, i64>(0),
        )
        .ok()
    });
    // The preview producer arrives in a later lane. Release this fixture's
    // hold through the canonical store before exercising archive delivery.
    {
        let mut store = store.lock().unwrap();
        let [incident] = store
            .storage()
            .recent_incidents()
            .unwrap()
            .try_into()
            .unwrap();
        store.fail_preview(incident.id).unwrap();
    }
    drop(store);
    assert_eq!(
        part,
        eventually_within(ARCHIVE_WAIT, || {
            db.query_row(
                "SELECT m.part FROM media m JOIN media_jobs j ON j.media = m.id
             JOIN delivery_parts p ON p.job = j.id
             WHERE j.kind = 'archive' AND j.route = 2001 AND j.confirmed
               AND p.receipt = 'fake-receipt'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .ok()
        })
    );
    eventually_within(WAIT, || {
        (effects.count("second-attempt-bound") == 1).then_some(())
    });
    secondary.store(2, Ordering::Release);
    eventually(|| {
        db.query_row(
            "SELECT 1 FROM delivery_attempts a JOIN media_jobs j ON j.id = a.job
             WHERE j.route = 2002 AND a.outcome = 'dispatch_not_started' AND NOT j.confirmed",
            [],
            |_| Ok(()),
        )
        .ok()
    });
    assert_eq!(effects.count("send"), 1);
    archived_file(&fixture, part, true);
    runtime.shutdown().unwrap();
    assert_eq!(
        reopen(&fixture.archive_settings(true))
            .unwrap()
            .startup_replay()
            .intent(),
        DesiredState::Armed
    );
}

#[test]
fn checked_runtime_rolls_back_bind_failure_and_cancel_before_effects() {
    for cancel_during_bind in [false, true] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings(false);
        let preflight = checked(&settings);
        let mut store = MediaStorage::open(&settings).unwrap();
        store
            .storage_mut()
            .commit_intent(DesiredState::Armed)
            .unwrap();
        seed_delivery(&mut store);
        drop(store);

        let effects = Effects::default();
        let startup = StartupCancellation::default();
        let result = thread::scope(|scope| {
            let (entered, binding) = mpsc::channel();
            let (release, cancelled) = mpsc::channel();
            if cancel_during_bind {
                let startup = startup.clone();
                scope.spawn(move || {
                    binding.recv_timeout(WAIT).unwrap();
                    assert!(startup.cancel());
                    release.send(()).unwrap();
                });
            }
            ArchiveRuntime::start_composed(
                settings,
                preflight,
                startup,
                (),
                {
                    let effects = effects.clone();
                    move |_, _, _| {
                        effects.add("open");
                        Err(CaptureError::WorkerFailed)
                    }
                },
                {
                    let effects = effects.clone();
                    move |_, control, _| {
                        assert!(matches!(
                            control.submit(ALICE, Command::Disarm),
                            Err(Admission::Stopped)
                        ));
                        if !cancel_during_bind {
                            return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
                        }
                        entered.send(())?;
                        cancelled.recv_timeout(WAIT)?;
                        Ok(BoundInterface::default()
                            .with_delivery(FakeDelivery {
                                effects: effects.clone(),
                                ..FakeDelivery::default()
                            })
                            .with_session(move |_, _| {
                                effects.add("poll");
                                Ok(())
                            }))
                    }
                },
            )
        });
        if cancel_during_bind {
            assert!(matches!(result, Err(RuntimeError::Cancelled)));
        } else {
            assert!(matches!(result, Err(RuntimeError::Interface(error))
                if error.downcast_ref::<io::Error>().unwrap().kind() == io::ErrorKind::InvalidInput));
        }
        assert!(effects.0.lock().unwrap().is_empty());
        assert_eq!(
            reopen(&fixture.archive_settings(false))
                .unwrap()
                .startup_replay()
                .intent(),
            DesiredState::Armed
        );
    }
}

fn seed_delivery(store: &mut MediaStorage) {
    let now = clock_ms();
    let part = store.start_incident(now).unwrap();
    let media = store.begin_archive(part).unwrap();
    store
        .grow(media, 1, 4)
        .unwrap()
        .output
        .unwrap()
        .write_all(b"test")
        .unwrap();
    store.fail_preview(part.incident).unwrap();
    store.publish(media, now, &[]).unwrap();
}

#[test]
fn checked_delivery_retries_notice_when_proof_is_withdrawn_after_dispatch() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2001");
    let mut store = MediaStorage::open(&settings).unwrap();
    let part = store.start_incident(clock_ms()).unwrap();
    store.fail_preview(part.incident).unwrap();
    let store = Arc::new(Mutex::new(store));
    let effects = Effects::default();
    let withdraw_proof = Arc::new(AtomicBool::new(false));
    let mut scheduler = DeliveryLoop::checked(
        Arc::clone(&store),
        FakeDelivery {
            effects: effects.clone(),
            withdraw_proof: withdraw_proof.clone(),
            ..FakeDelivery::default()
        },
    )
    .unwrap();
    let (dispatched, dispatch) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let resume = Mutex::new(resume);
    scheduler.set_checkpoint_hook(move |stage| {
        if stage == Checkpoint::AfterNoticeDispatch {
            dispatched.send(()).unwrap();
            resume.lock().unwrap().recv_timeout(WAIT).unwrap();
        }
    });
    let due = clock_ms() + 60_000;
    let pending = || store.lock().unwrap().select_notice(due, |_| true).unwrap();
    let notice = pending().unwrap();
    scheduler.tick().unwrap();
    dispatch.recv_timeout(WAIT).unwrap();
    assert!(pending().is_none());
    withdraw_proof.store(true, Ordering::Release);
    release.send(()).unwrap();
    eventually(|| pending().filter(|restored| *restored == notice));
    assert_eq!(effects.count("notice-send"), 0);
}

struct FailingCapture {
    source: TestSource,
    fail: Arc<AtomicBool>,
    status_gate: Option<(Sender<()>, Receiver<()>)>,
    dropping: Sender<()>,
    cleanup: Receiver<()>,
}

impl Drop for FailingCapture {
    fn drop(&mut self) {
        let _ = self.dropping.send(());
        let _ = self.cleanup.recv_timeout(ARCHIVE_WAIT);
    }
}

impl SourceSession for FailingCapture {
    fn status(&self) -> CaptureStatus {
        if self.fail.load(Ordering::Acquire) {
            if let Some((entered, release)) = &self.status_gate {
                entered.send(()).unwrap();
                release.recv_timeout(WAIT).unwrap();
            }
            panic!("fixture capture panic");
        }
        self.source.status()
    }

    fn elapsed(&self) -> Duration {
        self.source.elapsed()
    }

    fn first_video_ready_at(&self) -> Option<Duration> {
        self.source.first_video_ready_at()
    }

    fn take_event(&self) -> Option<CaptureEvent> {
        self.source.take_event()
    }

    fn take_gray(&self) -> Option<GraySample> {
        self.source.take_gray()
    }

    fn take_unit(&self) -> Option<MediaLease> {
        self.source.take_unit()
    }

    fn quiesce(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.source.quiesce(drain)
    }

    fn drain(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.source.drain(drain)
    }

    fn stop(&mut self) -> Result<(), CaptureError> {
        self.source.stop()
    }
}

#[test]
fn checked_runtime_coordinator_failure_cancels_active_send_and_wakes_join() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let mut store = MediaStorage::open(&settings).unwrap();
    seed_delivery(&mut store);
    drop(store);
    let effects = Effects::default();
    let delivery = FakeDelivery {
        effects: effects.clone(),
        wait_for_stop: true,
        ..FakeDelivery::default()
    };
    let fail = Arc::new(AtomicBool::new(false));
    let source = TestSource::new(effects.clone(), None);
    let (dropping, capture_dropping) = mpsc::channel();
    let (release, cleanup) = mpsc::channel();
    let mut capture = Some(FailingCapture {
        source: source.clone(),
        fail: fail.clone(),
        status_gate: None,
        dropping,
        cleanup,
    });
    let runtime = ArchiveRuntime::start_composed(
        settings,
        preflight,
        StartupCancellation::default(),
        (),
        move |_, _, _| Ok(Box::new(capture.take().unwrap())),
        |_, _, _| Ok(BoundInterface::default().with_delivery(delivery)),
    )
    .unwrap();
    let transport = Transport(runtime.control());
    let joined = thread::spawn(move || runtime.join());
    let release_cleanup = release;
    effects.wait("send");
    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|status| status.camera == TrackState::Running);
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    fail.store(true, Ordering::Release);
    capture_dropping.recv_timeout(WAIT).unwrap();
    effects.wait("send-cancelled");
    assert!(matches!(
        transport.0.submit(ALICE, Command::Arm),
        Err(Admission::Stopped)
    ));
    assert!(!joined.is_finished());
    release_cleanup.send(()).unwrap();
    eventually(|| joined.is_finished().then_some(()));
    assert!(matches!(
        joined.join().unwrap(),
        Err(RuntimeError::WorkerStopped("coordinator"))
    ));
    assert_eq!(
        reopen(&fixture.archive_settings(false))
            .unwrap()
            .startup_replay()
            .intent(),
        DesiredState::Armed
    );
}

#[test]
fn checked_runtime_reports_scratch_replacement_for_all_physical_modes() {
    let fixture = Fixture::new();
    let settings = Settings::parse(
        &fixture
            .settings_text("2001, 2002", 120)
            .replace("/dev/video0", "/dev/null/scratch-fixture-camera")
            .replace("enabled = true", "enabled = false"),
    )
    .unwrap();
    let preflight = checked(&settings);
    let scratch = settings.storage().scratch_path.clone();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let runtime = ArchiveRuntime::start_composed(
        settings,
        preflight,
        StartupCancellation::default(),
        (),
        {
            let observed = observed.clone();
            move |capture, mode, cancelled| {
                let events = observed.clone();
                with_physical_open_probe(
                    move |step| events.lock().unwrap().push((mode, step)),
                    || open_source(capture, mode, cancelled),
                )
            }
        },
        move |_, _, _| {
            fs::rename(&scratch, scratch.with_extension("original"))?;
            fs::DirBuilder::new().mode(0o700).create(&scratch)?;
            Ok(BoundInterface::default())
        },
    )
    .unwrap();
    let transport = Transport(runtime.control());
    let expected = PreflightError::Directory {
        role: StorageRole::Scratch,
        kind: PreflightFailure::IdentityChanged,
    };
    for kind in [ManualKind::Snapshot, ManualKind::Clip] {
        eventually(
            || match manual_call(&transport, ALICE, ManualCommand::Capture(kind)) {
                Err(ManualError::Busy | ManualError::Unavailable) => None,
                Err(ManualError::ScratchRejected(error)) => {
                    assert_eq!(error, expected);
                    Some(())
                }
                _ => panic!("expected the checked scratch rejection"),
            },
        );
    }
    transport.intent(Command::Arm, DesiredState::Armed);
    eventually(|| {
        transport
            .notices()
            .iter()
            .any(|notice| {
                notice.notice == Notice::SourceOpenFailed(CaptureError::ScratchRejected(expected))
            })
            .then_some(())
    });
    runtime.shutdown().unwrap();
    let seen = observed.lock().unwrap();
    for mode in [
        SourceMode::Snapshot,
        SourceMode::Clip,
        SourceMode::Surveillance,
    ] {
        let mut recorded = seen
            .iter()
            .filter_map(|(opened, step)| (*opened == mode).then_some(*step));
        assert_eq!(
            recorded.next(),
            Some(PhysicalOpen::VerifyScratch),
            "{mode:?}"
        );
        assert!(
            recorded.all(|step| step == PhysicalOpen::VerifyScratch),
            "{mode:?}"
        );
    }
}

#[test]
fn checked_runtime_shutdown_fences_poll_results() {
    use crate::telegram::{
        Error, Failure, Update,
        control::{PollSource, Step},
        service::Adapter,
        tests::{lookup_client, use_storage_policy},
    };

    struct ShutdownDuringPoll(Control, usize);
    impl PollSource for ShutdownDuringPoll {
        fn poll(&mut self, _: i64, _: u32, _: usize) -> Result<Vec<Update>, Error> {
            self.1 += 1;
            self.0.request_shutdown();
            Err(Error::Terminal(Failure::Rejected))
        }
    }

    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let (stopped, poll_stopped) = mpsc::channel();
    let runtime = ArchiveRuntime::start_composed(
        settings,
        preflight,
        StartupCancellation::default(),
        (),
        open_source,
        move |settings, control, store| {
            let mut client = lookup_client(settings);
            use_storage_policy(&mut client, store);
            let mut adapter = Adapter::new(control, Arc::new(client), 1, None)?;
            Ok(BoundInterface::default().with_session(move |control, _| {
                let mut source = ShutdownDuringPoll(control, 0);
                for _ in 0..2 {
                    assert_eq!(
                        adapter.step_with_source(&mut source, Instant::now, || false),
                        Step::Stopped
                    );
                }
                assert_eq!(source.1, 1);
                assert_eq!(adapter.offset(), 1);
                stopped.send(())?;
                Ok(())
            }))
        },
    )
    .unwrap();
    poll_stopped.recv_timeout(WAIT).unwrap();
    runtime.join().unwrap();
}

#[test]
fn checked_runtime_terminal_poll_failure_leaves_armed_capture_running() {
    use crate::telegram::{
        Error, Failure, Update,
        control::{PollSource, Step},
        service::Adapter,
        tests::{lookup_client, use_storage_policy},
    };
    struct Poll(u8);
    impl PollSource for Poll {
        fn poll(&mut self, _: i64, _: u32, _: usize) -> Result<Vec<Update>, Error> {
            self.0 += 1;
            match self.0 {
                1 => Ok(Vec::new()),
                2 => Err(Error::Terminal(Failure::Rejected)),
                _ => panic!("a terminal polling session must stay stopped"),
            }
        }
    }

    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let mut store = MediaStorage::open(&settings).unwrap();
    store
        .storage_mut()
        .commit_intent(DesiredState::Armed)
        .unwrap();
    drop(store);
    let (fault, fail) = mpsc::channel();
    let (report, fault_seen) = mpsc::channel();
    let effects = Effects::default();
    let source = TestSource::new(effects.clone(), None);
    let runtime = ArchiveRuntime::start_composed(
        settings,
        preflight,
        StartupCancellation::default(),
        (),
        {
            let source = source.clone();
            move |_, _, _| Ok(Box::new(source.clone()))
        },
        move |settings, control, store| {
            let mut client = lookup_client(settings);
            use_storage_policy(&mut client, store);
            let mut adapter = Adapter::new(control, Arc::new(client), 0, None)?;
            Ok(BoundInterface::default().with_session(move |control, _| {
                let mut source = Poll(0);
                assert_eq!(
                    adapter
                        .step_with_source(&mut source, Instant::now, || control.is_shutting_down()),
                    Step::Ready
                );
                if fail.recv_timeout(WAIT).is_ok() {
                    let step = adapter
                        .step_with_source(&mut source, Instant::now, || control.is_shutting_down());
                    assert_eq!(
                        adapter.step_with_source(&mut source, Instant::now, || false),
                        step
                    );
                    report.send(step)?;
                }
                Ok(())
            }))
        },
    )
    .unwrap();
    let transport = Transport(runtime.control());
    transport.wait_state(|status| status.camera == TrackState::Running);
    source.gray(0, 1, 0, true);
    transport.wait_state(|status| status.lifecycle.adapter == AdapterAvailability::Available);
    fault.send(()).unwrap();
    assert_eq!(
        fault_seen.recv_timeout(WAIT).unwrap(),
        Step::Fault(Error::Terminal(Failure::Rejected))
    );
    let status =
        transport.wait_state(|status| status.lifecycle.adapter == AdapterAvailability::Unavailable);
    assert_eq!(status.lifecycle.desired, DesiredState::Armed);
    assert_eq!(status.camera, TrackState::Running);
    assert_eq!(effects.count("stop"), 0);
    runtime.shutdown().unwrap();
    assert_eq!(
        reopen(&fixture.archive_settings(false))
            .unwrap()
            .startup_replay()
            .intent(),
        DesiredState::Armed
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_capture_only_retries_the_replay_writer_after_pressure() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let store = MediaStorage::open(&settings).unwrap();
    let detector = TestSource::new(Effects::default(), None);
    let (db, incident, media, part) =
        stage_interrupted_archive(&fixture, fixture.archive_settings(false), store, detector);
    Storage::open(&settings)
        .unwrap()
        .commit_intent(DesiredState::Disarmed)
        .unwrap();
    let replay = MediaStorage::prepare(&settings, preflight)
        .unwrap()
        .startup_replay();
    let store = replay.shared_storage();
    let admission = store.lock().unwrap().startup_admission().unwrap();
    let set_available = store.lock().unwrap().archive_available_override();
    set_available(Some(0));
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let runtime =
        ArchiveRuntime::start_replay(settings, replay, startup, (), open_source, |_, _, _| {
            Ok(BoundInterface::default())
        })
        .unwrap();
    eventually_within(ARCHIVE_WAIT, || admission.complete().then_some(()));
    let row = || {
        db.query_row(
            "SELECT phase, part FROM media WHERE id = ?",
            [media],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )
    };
    assert_eq!(row().unwrap(), ("writing".into(), part));
    // Service-owned v11 writers resume on the publisher after startup opens
    // admission. Keep pressure in place until that worker observes it.
    eventually_within(ARCHIVE_WAIT, || {
        store
            .lock()
            .unwrap()
            .recovery_failures()
            .iter()
            .any(|failure| {
                failure.error == MediaError::Pressure
                    && failure.transition == crate::storage::RecoveryTransition::Recording
            })
            .then_some(())
    });
    set_available(None);
    drop(set_available);
    drop(store);
    wait_for_archive(&Transport(runtime.control()), incident);
    assert_eq!(row().unwrap(), ("ready".into(), part));
    archived_file(&fixture, part, false);
    assert_eq!(
        db.query_row("SELECT count(*) FROM delivery_attempts", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    runtime.shutdown().unwrap();
}

#[test]
fn checked_runtime_shutdown_fences_completed_manual_capture() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let mut replay = MediaStorage::prepare(&settings, preflight)
        .unwrap()
        .startup_replay();
    while replay.advance_durable(|| false).unwrap() != crate::storage::StartupProgress::Complete {}
    let storage = replay.shared_storage();
    drop(replay);

    let source = TestSource::new(Effects::default(), None);
    let (windows, staged) = mpsc::channel();
    let service = Service::start_coordinator(
        Arc::new(settings),
        TestRecorder::default(),
        TestPublication::default(),
        {
            let source = source.clone();
            move |_, _, _| Ok(Box::new(source.clone()))
        },
        (
            ServiceStorage::Archive(storage),
            |store: &mut Storage, write: IntentWrite| store.commit_intent(write.desired()),
            true,
        ),
        ManualBuilder {
            windows,
            gate: None,
            payload: b"manual fixture".to_vec(),
        },
    )
    .unwrap();
    let transport = Transport(service.control());
    assert!(transport.0.commit_startup(|| true));
    transport.intent(Command::Arm, DesiredState::Armed);
    source.gray(200, 1, 0, true);
    transport.actual(ActualState::Armed);

    let (prepared, handoff) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    *transport.0.signals.before_manual_handoff.lock().unwrap() = Some(Box::new(move || {
        prepared.send(()).unwrap();
        let _ = gate.recv_timeout(WAIT);
    }));
    let scratch = manual_scratch(&fixture);
    let ticket = manual_ticket(
        &transport,
        ALICE,
        ManualCommand::Capture(ManualKind::Snapshot),
    );
    transport.state();
    source
        .state
        .lock()
        .unwrap()
        .manual_units
        .push_back(manual_video(&scratch, 1, 0));
    assert_eq!(staged.recv_timeout(WAIT).unwrap(), (3, 1));
    handoff.recv_timeout(WAIT).unwrap();
    transport.0.request_shutdown();
    resume.send(()).unwrap();

    assert!(matches!(
        manual_result(ticket, ALICE),
        Err(ManualError::Stopped)
    ));
    service.shutdown().unwrap();
    assert!(reopen(&fixture.archive_settings(false)).is_ok());
}

#[test]
fn checked_runtime_shutdown_fences_inflight_recording_admission() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let replay = MediaStorage::prepare(&settings, preflight)
        .unwrap()
        .startup_replay();
    let (entered, admission) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    replay
        .shared_storage()
        .lock()
        .unwrap()
        .stall_next_recording_admission(move || {
            entered.send(()).unwrap();
            let _ = gate.recv_timeout(WAIT);
        });
    let source = TestSource::new(Effects::default(), None);
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let runtime = ArchiveRuntime::start_replay(
        settings,
        replay,
        startup,
        (),
        {
            let source = source.clone();
            move |_, _, _| Ok(Box::new(source.clone()))
        },
        |_, _, _| Ok(BoundInterface::default()),
    )
    .unwrap();
    trigger_first_recording(&Transport(runtime.control()), &source);
    admission.recv_timeout(WAIT).unwrap();
    runtime.control().request_shutdown();
    resume.send(()).unwrap();
    runtime.join().unwrap();
    assert_no_recording(&fixture.connect());
}

fn trigger_first_recording(transport: &Transport, source: &TestSource) {
    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|status| status.camera == TrackState::Running);
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(400, 1, 100);
}

fn assert_no_recording(db: &Connection) {
    let counts = db
        .query_row(
            "SELECT (SELECT count(*) FROM sqlite_sequence WHERE name = 'incidents'),
                    (SELECT count(*) FROM media)",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 0));
}

#[test]
fn checked_runtime_capture_only_protects_workspaces_and_runs_maintenance() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    Storage::open(&settings)
        .unwrap()
        .commit_intent(DesiredState::Disarmed)
        .unwrap();
    let db = Connection::open(settings.storage().state_path.join("surveillance.db")).unwrap();
    let replay = MediaStorage::prepare(&settings, preflight)
        .unwrap()
        .startup_replay();
    let storage = replay.shared_storage();
    let spool = storage.lock().unwrap().transfer_spool();
    let (one_workspace, unit) = spool.workspace_filesystem_boundary();
    // This video-only fixture's recording grant fits in the headroom on its own.
    spool.set_workspace_available(one_workspace);
    let source = TestSource::new(Effects::default(), None);
    let protected_at_open = Arc::new(AtomicBool::new(false));
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let runtime = ArchiveRuntime::start_replay(
        settings,
        replay,
        startup,
        (),
        {
            let source = source.clone();
            let spool = spool.clone();
            let protected_at_open = Arc::clone(&protected_at_open);
            move |_, _, _| {
                protected_at_open.store(spool.is_workspace_protected(), Ordering::Release);
                Ok(Box::new(source.clone()))
            }
        },
        |_, _, _| Ok(BoundInterface::default()),
    )
    .unwrap();
    let transport = Transport(runtime.control());
    trigger_first_recording(&transport, &source);
    assert!(protected_at_open.load(Ordering::Acquire));
    eventually(|| {
        transport
            .notices()
            .iter()
            .any(|entry| entry.notice == Notice::MediaFailed(MediaFailure::RecordingStart))
            .then_some(())
    });
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    transport.actual(ActualState::Disarmed);
    assert_no_recording(&db);
    spool.set_workspace_available(u64::MAX);

    let legacy_rows = || {
        db.query_row(
            "SELECT count(*) FROM media WHERE part IS NULL AND automatic_preview = 0",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    {
        let mut store = storage.lock().unwrap();
        let now = clock_ms();
        let media = store.begin_spool(None).unwrap();
        store
            .grow(media, unit, 0)
            .unwrap()
            .source
            .write_all(b"legacy")
            .unwrap();
        store.publish(media, now, &[RouteId(2001)]).unwrap();
        let jobs = store.all_jobs_after_at(media, None, now).unwrap();
        let [(job, _)] = jobs.as_slice() else {
            panic!("expected one legacy spool job");
        };
        let lease = store.lease(*job).unwrap();
        store.confirm(&lease).unwrap();
        assert_eq!(legacy_rows(), 1);
        seed_delivery(&mut store);
    }

    // This media was published after startup replay completed.
    eventually(|| (legacy_rows() == 0).then_some(()));
    assert!(
        storage
            .lock()
            .unwrap()
            .select_notice(clock_ms(), |_| true)
            .unwrap()
            .is_some()
    );
    drop(storage);
    runtime.shutdown().unwrap();
    assert_eq!(
        db.query_row("SELECT count(*) FROM delivery_attempts", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn checked_runtime_revokes_retained_spool_without_holding_idle_custody() {
    for fail_bind in [true, false] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings(false);
        let preflight = checked(&settings);
        let (retained, spool) = mpsc::channel();
        let result = ArchiveRuntime::start_checked(
            settings,
            preflight,
            StartupCancellation::default(),
            move |_, _, spool| {
                assert_eq!(
                    spool
                        .reserve(
                            TransferLane::Preview,
                            Instant::now() + WAIT,
                            Default::default(),
                        )
                        .err(),
                    Some(MediaError::Unavailable)
                );
                retained.send(spool)?;
                if fail_bind {
                    return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
                }
                Ok(BoundInterface::default())
            },
        );
        let spool = spool.recv_timeout(WAIT).unwrap();
        let reserve = || {
            spool.reserve(
                TransferLane::Preview,
                Instant::now() + WAIT,
                Default::default(),
            )
        };
        let settings = fixture.archive_settings(false);
        if fail_bind {
            assert!(matches!(result, Err(RuntimeError::Interface(_))));
        } else {
            let runtime = result.unwrap();
            eventually(|| spool.is_ready().then_some(()));
            let workspace = reserve().unwrap();
            runtime.shutdown().unwrap();
            // The active workspace extends custody. The escaped capability
            // still rejects new work while that workspace keeps the owner alive.
            assert_eq!(
                reopen(&settings).err(),
                Some(MediaError::State(StorageError::Busy))
            );
            assert_eq!(reserve().err(), Some(MediaError::Unavailable));
            drop(workspace);
        }
        assert_eq!(reserve().err(), Some(MediaError::Unavailable));
        assert!(reopen(&settings).is_ok());
    }
}

#[test]
fn checked_runtime_fatal_delivery_fences_peers_before_joining_attempt() {
    assert!(matches!(
        fatal_delivery(false),
        Err(RuntimeError::Delivery(MediaError::State(
            StorageError::Database
        )))
    ));
}

#[test]
fn checked_runtime_delivery_panic_fences_peers_before_joining_attempt() {
    let result = fatal_delivery(true);
    assert!(
        matches!(
            &result,
            Err(RuntimeError::Teardown { primary, cleanup })
                if matches!(**primary, RuntimeError::WorkerStopped("delivery"))
                    && matches!(**cleanup, RuntimeError::Delivery(MediaError::Unavailable))
        ),
        "{result:?}"
    );
}

#[test]
fn checked_runtime_scheduler_panic_precedes_replay_storage_poison() {
    delivery_panic_precedes_replay_storage_poison(false, false);
}

#[test]
fn checked_runtime_delivery_worker_panic_precedes_replay_storage_poison() {
    delivery_panic_precedes_replay_storage_poison(true, false);
}

#[test]
fn checked_runtime_delivery_worker_panic_precedes_live_preview_storage_poison() {
    delivery_panic_precedes_replay_storage_poison(true, true);
}

fn delivery_panic_precedes_replay_storage_poison(worker: bool, live_previews: bool) {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let mut store = MediaStorage::open(&settings).unwrap();
    seed_delivery(&mut store);
    drop(store);
    let mut replay = MediaStorage::prepare(&settings, preflight)
        .unwrap()
        .startup_replay();
    let storage = replay.shared_storage();
    let (replay_ready, at_replay) = mpsc::channel();
    let (resume_replay, replay_gate) = mpsc::channel();
    let pause_replay = move || {
        replay_ready.send(()).unwrap();
        replay_gate.recv_timeout(WAIT).unwrap();
    };
    if live_previews {
        replay.before_live_preview_lock(pause_replay);
    } else {
        replay.before_owned_credit_lock(pause_replay);
    }

    let (before_panic, at_panic) = mpsc::channel();
    let (panic_now, panic_gate) = mpsc::channel();
    let panic_gate = Mutex::new(panic_gate);
    let at_checkpoint = move || {
        before_panic.send(()).unwrap();
        panic_gate.lock().unwrap().recv_timeout(WAIT).unwrap();
    };
    let panic_on_attempt = Arc::new(AtomicBool::new(false));
    let (selection_probe, worker_probe): (Option<Box<dyn Fn() + Send + Sync>>, _) = if worker {
        (None, Some(at_checkpoint))
    } else {
        (
            Some(Box::new(move || {
                at_checkpoint();
                panic!("injected scheduler panic under the store mutex");
            })),
            None,
        )
    };
    let adapter = FakeDelivery {
        selection_probe,
        panic_on_attempt: worker.then(|| panic_on_attempt.clone()),
        ..FakeDelivery::default()
    };
    let (scheduler_held, at_scheduler) = mpsc::channel();
    let (resume_scheduler, scheduler_gate) = mpsc::channel();
    let scheduler_gate = Mutex::new(scheduler_gate);
    let hold_scheduler_at = if worker {
        Checkpoint::WorkerSpawned
    } else {
        Checkpoint::SchedulerUnwound
    };
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let runtime = ArchiveRuntime::start_replay(
        settings,
        replay,
        startup,
        (),
        |_, _, _| panic!("unexpected source"),
        move |_, _, _| {
            Ok(
                BoundInterface::default().with_delivery_checkpoint(adapter, move |checkpoint| {
                    match checkpoint {
                        stage if stage == hold_scheduler_at => {
                            scheduler_held.send(()).unwrap();
                            scheduler_gate.lock().unwrap().recv_timeout(WAIT).unwrap();
                        }
                        Checkpoint::AfterMarker if let Some(probe) = &worker_probe => {
                            probe();
                            panic_on_attempt.store(true, Ordering::Release);
                        }
                        _ => {}
                    }
                }),
            )
        },
    )
    .unwrap();
    at_replay.recv_timeout(WAIT).unwrap();
    at_panic.recv_timeout(WAIT).unwrap();
    if worker {
        at_scheduler.recv_timeout(WAIT).unwrap();
    }
    panic_now.send(()).unwrap();
    if !worker {
        at_scheduler.recv_timeout(WAIT).unwrap();
    }
    eventually(|| storage.is_poisoned().then_some(()));
    resume_replay.send(()).unwrap();
    // Replay must report while the scheduler cannot handle or join the panic.
    let lane = if worker {
        "automatic-delivery"
    } else {
        "delivery"
    };
    let control = runtime.control();
    eventually(|| {
        control
            .signals
            .failures
            .lock()
            .unwrap()
            .has_cleanup()
            .then_some(())
    });
    // Wait for delivery to stop before allowing another scheduler turn.
    let delivery = control
        .signals
        .delivery_stop
        .lock()
        .unwrap()
        .clone()
        .unwrap();
    eventually(|| delivery.is_stopped().then_some(()));
    resume_scheduler.send(()).unwrap();
    let result = runtime.join();
    assert!(
        matches!(
            &result,
            Err(RuntimeError::Teardown { primary, cleanup })
                if matches!(**primary, RuntimeError::WorkerStopped(name) if name == lane)
                    && matches!(**cleanup, RuntimeError::Replay(MediaError::State(StorageError::Busy)))
        ),
        "{result:?}"
    );
}

fn fatal_delivery(panic: bool) -> Result<(), RuntimeError> {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let preflight = checked(&settings);
    let mut store = MediaStorage::open(&settings).unwrap();
    seed_delivery(&mut store);
    drop(store);
    let db = fixture.connect();
    let effects = Effects::default();
    let (release, cleanup) = mpsc::channel();
    let panic_on_selection = Arc::new(AtomicBool::new(false));
    let delivery = FakeDelivery {
        effects: effects.clone(),
        wait_for_stop: true,
        panic_on_cleanup: panic,
        cleanup: Some(Mutex::new(cleanup)),
        panic_on_selection: panic_on_selection.clone(),
        ..FakeDelivery::default()
    };
    let (peer_stopped, peer) = mpsc::channel();
    let session_effects = effects.clone();
    // Let delivery poison the store before the coordinator can poll a stop.
    let resume_coordinator = panic.then(|| {
        let (resume, gate) = mpsc::channel();
        COORDINATOR_START_GATE.set(Some(gate));
        resume
    });
    let runtime = ArchiveRuntime::start_checked(
        settings,
        preflight,
        StartupCancellation::default(),
        |_, _, _| {
            Ok(BoundInterface::default()
                .with_delivery(delivery)
                .with_session(move |control, _| {
                    session_effects.add("peer-started");
                    eventually_within(ARCHIVE_WAIT, || control.is_shutting_down().then_some(()));
                    peer_stopped.send(())?;
                    Ok(())
                }))
        },
    )
    .unwrap();
    let control = runtime.control();
    let joined = thread::spawn(move || runtime.join());
    // Drop this sender before joining on any failing assertion.
    let release_attempt = release;
    effects.wait("send");
    effects.wait("peer-started");
    if panic {
        panic_on_selection.store(true, Ordering::Release);
    } else {
        db.execute("DROP INDEX delivery_open_jobs", []).unwrap();
    }
    effects.wait("send-cancelled");
    peer.recv_timeout(WAIT).unwrap();
    if let Some(resume) = resume_coordinator {
        resume.send(()).unwrap();
    }
    assert!(matches!(
        control.submit(ALICE, Command::Arm),
        Err(Admission::Stopped)
    ));
    assert!(!joined.is_finished());
    release_attempt.send(()).unwrap();
    joined.join().unwrap()
}

#[test]
fn joining_owner_keeps_phase_failure_reported_after_teardown() {
    for prior_fatal in [false, true] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings(false);
        let preflight = checked(&settings);
        let runtime = ArchiveRuntime::start_checked(
            settings,
            preflight,
            StartupCancellation::default(),
            |_, _, _| Ok(BoundInterface::default()),
        )
        .unwrap();
        let control = runtime.control();
        if prior_fatal {
            control.record_runtime_failure(RuntimeError::WorkerStopped("earlier fatal"));
        }
        control.record_cleanup(RuntimeError::WorkerStopped("teardown"));
        control.request_shutdown();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !runtime.owner_finished() {
            assert!(Instant::now() < deadline, "owner did not finish");
            thread::sleep(Duration::from_millis(5));
        }
        control.record_runtime_failure(RuntimeError::WorkerStopped("diagnostic phase"));
        let error = runtime.join().unwrap_err().to_string();
        let phase = error.find("diagnostic phase").unwrap();
        let cleanup = error.find("teardown").unwrap();
        if prior_fatal {
            assert!(error.find("earlier fatal").unwrap() < phase);
        } else {
            assert!(phase < cleanup);
        }
        assert_eq!(error.matches("diagnostic phase").count(), 1);
        assert_eq!(error.matches("teardown").count(), 1);
    }
}
