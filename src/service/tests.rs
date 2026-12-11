use std::{
    fs,
    path::{Path, PathBuf},
};

use rusqlite::Connection;

use super::*;
use crate::camera::{CaptureEvent, GraySample, TrackStatus, VideoEncoder};
use crate::storage::EventPart;

const WAIT: Duration = Duration::from_secs(3);
const ALICE: ControlOrigin = ControlOrigin {
    actor: Some(crate::orchestrator::ActorId(1001)),
    route: Some(RouteId(2001)),
};
const BOB: ControlOrigin = ControlOrigin {
    actor: Some(crate::orchestrator::ActorId(1002)),
    route: Some(RouteId(2002)),
};

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "service-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
            ));
        fs::create_dir_all(&root).unwrap();
        Self(root)
    }

    fn settings(&self) -> Settings {
        Settings::parse(
            &include_str!("../../config.example.toml")
                .replace("/data/", &format!("{}/", self.0.display()))
                .replace(
                    "control = []",
                    "control = [{ actor = 1001, route = 2001 }, { actor = 1002, route = 2002 }]",
                )
                .replace("delivery_routes = []", "delivery_routes = [2001, 2002]")
                .replace(
                    "startup_timeout_seconds = 15",
                    "startup_timeout_seconds = 2",
                )
                .replace("pending_parts = 16", "pending_parts = 1"),
        )
        .unwrap()
    }

    fn connect(&self) -> Connection {
        Connection::open(self.0.join("state/surveillance.db")).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn eventually<T>(mut inspect: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(result) = inspect() {
            return result;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for fixture state"
        );
        thread::sleep(POLL);
    }
}

struct Transport(Control);

impl Transport {
    fn ticket(&self, origin: ControlOrigin, command: Command) -> RequestTicket {
        self.0.submit(origin, command).unwrap()
    }

    fn reply(&self, origin: ControlOrigin, command: Command) -> Reply {
        let reply = self.ticket(origin, command).wait(WAIT).unwrap();
        assert_eq!(reply.requester, origin);
        reply.result
    }

    fn state(&self) -> ServiceStatus {
        let Reply::Status(state) = self.reply(BOB, Command::Status) else {
            panic!("expected status")
        };
        state
    }

    fn wait_state(&self, matches: impl Fn(ServiceStatus) -> bool) -> ServiceStatus {
        eventually(|| {
            let state = self.state();
            matches(state).then_some(state)
        })
    }

    fn actual(&self, actual: ActualState) -> ServiceStatus {
        self.wait_state(|state| state.lifecycle.actual == actual)
    }

    fn intent(&self, command: Command, desired: DesiredState) {
        assert_eq!(self.reply(ALICE, command), Reply::Acknowledged(desired));
    }

    fn notices(&self) -> Vec<Notification> {
        std::iter::from_fn(|| self.0.take_notification()).collect()
    }
}

fn track(state: TrackState, generation: u64) -> TrackStatus {
    TrackStatus {
        state,
        generation,
        discontinuities: 0,
    }
}

struct SourceState {
    tracks: CaptureStatus,
    time: Duration,
    gray: Option<GraySample>,
    events: VecDeque<CaptureEvent>,
    units: usize,
    stop_failures: usize,
}

#[derive(Clone)]
struct TestSource {
    state: Arc<Mutex<SourceState>>,
    effects: Effects,
    release: Option<Arc<AtomicBool>>,
}

impl TestSource {
    fn new(effects: Effects, release: Option<Arc<AtomicBool>>) -> Self {
        let tracks = CaptureStatus {
            camera: track(TrackState::Running, 1),
            microphone: track(TrackState::Running, 1),
            encoder: VideoEncoder::Software,
            scratch_used: 0,
        };
        Self {
            state: Arc::new(Mutex::new(SourceState {
                tracks,
                time: Duration::ZERO,
                gray: None,
                events: VecDeque::new(),
                units: 0,
                stop_failures: 0,
            })),
            effects,
            release,
        }
    }

    fn gray(&self, time_ms: u64, generation: u64, brightness: u8, valid: bool) {
        self.queue_gray(time_ms, generation, brightness, valid);
        eventually(|| self.state.lock().unwrap().gray.is_none().then_some(()));
    }

    fn queue_gray(&self, time_ms: u64, generation: u64, brightness: u8, valid: bool) {
        let mut state = self.state.lock().unwrap();
        assert!(state.gray.is_none());
        let timestamp = Duration::from_millis(time_ms);
        state.time = timestamp;
        state.gray = Some(GraySample {
            generation,
            timestamp,
            width: 320,
            height: 180,
            pixels: vec![brightness; if valid { 320 * 180 } else { 1 }],
        });
    }

    fn event(&self, source: Source, track: TrackStatus, kind: EventKind) {
        let mut state = self.state.lock().unwrap();
        match source {
            Source::Camera => state.tracks.camera = track,
            Source::Microphone => state.tracks.microphone = track,
        }
        let at = state.time;
        state.events.push_back(CaptureEvent {
            source,
            generation: track.generation,
            at,
            kind,
            occurrences: 1,
        });
    }

    fn trigger(&self, base: u64, generation: u64, brightness: u8) {
        self.gray(base, generation, brightness, true);
        self.gray(base + 200, generation, brightness, true);
    }
}

impl SourceSession for TestSource {
    fn status(&self) -> CaptureStatus {
        self.state.lock().unwrap().tracks
    }

    fn elapsed(&self) -> Duration {
        self.state.lock().unwrap().time
    }

    fn first_video_ready_at(&self) -> Option<Duration> {
        Some(Duration::ZERO)
    }

    fn take_event(&self) -> Option<CaptureEvent> {
        self.state.lock().unwrap().events.pop_front()
    }

    fn take_gray(&self) -> Option<GraySample> {
        self.state.lock().unwrap().gray.take()
    }

    fn take_unit(&self) -> Option<MediaLease> {
        let mut state = self.state.lock().unwrap();
        if state.units == 0 {
            return None;
        }
        state.units -= 1;
        Some(MediaLease::empty_fixture())
    }

    fn stop(&mut self) -> Result<(), CaptureError> {
        self.effects.add("stop");
        {
            let mut state = self.state.lock().unwrap();
            if state.stop_failures != 0 {
                state.stop_failures -= 1;
                return Err(CaptureError::ShutdownTimeout);
            }
        }
        if let Some(release) = &self.release {
            eventually(|| release.load(Ordering::Acquire).then_some(()));
        }
        self.effects.add("stopped");
        Ok(())
    }
}

#[derive(Default, Clone)]
struct Effects(Arc<Mutex<Vec<&'static str>>>);

impl Effects {
    fn add(&self, name: &'static str) {
        self.0.lock().unwrap().push(name);
    }

    fn count(&self, name: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|&&effect| effect == name)
            .count()
    }

    fn wait(&self, name: &str) {
        eventually(|| (self.count(name) != 0).then_some(()));
    }
}

#[derive(Default)]
struct TestRecorder {
    effects: Effects,
    parts: VecDeque<EventPart>,
    backlog: Arc<Mutex<VecDeque<EventPart>>>,
    stall_start: bool,
    finish_start: Option<Arc<AtomicBool>>,
    capacity: Option<Arc<AtomicBool>>,
    starts: Arc<Mutex<Vec<(RecordingId, Duration)>>>,
    read: bool,
    writes: VecDeque<Result<RecorderInput, RecordingWriteError>>,
    active: bool,
}

impl Recorder for TestRecorder {
    fn observe(
        &mut self,
        _: SessionId,
        unit: MediaLease,
    ) -> Result<RecorderInput, RecordingWriteError> {
        if self.read {
            assert_eq!(unit.read_at(0, &mut [0]).unwrap(), 1);
        }
        self.effects.add("unit");
        if self.active {
            self.writes
                .pop_front()
                .unwrap_or(Ok(RecorderInput::Written))
        } else {
            Ok(RecorderInput::Buffered)
        }
    }

    fn start(
        &mut self,
        id: RecordingId,
        triggered_at: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart {
        self.starts.lock().unwrap().push((id, triggered_at));
        self.effects.add("record");
        if self.stall_start {
            eventually(|| cancelled.load(Ordering::Acquire).then_some(()));
            self.effects.add("cancel");
            return RecorderStart::Cancelled;
        }
        if let Some(finish) = &self.finish_start {
            eventually(|| finish.load(Ordering::Acquire).then_some(()));
        }
        if self
            .capacity
            .as_ref()
            .is_some_and(|capacity| !capacity.load(Ordering::Acquire))
        {
            return RecorderStart::CapacityRejected;
        }
        self.active = true;
        RecorderStart::Started
    }

    fn capacity_available(&mut self, _: SessionId) -> bool {
        let available = self
            .capacity
            .as_ref()
            .is_none_or(|capacity| capacity.load(Ordering::Acquire));
        if available {
            self.effects.add("capacity-ready");
        }
        available
    }

    fn finalize(&mut self, _: RecordingId) -> EffectOutcome {
        self.active = false;
        if let Some(part) = self.parts.pop_front() {
            self.backlog.lock().unwrap().push_back(part);
        }
        self.effects.add("seal");
        EffectOutcome::Succeeded
    }

    fn release(&mut self, _: SessionId) {
        self.effects.add("release");
    }
}

#[derive(Default)]
struct TestPublication {
    unblock: Option<Arc<AtomicBool>>,
    attempts: Arc<Mutex<Vec<EventPart>>>,
    backlog: Arc<Mutex<VecDeque<EventPart>>>,
}

impl Publication for TestPublication {
    fn publish_next(&mut self, shutdown: &AtomicBool) -> PublicationProgress {
        let Some(part) = self.backlog.lock().unwrap().front().copied() else {
            return PublicationProgress::Idle;
        };
        self.attempts.lock().unwrap().push(part);
        if let Some(unblock) = self.unblock.take() {
            eventually(|| {
                (shutdown.load(Ordering::Acquire) || unblock.load(Ordering::Acquire)).then_some(())
            });
            return PublicationProgress::Retry;
        }
        assert_eq!(self.backlog.lock().unwrap().pop_front(), Some(part));
        PublicationProgress::Accepted
    }

    fn status(&mut self, _: &AtomicBool) -> PublicationStatus {
        PublicationStatus {
            archive_free_bytes: Some(5_000_000_000),
            pending_deliveries: Some(4),
        }
    }
}

fn launch(
    fixture: &Fixture,
    recorder: TestRecorder,
    publication: TestPublication,
    release: Option<Arc<AtomicBool>>,
) -> (Service, Transport, Receiver<TestSource>) {
    let effects = recorder.effects.clone();
    let (opened, sessions) = mpsc::channel();
    let service = Service::start_with(
        fixture.settings(),
        recorder,
        publication,
        move |_, _| {
            let source = TestSource::new(effects.clone(), release.clone());
            effects.add("open");
            opened.send(source.clone()).unwrap();
            Ok(Box::new(source))
        },
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    (service, transport, sessions)
}

#[test]
fn ready_requires_a_valid_current_frame_and_recovers_after_device_loss() {
    let fixture = Fixture::new();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder::default(),
        TestPublication::default(),
        None,
    );
    assert_eq!(
        transport.actual(ActualState::Disarmed).camera,
        TrackState::Stopped
    );
    transport.0.set_transport_available(true);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    let initializing = transport.wait_state(|state| state.camera == TrackState::Running);
    assert_eq!(initializing.lifecycle.actual, ActualState::Initializing);
    assert_eq!(
        initializing.lifecycle.adapter,
        AdapterAvailability::Available
    );
    assert!(initializing.calibration.is_none());

    source.gray(100, 1, 0, false);
    assert_eq!(
        transport.state().lifecycle.actual,
        ActualState::Initializing
    );
    source.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    source.gray(200, 1, 0, true);
    assert_eq!(
        transport.state().lifecycle.actual,
        ActualState::Initializing
    );
    source.gray(400, 2, 0, true);
    assert_eq!(
        transport.actual(ActualState::Armed).calibration,
        Some(Duration::from_millis(400))
    );

    source.event(
        Source::Microphone,
        track(TrackState::Exhausted, 1),
        EventKind::AudioDegraded(SourceFailure::Unavailable),
    );
    let degraded = transport.wait_state(|state| state.microphone == TrackState::Exhausted);
    assert_eq!(degraded.lifecycle.actual, ActualState::Armed);
    source.event(
        Source::Camera,
        track(TrackState::Exhausted, 2),
        EventKind::RetryExhausted,
    );
    let replacement = sessions.recv_timeout(WAIT).unwrap();
    replacement.gray(50, 1, 0, true);
    assert_eq!(
        transport
            .actual(ActualState::Armed)
            .lifecycle
            .last_media_failure,
        None
    );
    let notices = transport.notices();
    for destination in [RouteId(2001), RouteId(2002)] {
        for notice in [
            Notice::Started,
            Notice::TrackRecovered(Source::Camera),
            Notice::TrackFailed(Source::Microphone, SourceFailure::Unavailable),
            Notice::MediaFailed(MediaFailure::SourceLost),
            Notice::MediaRecovered,
        ] {
            assert!(
                notices
                    .iter()
                    .any(|entry| entry.destination == destination && entry.notice == notice)
            );
        }
    }
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    assert_eq!(
        transport.actual(ActualState::Disarmed).camera,
        TrackState::Stopped
    );
    service.shutdown().unwrap();
}

#[test]
fn calibration_deadline_releases_source_before_recovery() {
    let fixture = Fixture::new();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder::default(),
        TestPublication::default(),
        None,
    );
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    transport.wait_state(|state| state.camera == TrackState::Running);
    source.event(
        Source::Camera,
        track(TrackState::Reopening, 1),
        EventKind::Lost(SourceFailure::EndOfInput),
    );
    source.state.lock().unwrap().time = Duration::from_secs(2);
    let next = sessions.recv_timeout(WAIT).unwrap();
    assert_eq!(source.effects.count("stopped"), 1);
    next.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    service.shutdown().unwrap();
}

#[test]
fn calibration_deadline_counts_time_before_the_coordinator_observes_video() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let (opened, sessions) = mpsc::channel();
    let mut first = true;
    let service = Service::start_with(
        fixture.settings(),
        TestRecorder::default(),
        TestPublication::default(),
        move |_, _| {
            let source = TestSource::new(effects.clone(), None);
            if first {
                // Video was ready at zero, but the coordinator has yet to see it.
                source.state.lock().unwrap().time = Duration::from_secs(2);
                first = false;
            }
            opened.send(source.clone()).unwrap();
            Ok(Box::new(source))
        },
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    let expired = sessions.recv_timeout(WAIT).unwrap();
    let replacement = sessions.recv_timeout(WAIT).unwrap();
    assert_eq!(expired.effects.count("stopped"), 1);
    replacement.gray(100, 1, 0, true);
    assert_eq!(
        transport.actual(ActualState::Armed).calibration,
        Some(Duration::from_millis(100))
    );
    service.shutdown().unwrap();
}

#[test]
fn shutdown_rejects_a_queued_open_before_source_admission() {
    let fixture = Fixture::new();
    let settings = fixture.settings();
    let (_, initial) = Orchestrator::new(DesiredState::Armed, settings.control_origins());
    let Some(MediaEffect::Acquire(id)) = initial else {
        panic!("expected restored acquisition");
    };
    let shutdown = AtomicBool::new(false);

    thread::scope(|scope| {
        let (worker, port) = worker();
        worker.send(SourceOperation::Open(id, Arc::new(AtomicBool::new(false))));
        shutdown.store(true, Ordering::Release);
        scope.spawn(|| {
            workers::source(
                port,
                &settings,
                |_, _| panic!("shutdown must prevent opening capture"),
                &shutdown,
            );
        });
        assert!(matches!(
            eventually(|| worker.receive()),
            SourceReport::Opened(completed, None) if completed == id
        ));
    });
}

#[test]
fn blocked_write_keeps_status_and_shutdown_live_at_reply_capacity() {
    let fixture = Fixture::new();
    let (entered, writing) = mpsc::channel();
    let allow_commit = Arc::new(AtomicBool::new(false));
    let commit = Arc::clone(&allow_commit);
    let opens = Arc::new(AtomicUsize::new(0));
    let opened = Arc::clone(&opens);
    let service = Service::start_with(
        fixture.settings(),
        TestRecorder::default(),
        TestPublication::default(),
        move |_, _| {
            opened.fetch_add(1, Ordering::Relaxed);
            Err(CaptureError::WorkerStart)
        },
        move |storage, write| {
            entered.send(write).unwrap();
            eventually(|| commit.load(Ordering::Acquire).then_some(()));
            storage.commit_intent(write.desired())
        },
    )
    .unwrap();
    let transport = Transport(service.control());
    let mut arm = transport.ticket(ALICE, Command::Arm);
    assert_eq!(
        writing.recv_timeout(WAIT).unwrap().desired(),
        DesiredState::Armed
    );
    assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
    assert_eq!(transport.reply(BOB, Command::Disarm), Reply::Busy);
    assert_eq!(arm.try_recv(), Err(mpsc::TryRecvError::Empty));

    let mut held = Vec::new();
    for used in 2..=REPLIES {
        held.push(transport.ticket(BOB, Command::Status));
        if used < REPLIES {
            // A status round trip drains ingress without consuming held replies.
            assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
        }
    }
    for _ in 0..3 {
        assert!(matches!(
            transport.0.submit(BOB, Command::Disarm),
            Err(Admission::Busy)
        ));
    }
    transport.0.request_shutdown();
    drop(held);
    assert!(
        transport
            .wait_state(|state| state.shutting_down)
            .shutting_down
    );
    allow_commit.store(true, Ordering::Release);
    assert_eq!(
        arm.wait(WAIT).unwrap(),
        RoutedReply {
            requester: ALICE,
            result: Reply::Acknowledged(DesiredState::Armed),
        }
    );
    service.shutdown().unwrap();
    assert_eq!(opens.load(Ordering::Relaxed), 0);
    for route in [RouteId(2001), RouteId(2002)] {
        let notices = transport.0.signals.notices.lock().unwrap();
        let pending = &notices
            .iter()
            .find(|dest| dest.route == route)
            .unwrap()
            .pending;
        assert!(
            pending
                .iter()
                .any(|entry| entry.notice == Notice::ShuttingDown)
        );
        assert!(pending.iter().any(|entry| entry.notice == Notice::Stopped));
        assert_eq!(
            pending
                .iter()
                .filter(|entry| entry.notice == Notice::Pressure(Pressure::Control))
                .map(|entry| entry.occurrences)
                .collect::<Vec<_>>(),
            vec![3],
        );
    }

    let (restarted, replacement_transport, sessions) = launch(
        &fixture,
        TestRecorder::default(),
        TestPublication::default(),
        None,
    );
    sessions.recv_timeout(WAIT).unwrap();
    assert_eq!(
        replacement_transport
            .actual(ActualState::Initializing)
            .lifecycle
            .desired,
        DesiredState::Armed
    );
    restarted.shutdown().unwrap();
}

#[test]
fn full_ingress_rejects_before_accepting_and_shutdown_has_no_queue_slot() {
    let (commands, requests) = mpsc::sync_channel(INGRESS);
    let signals = Arc::new(Signals::new(&[RouteId(2002)]));
    let control = Control {
        commands,
        signals,
        coordinator: thread::current(),
    };
    let tickets: Vec<_> = (0..INGRESS)
        .map(|_| control.submit(BOB, Command::Status).unwrap())
        .collect();
    for _ in 0..3 {
        assert!(matches!(
            control.submit(ALICE, Command::Arm),
            Err(Admission::Busy)
        ));
    }
    control.request_shutdown();
    assert!(control.signals.shutdown.load(Ordering::Acquire));
    let requests: Vec<_> = requests.try_iter().collect();
    assert_eq!(requests.len(), INGRESS);
    assert!(
        requests
            .iter()
            .all(|request| request.command == Command::Status)
    );
    assert_eq!(control.take_notification().unwrap().occurrences, 3);
    assert!(control.take_notification().is_none());
    drop(tickets);
}

#[test]
fn rejected_control_and_failed_sqlite_transaction_do_not_acquire() {
    let fixture = Fixture::new();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder::default(),
        TestPublication::default(),
        None,
    );
    let db = fixture.connect();
    db.execute_batch(
        "CREATE TRIGGER reject_arm BEFORE UPDATE ON intent
         BEGIN SELECT RAISE(FAIL, 'test rejection'); END;",
    )
    .unwrap();
    for (origin, denial) in [
        (
            ControlOrigin {
                actor: None,
                route: ALICE.route,
            },
            Denial::MissingActor,
        ),
        (
            ControlOrigin {
                actor: ALICE.actor,
                route: None,
            },
            Denial::MissingRoute,
        ),
        (
            ControlOrigin {
                actor: ALICE.actor,
                route: BOB.route,
            },
            Denial::Unauthorized,
        ),
    ] {
        assert_eq!(transport.reply(origin, Command::Arm), Reply::Denied(denial));
        assert_eq!(
            transport.reply(origin, Command::Status),
            Reply::Denied(denial)
        );
    }
    assert!(
        transport
            .notices()
            .iter()
            .all(|entry| entry.notice == Notice::Started)
    );
    assert_eq!(
        transport.reply(BOB, Command::Arm),
        Reply::WriteFailed(StorageError::Constraint)
    );
    assert_eq!(
        transport.actual(ActualState::Disarmed).lifecycle.desired,
        DesiredState::Disarmed
    );
    assert!(sessions.try_recv().is_err());
    db.execute_batch("DROP TRIGGER reject_arm").unwrap();
    transport.intent(Command::Arm, DesiredState::Armed);
    sessions.recv_timeout(WAIT).unwrap();
    service.shutdown().unwrap();
}

#[test]
fn recorder_pressure_does_not_consume_cancel_or_release_capacity() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let recorder = TestRecorder {
        effects: effects.clone(),
        stall_start: true,
        ..TestRecorder::default()
    };
    let release = Arc::new(AtomicBool::new(false));
    let (service, transport, sessions) = launch(
        &fixture,
        recorder,
        TestPublication::default(),
        Some(Arc::clone(&release)),
    );
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    effects.wait("record");
    {
        let mut state = source.state.lock().unwrap();
        state.units = crate::camera::queue_limits(&fixture.settings())
            .into_iter()
            .sum::<usize>()
            + MEDIA_BATCH;
        state.stop_failures = 1;
    }
    let mut pressure = Vec::new();
    eventually(|| {
        pressure.extend(
            transport
                .notices()
                .into_iter()
                .filter(|entry| entry.notice == Notice::Pressure(Pressure::RecorderInput)),
        );
        (pressure.len() >= 2).then_some(())
    });
    assert_eq!(transport.state().recording, RecordingStatus::Starting);
    assert_eq!(pressure.len(), 2);
    assert!(pressure.iter().all(|entry| entry.occurrences == 1));
    assert_ne!(source.state.lock().unwrap().units, 0);

    transport.intent(Command::Disarm, DesiredState::Disarmed);
    effects.wait("cancel");
    let stopping = transport
        .wait_state(|state| state.lifecycle.last_media_failure == Some(MediaFailure::Release));
    assert_eq!(stopping.lifecycle.actual, ActualState::Stopping);
    transport.intent(Command::Arm, DesiredState::Armed);
    assert_eq!(transport.state().lifecycle.actual, ActualState::Stopping);
    assert!(sessions.try_recv().is_err());
    release.store(true, Ordering::Release);
    let next = sessions.recv_timeout(WAIT).unwrap();
    next.gray(0, 1, 0, true);
    assert_eq!(
        transport
            .actual(ActualState::Armed)
            .lifecycle
            .last_media_failure,
        None
    );
    assert!(effects.0.lock().unwrap().starts_with(&[
        "open", "record", "cancel", "release", "stop", "stop", "stopped", "open",
    ]));
    service.shutdown().unwrap();
}

#[test]
fn recorder_capacity_retries_continued_activity_with_the_original_trigger() {
    let fixture = Fixture::new();
    let capacity = Arc::new(AtomicBool::new(false));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let effects = Effects::default();
    let recorder = TestRecorder {
        effects: effects.clone(),
        capacity: Some(Arc::clone(&capacity)),
        starts: Arc::clone(&starts),
        ..TestRecorder::default()
    };
    let (service, transport, sessions) =
        launch(&fixture, recorder, TestPublication::default(), None);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    eventually(|| (starts.lock().unwrap().len() == 1).then_some(()));
    let rejected = transport.actual(ActualState::Armed);
    assert_eq!(rejected.recording, RecordingStatus::Idle);
    assert_eq!(rejected.lifecycle.last_media_failure, None);

    source.event(
        Source::Camera,
        track(TrackState::Reopening, 1),
        EventKind::Reopening { attempt: 1 },
    );
    transport.wait_state(|state| state.camera == TrackState::Reopening);
    capacity.store(true, Ordering::Release);
    effects.wait("capacity-ready");
    assert_eq!(transport.state().lifecycle.actual, ActualState::Armed);
    source.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    source.gray(600, 1, 100, true);
    source.gray(800, 2, 100, false);
    assert_eq!(transport.state().lifecycle.actual, ActualState::Armed);
    assert_eq!(starts.lock().unwrap().len(), 1);
    source.gray(1000, 2, 100, true);
    transport.actual(ActualState::Recording);
    let [(first, trigger), (second, retried)] =
        starts.lock().unwrap().as_slice().try_into().unwrap();
    assert_eq!(trigger, Duration::from_millis(400));
    assert_eq!(trigger, retried);
    assert_eq!(first.session(), second.session());
    assert_ne!(first, second);
    service.shutdown().unwrap();
}

#[test]
fn short_reopen_restarts_motion_confirmation() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let recorder = TestRecorder {
        effects: effects.clone(),
        ..TestRecorder::default()
    };
    let (service, transport, sessions) =
        launch(&fixture, recorder, TestPublication::default(), None);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.gray(200, 1, 100, true);
    source.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    source.gray(400, 2, 100, true);
    assert_eq!(transport.state().lifecycle.actual, ActualState::Armed);
    assert_eq!(effects.count("record"), 0);
    source.gray(600, 2, 100, true);
    transport.actual(ActualState::Recording);
    service.shutdown().unwrap();
}

#[test]
fn terminal_camera_loss_prevents_restart_after_sealing() {
    check_recording_restart(false);
}

#[test]
fn terminal_camera_loss_prevents_restart_after_failed_start() {
    check_recording_restart(true);
}

fn check_recording_restart(fail_start: bool) {
    for camera_lost in [false, true] {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let signals = Signals::new(settings.delivery_routes());
        let (storage, _storage_port) = worker();
        let (source, source_port) = worker();
        let (recorder, recorder_port) = worker();
        let (publisher, _publication_port) = worker();
        let (_commands, requests) = mpsc::sync_channel(INGRESS);
        let (units, _recorder_units) = mpsc::sync_channel(MEDIA_BATCH);
        let last_event = Mutex::new(None);
        let (core, initial) = Orchestrator::new(DesiredState::Armed, settings.control_origins());
        let mut coordinator = Coordinator {
            core,
            settings: &settings,
            signals: &signals,
            requests,
            storage,
            source,
            recorder,
            publisher,
            units,
            pending_intent: None,
            last_event: &last_event,
            media: None,
            retry: None,
            recording: RecordingStatus::Idle,
            recording_start: None,
            publication_in_flight: false,
            publication_failed: false,
            publication_status: PublicationStatus::default(),
            refresh_publication: Instant::now(),
            started: Instant::now(),
            shutting_down: false,
        };
        coordinator.dispatch(initial);
        let SourceOperation::Open(session, _) = source_port.commands.try_recv().unwrap() else {
            panic!("expected source acquisition");
        };
        let source = TestSource::new(Effects::default(), None);
        assert!(
            source_port
                .reports
                .try_send(SourceReport::Opened(
                    session,
                    Some(Box::new(source.clone())),
                ))
                .is_ok()
        );
        coordinator.poll_workers();
        let observe = |coordinator: &mut Coordinator<'_>, at, brightness| {
            source.queue_gray(at, 1, brightness, true);
            coordinator.poll_media();
        };
        observe(&mut coordinator, 0, 0);
        observe(&mut coordinator, 200, 100);
        observe(&mut coordinator, 400, 100);
        let RecordOperation::Start(recording, _, cancelled) =
            recorder_port.commands.try_recv().unwrap()
        else {
            panic!("expected first start");
        };
        if !fail_start {
            assert!(
                recorder_port
                    .reports
                    .try_send(RecordReport::Started(recording, EffectOutcome::Succeeded))
                    .is_ok()
            );
            coordinator.poll_workers();
        }
        for seconds in 1..=11 {
            observe(&mut coordinator, 400 + seconds * 1000, 100);
        }
        if !fail_start {
            assert!(matches!(
                recorder_port.commands.try_recv(),
                Ok(RecordOperation::Finalize(id)) if id == recording
            ));
        }
        observe(&mut coordinator, 11600, 0);
        observe(&mut coordinator, 11800, 0);

        if camera_lost {
            source.event(
                Source::Camera,
                track(TrackState::Exhausted, 1),
                EventKind::RetryExhausted,
            );
        }
        let report = if fail_start {
            RecordReport::Started(recording, EffectOutcome::Failed)
        } else {
            RecordReport::Finalized(recording, EffectOutcome::Succeeded)
        };
        assert!(recorder_port.reports.try_send(report).is_ok());
        // Both inputs are ready before the coordinator handles the report.
        coordinator.poll_workers();
        let command = recorder_port.commands.try_recv().unwrap();
        if camera_lost {
            assert!(matches!(command, RecordOperation::Release(id) if id == session));
            assert!(matches!(
                recorder_port.commands.try_recv(),
                Err(mpsc::TryRecvError::Empty)
            ));
            assert_eq!(coordinator.core.status().actual, ActualState::Stopping);
            assert_eq!(cancelled.load(Ordering::Acquire), fail_start);
        } else {
            assert!(matches!(
                command,
                RecordOperation::Start(id, trigger, _)
                    if id.session() == session && id != recording
                        && trigger == Duration::from_millis(11800)
            ));
        }
    }
}

#[test]
fn stabilization_while_starting_seals_a_late_success() {
    let fixture = Fixture::new();
    let finish_start = Arc::new(AtomicBool::new(false));
    let effects = Effects::default();
    let recorder = TestRecorder {
        finish_start: Some(Arc::clone(&finish_start)),
        effects: effects.clone(),
        ..TestRecorder::default()
    };
    let (service, transport, sessions) =
        launch(&fixture, recorder, TestPublication::default(), None);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    effects.wait("record");
    for seconds in 1..=11 {
        source.gray(400 + seconds * 1000, 1, 100, true);
    }
    assert_eq!(transport.state().recording, RecordingStatus::Starting);

    finish_start.store(true, Ordering::Release);
    effects.wait("seal");
    assert_eq!(
        transport.actual(ActualState::Armed).recording,
        RecordingStatus::Idle
    );
    assert_eq!(effects.count("record"), 1);
    assert_eq!(effects.count("seal"), 1);
    service.shutdown().unwrap();
}

#[test]
fn source_loss_seals_recording_and_publication_survives_disarm() {
    let fixture = Fixture::new();
    let mut storage = Storage::open(&fixture.settings()).unwrap();
    let part = storage.start_incident(1234).unwrap();
    let second_part = storage.start_incident(2345).unwrap();
    let backlog = Arc::new(Mutex::new(VecDeque::new()));
    let effects = Effects::default();
    let recorder = TestRecorder {
        effects: effects.clone(),
        parts: VecDeque::from([part, second_part]),
        backlog: Arc::clone(&backlog),
        ..TestRecorder::default()
    };
    let unblock = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let publication = TestPublication {
        unblock: Some(Arc::clone(&unblock)),
        attempts: Arc::clone(&attempts),
        backlog: Arc::clone(&backlog),
    };
    let (service, transport, sessions) = launch(&fixture, recorder, publication, None);
    let status = transport.wait_state(|state| state.publication.pending_deliveries == Some(4));
    assert_eq!(status.publication.archive_free_bytes, Some(5_000_000_000));
    assert_eq!(status.last_event.unwrap().triggered_at_ms, 2345);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    assert_eq!(
        transport.actual(ActualState::Recording).recording,
        RecordingStatus::Active
    );
    source.event(
        Source::Camera,
        track(TrackState::Exhausted, 1),
        EventKind::RetryExhausted,
    );
    eventually(|| (!attempts.lock().unwrap().is_empty()).then_some(()));
    let replacement = sessions.recv_timeout(WAIT).unwrap();
    replacement.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    replacement.state.lock().unwrap().units = 1;
    effects.wait("unit");
    replacement.trigger(200, 1, 100);
    transport.actual(ActualState::Recording);
    for seconds in 1..=11 {
        replacement.gray(400 + seconds * 1000, 1, 100, true);
    }
    transport.actual(ActualState::Armed);
    assert_eq!(effects.count("seal"), 2);
    assert_eq!(
        *backlog.lock().unwrap(),
        VecDeque::from([part, second_part])
    );
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    transport.actual(ActualState::Disarmed);
    assert!(effects.0.lock().unwrap().starts_with(&[
        "open", "record", "seal", "release", "stop", "stopped", "open",
    ]));

    assert_eq!(*attempts.lock().unwrap(), vec![part]);
    unblock.store(true, Ordering::Release);
    let mut recovered = false;
    let mut failed = false;
    eventually(|| {
        for entry in transport.notices() {
            recovered |= entry.notice == Notice::PublicationRecovered;
            failed |= entry.notice == Notice::PublicationFailed;
        }
        (recovered && failed).then_some(())
    });
    eventually(|| backlog.lock().unwrap().is_empty().then_some(()));
    assert_eq!(*attempts.lock().unwrap(), vec![part, part, second_part]);
    service.shutdown().unwrap();
}

#[test]
fn stalled_scratch_read_leaves_status_and_shutdown_responsive() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let (reading, entered) = mpsc::sync_channel(1);
    let release = Arc::new(AtomicBool::new(false));
    let resume = Arc::clone(&release);
    let capture =
        crate::camera::CaptureSession::stalled_read_fixture(&fixture.settings(), move || {
            reading.send(()).unwrap();
            eventually(|| resume.load(Ordering::Acquire).then_some(()));
        });
    let mut capture = Some(capture);
    let service = Service::start_with(
        fixture.settings(),
        TestRecorder {
            effects: effects.clone(),
            read: true,
            ..TestRecorder::default()
        },
        TestPublication::default(),
        move |_, _| Ok(Box::new(capture.take().unwrap())),
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    entered.recv_timeout(WAIT).unwrap();
    let mut status = transport.ticket(BOB, Command::Status);
    let first = status.wait(Duration::from_millis(500));
    transport.0.request_shutdown();
    status = transport.ticket(BOB, Command::Status);
    let shutting_down = status.wait(Duration::from_millis(500));
    release.store(true, Ordering::Release);
    service.shutdown().unwrap();
    assert!(matches!(first.unwrap().result, Reply::Status(state)
        if state.lifecycle.actual == ActualState::Armed));
    assert!(matches!(shutting_down.unwrap().result, Reply::Status(state) if state.shutting_down));
    assert_eq!(effects.count("release"), 1);
}

#[test]
fn startup_audio_backlog_reaches_recorder_without_pressure() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder {
            effects: effects.clone(),
            ..TestRecorder::default()
        },
        TestPublication::default(),
        None,
    );
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    transport.actual(ActualState::Initializing);
    let audio_backlog = crate::camera::queue_limits(&fixture.settings())[1];
    source.state.lock().unwrap().units = audio_backlog;
    assert_eq!(effects.count("unit"), 0);
    source.gray(100, 1, 0, true);
    eventually(|| (effects.count("unit") == audio_backlog).then_some(()));
    assert!(
        transport
            .notices()
            .iter()
            .all(|entry| entry.notice != Notice::Pressure(Pressure::RecorderInput))
    );
    service.shutdown().unwrap();
}

#[test]
fn coalesced_health_notices_follow_latest_transition_order() {
    let signals = Signals::new(&[RouteId(1), RouteId(2)]);
    let failure = Notice::TrackFailed(Source::Camera, SourceFailure::Timeout);
    let recovery = Notice::TrackRecovered(Source::Camera);
    signals.notify(failure, 1);
    signals.notify(recovery, 1);
    let latest = Notice::TrackFailed(Source::Camera, SourceFailure::ProcessExit);
    signals.notify(latest, 1);
    for expected in [(recovery, 1), (latest, 2)] {
        for destination in [RouteId(1), RouteId(2)] {
            let notification = signals.take_notification().unwrap();
            assert_eq!(notification.destination, destination);
            assert_eq!((notification.notice, notification.occurrences), expected);
        }
    }
    assert!(signals.take_notification().is_none());
}

#[test]
fn active_write_failure_seals_without_stabilization() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder {
            effects: effects.clone(),
            writes: VecDeque::from([
                Err(RecordingWriteError::StorageFull),
                Err(RecordingWriteError::StorageFull),
                Ok(RecorderInput::Buffered),
                Ok(RecorderInput::Written),
            ]),
            ..TestRecorder::default()
        },
        TestPublication::default(),
        None,
    );
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    transport.actual(ActualState::Recording);
    source.state.lock().unwrap().units = 1;
    let failure = RecordingWriteError::StorageFull;
    let state = transport.wait_state(|state| {
        state.lifecycle.recording_write_failure == Some(failure)
            && state.lifecycle.actual == ActualState::Armed
    });
    assert_eq!(state.recording, RecordingStatus::Idle);
    assert_eq!(state.camera, TrackState::Running);
    assert_eq!(effects.count("seal"), 1);
    assert!(
        transport
            .notices()
            .iter()
            .any(|entry| entry.notice == Notice::RecordingWriteFailed(failure))
    );
    for retry in 1..=2 {
        transport.intent(Command::Disarm, DesiredState::Disarmed);
        transport.actual(ActualState::Disarmed);
        transport.intent(Command::Arm, DesiredState::Armed);
        let source = sessions.recv_timeout(WAIT).unwrap();
        source.gray(0, 1, 0, true);
        assert_eq!(
            transport
                .actual(ActualState::Armed)
                .lifecycle
                .recording_write_failure,
            Some(failure)
        );
        source.trigger(200, 1, 100);
        assert_eq!(
            transport
                .actual(ActualState::Recording)
                .lifecycle
                .recording_write_failure,
            Some(failure)
        );
        source.state.lock().unwrap().units = 1;
        if retry == 1 {
            assert_eq!(
                transport
                    .actual(ActualState::Armed)
                    .lifecycle
                    .recording_write_failure,
                Some(failure)
            );
            assert_eq!(
                transport
                    .notices()
                    .into_iter()
                    .filter(|entry| entry.notice == Notice::RecordingWriteFailed(failure))
                    .count(),
                2
            );
        } else {
            eventually(|| (effects.count("unit") == 3).then_some(()));
            assert_eq!(
                transport.state().lifecycle.recording_write_failure,
                Some(failure)
            );
            assert!(
                transport
                    .notices()
                    .iter()
                    .all(|entry| entry.notice != Notice::RecordingWriteRecovered)
            );
            source.state.lock().unwrap().units = 1;
            let recovered =
                transport.wait_state(|state| state.lifecycle.recording_write_failure.is_none());
            assert_eq!(recovered.recording, RecordingStatus::Active);
            assert!(
                transport
                    .notices()
                    .iter()
                    .any(|entry| entry.notice == Notice::RecordingWriteRecovered)
            );
        }
    }
    service.shutdown().unwrap();
}
