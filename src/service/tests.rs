use std::{
    fs,
    path::{Path, PathBuf},
};

use rusqlite::Connection;

use super::*;
use crate::camera::{
    CaptureEvent, CaptureSession, GraySample, SyntheticInput, TrackStatus, VideoEncoder,
};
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
        self.settings_with_routes("2001, 2002")
    }

    fn settings_with_routes(&self, routes: &str) -> Settings {
        self.settings_with_delivery(routes, 120)
    }

    fn settings_with_delivery(&self, routes: &str, attempt_seconds: u32) -> Settings {
        Settings::parse(
            &include_str!("../../config.example.toml")
                .replace("/data/", &format!("{}/", self.0.display()))
                .replace(
                    "/run/surveillance/scratch",
                    self.0.join("scratch").to_str().unwrap(),
                )
                .replace(
                    "control = []",
                    "control = [{ actor = 1001, route = 2001 }, { actor = 1002, route = 2002 }]",
                )
                .replace(
                    "delivery_routes = []",
                    &format!("delivery_routes = [{routes}]"),
                )
                .replace(
                    "startup_timeout_seconds = 15",
                    "startup_timeout_seconds = 2",
                )
                .replace("pending_parts = 16", "pending_parts = 1")
                .replace(
                    "attempt_timeout_seconds = 120",
                    &format!("attempt_timeout_seconds = {attempt_seconds}"),
                ),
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
    manual_units: VecDeque<MediaLease>,
    empty_unit_gate: Option<Receiver<()>>,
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
                manual_units: VecDeque::new(),
                empty_unit_gate: None,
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
        if let Some(unit) = state.manual_units.pop_front() {
            return Some(unit);
        }
        if state.units == 0 {
            let gate = state.empty_unit_gate.take();
            drop(state);
            if let Some(gate) = gate {
                let _ = gate.recv_timeout(WAIT);
            }
            return None;
        }
        state.units -= 1;
        Some(MediaLease::empty_fixture())
    }

    fn quiesce(&mut self, _: &LeaseDrain) -> Result<(), CaptureError> {
        self.stop()
    }

    fn drain(&mut self, _: &LeaseDrain) -> Result<(), CaptureError> {
        Ok(())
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
    seal_gate: Option<Receiver<()>>,
    finish_start: Option<Arc<AtomicBool>>,
    capacity: Option<Arc<AtomicBool>>,
    starts: Arc<Mutex<Vec<(RecordingId, Duration)>>>,
    read: bool,
    held_video: Option<Arc<Mutex<Option<MediaLease>>>>,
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
        if matches!(unit.info().codec, crate::camera::Codec::H264 { .. }) {
            if let Some(held) = &self.held_video {
                held.lock().unwrap().get_or_insert(unit);
            }
            self.effects.add("video_unit");
        } else if unit.info().bytes > 0 {
            self.effects.add("audio_unit");
        }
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
        if let Some(gate) = self.seal_gate.take() {
            self.effects.add("sealing");
            gate.recv_timeout(WAIT).unwrap();
        }
        if let Some(part) = self.parts.pop_front() {
            self.backlog.lock().unwrap().push_back(part);
        }
        self.effects.add("seal");
        EffectOutcome::Succeeded
    }

    fn release(&mut self, _: SessionId) {
        if let Some(held) = &self.held_video {
            held.lock().unwrap().take();
        }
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
    publication: impl Publication,
    release: Option<Arc<AtomicBool>>,
) -> (Service, Transport, Receiver<TestSource>) {
    let effects = recorder.effects.clone();
    let (opened, sessions) = mpsc::channel();
    let service = Service::start_with(
        fixture.settings(),
        recorder,
        publication,
        move |_, _, _| {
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
        move |_, _, _| {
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
        worker.send(SourceOperation::Open(
            SourceOwner::Surveillance(id),
            SourceMode::Surveillance,
            Arc::new(AtomicBool::new(false)),
        ));
        shutdown.store(true, Ordering::Release);
        scope.spawn(|| {
            workers::source(
                port,
                &settings,
                |_, _, _| panic!("shutdown must prevent opening capture"),
                &shutdown,
            );
        });
        assert!(matches!(
            eventually(|| worker.receive()),
            SourceReport::Opened(SourceOwner::Surveillance(completed), None) if completed == id
        ));
    });
}

#[test]
fn committed_disarm_cancels_an_open_and_drains_its_late_session_before_rearm() {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let (opened, sessions) = mpsc::channel();
    let return_late = Arc::new(AtomicBool::new(false));
    let free_late = Arc::new(AtomicBool::new(false));
    let service = Service::start_with(
        fixture.settings(),
        TestRecorder::default(),
        TestPublication::default(),
        {
            let effects = effects.clone();
            let return_late = Arc::clone(&return_late);
            let free_late = Arc::clone(&free_late);
            move |_, _, cancelled| {
                let first = effects.count("open") == 0;
                let source =
                    TestSource::new(effects.clone(), first.then(|| Arc::clone(&free_late)));
                effects.add("open");
                opened.send(source.clone()).unwrap();
                if first {
                    eventually(|| cancelled.load(Ordering::Acquire).then_some(()));
                    effects.add("open-cancelled");
                    eventually(|| return_late.load(Ordering::Acquire).then_some(()));
                }
                Ok(Box::new(source))
            }
        },
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    let late = sessions.recv_timeout(WAIT).unwrap();
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    effects.wait("open-cancelled");
    late.queue_gray(0, 1, 0, true);
    transport.intent(Command::Arm, DesiredState::Armed);
    return_late.store(true, Ordering::Release);
    effects.wait("stop");
    transport.actual(ActualState::Stopping);
    assert!(late.state.lock().unwrap().gray.is_some());
    assert!(sessions.try_recv().is_err());
    free_late.store(true, Ordering::Release);
    let replacement = sessions.recv_timeout(WAIT).unwrap();
    replacement.gray(0, 0, 0, true);
    transport.actual(ActualState::Initializing);
    replacement.gray(200, 1, 0, true);
    transport.actual(ActualState::Armed);
    assert_eq!(effects.count("stopped"), 1);
    service.shutdown().unwrap();
}

#[test]
fn committed_disarm_cancels_admitted_surveillance_startup() {
    let fixture = Fixture::new();
    let settings = fixture.settings();
    // Missing scratch keeps the production opener offline even if cancellation regresses.
    assert!(!settings.storage().scratch_path.exists());
    let (opening, admitted) = mpsc::channel();
    let (finished, result) = mpsc::channel();
    let service = Service::start_with(
        settings,
        TestRecorder::default(),
        TestPublication::default(),
        move |capture, mode, cancelled| {
            assert!(matches!(mode, SourceMode::Surveillance));
            opening.send(()).unwrap();
            // The source lane has already admitted the open. Let the real
            // startup entry point observe cancellation before touching scratch.
            eventually(|| cancelled.load(Ordering::Acquire).then_some(()));
            let session = open_source(capture, mode, cancelled);
            finished
                .send((
                    session.as_ref().err().copied(),
                    capture.has_active_session(),
                ))
                .unwrap();
            session
        },
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    admitted.recv_timeout(WAIT).unwrap();
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    assert_eq!(
        result.recv_timeout(WAIT).unwrap(),
        (Some(CaptureError::Cancelled), false)
    );
    transport.actual(ActualState::Disarmed);
    service.shutdown().unwrap();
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
        move |_, _, _| {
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
    let signals = Arc::new(Signals::new(&[RouteId(2002)], &[]));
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
            .all(|request| matches!(request, Request::Control(Command::Status, _)))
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
    assert_eq!(effects.count("cancel"), 1);
    assert_eq!(effects.count("release"), 1);
    assert_eq!(effects.count("stop"), 2);
    assert_eq!(effects.count("stopped"), 1);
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
    thread::scope(|scope| check_recording_restart(scope, false));
}

#[test]
fn terminal_camera_loss_prevents_restart_after_failed_start() {
    thread::scope(|scope| check_recording_restart(scope, true));
}

fn check_recording_restart<'scope>(scope: &'scope thread::Scope<'scope, '_>, fail_start: bool) {
    for camera_lost in [false, true] {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let signals = Signals::new(settings.delivery_routes(), settings.control_origins());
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
            events: Events::new(&settings),
            manual: manual::start(
                &settings,
                scope,
                manual::Ffmpeg {
                    bitrate_kbps: settings.recording().bitrate_kbps,
                },
            )
            .unwrap(),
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
        let SourceOperation::Open(SourceOwner::Surveillance(session), SourceMode::Surveillance, _) =
            source_port.commands.try_recv().unwrap()
        else {
            panic!("expected source acquisition");
        };
        let source = TestSource::new(Effects::default(), None);
        assert!(
            source_port
                .reports
                .try_send(SourceReport::Opened(
                    SourceOwner::Surveillance(session),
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
            assert!(matches!(
                source_port.commands.try_recv(),
                Ok(SourceOperation::Quiesce(id, ..)) if id == session
            ));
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
    assert_eq!(effects.count("release"), 2);
    assert_eq!(effects.count("stopped"), 2);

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
        move |_, _, _| Ok(Box::new(capture.take().unwrap())),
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
fn quiescence_deadline_revokes_a_stalled_read_before_reclaiming_scratch() {
    let fixture = Fixture::new();
    let (reading, entered) = mpsc::channel();
    let (resume, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let mut capture = CaptureSession::stalled_read_fixture(&fixture.settings(), move || {
        reading.send(()).unwrap();
        wait.lock().unwrap().recv_timeout(WAIT + WAIT).unwrap();
    });
    let lease = capture.take_unit().unwrap();
    let info = lease.info();
    let probe = capture.publish_fixture(info, &[42]);
    let read = thread::spawn(move || lease.read_at(0, &mut [0]));
    entered.recv_timeout(WAIT).unwrap();
    let drain = LeaseDrain::new(false);
    capture.quiesce(&drain).unwrap();
    assert!(probe.lend().is_ok());
    let cleanup = thread::spawn(move || {
        capture.drain(&drain).unwrap();
        assert_eq!(capture.status().scratch_used, 0);
    });
    eventually(|| probe.lend().err());
    assert!(!cleanup.is_finished(), "the active read still owns scratch");
    resume.send(()).unwrap();
    assert_eq!(
        read.join().unwrap().unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    cleanup.join().unwrap();
}

// Use generated encoded units and real source workers with a controlled detector clock.
struct GeneratedSource {
    capture: CaptureSession,
    detector: TestSource,
}

impl SourceSession for GeneratedSource {
    fn status(&self) -> CaptureStatus {
        self.detector.status()
    }

    fn elapsed(&self) -> Duration {
        self.detector.elapsed()
    }

    fn first_video_ready_at(&self) -> Option<Duration> {
        self.detector.first_video_ready_at()
    }

    fn take_event(&self) -> Option<CaptureEvent> {
        self.capture.take_event()
    }

    fn take_gray(&self) -> Option<GraySample> {
        self.detector.take_gray()
    }

    fn take_unit(&self) -> Option<MediaLease> {
        self.capture.take_unit()
    }

    fn quiesce(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.capture.quiesce(drain)?;
        assert_eq!(self.capture.status().camera.state, TrackState::Stopped);
        assert_eq!(self.capture.status().microphone.state, TrackState::Stopped);
        self.detector.effects.add("reaped");
        Ok(())
    }

    fn drain(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.capture.drain(drain)?;
        assert_eq!(self.capture.status().scratch_used, 0);
        self.detector.effects.add("scratch-released");
        Ok(())
    }

    fn stop(&mut self) -> Result<(), CaptureError> {
        self.capture.stop()
    }
}

#[test]
#[ignore = "requires FFmpeg"]
fn shutdown_reaps_generated_capture_during_a_blocked_stabilization_seal() {
    shutdown_during_blocked_recorder(true);
}

#[test]
#[ignore = "requires FFmpeg"]
fn shutdown_reaps_generated_capture_during_a_blocked_recording_start() {
    shutdown_during_blocked_recorder(false);
}

fn shutdown_during_blocked_recorder(block_seal: bool) {
    let fixture = Fixture::new();
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let held = Arc::new(Mutex::new(None));
    let finish_start = Arc::new(AtomicBool::new(false));
    let (finish_seal, gate) = mpsc::channel();
    let service = Service::start_with(
        fixture.settings(),
        TestRecorder {
            effects: effects.clone(),
            held_video: Some(Arc::clone(&held)),
            seal_gate: block_seal.then_some(gate),
            finish_start: (!block_seal).then(|| Arc::clone(&finish_start)),
            ..Default::default()
        },
        TestPublication::default(),
        {
            let detector = detector.clone();
            move |capture, _, cancelled| {
                let capture = capture.start_synthetic_surveillance(
                    SyntheticInput::default(),
                    Arc::clone(cancelled),
                )?;
                Ok(Box::new(GeneratedSource {
                    capture,
                    detector: detector.clone(),
                }))
            }
        },
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    effects.wait("video_unit");
    effects.wait("audio_unit");
    detector.trigger(200, 1, 100);
    let blocked = if block_seal {
        transport.actual(ActualState::Recording);
        for seconds in 1..=11 {
            detector.gray(400 + seconds * 1000, 1, 100, true);
        }
        effects.wait("sealing");
        assert_eq!(effects.count("reaped"), 0);
        RecordingStatus::Sealing
    } else {
        effects.wait("record");
        RecordingStatus::Starting
    };

    transport.0.request_shutdown();
    effects.wait("reaped");
    let status = transport.wait_state(|state| state.camera == TrackState::Stopped);
    assert!(status.shutting_down);
    assert_eq!(status.lifecycle.actual, ActualState::Stopping);
    assert_eq!(status.microphone, TrackState::Stopped);
    assert_eq!(status.recording, blocked);
    assert_eq!(effects.count("scratch-released"), 0);
    assert_eq!(effects.count("release"), 0);
    assert_eq!(
        held.lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .read_at(0, &mut [0])
            .unwrap(),
        1
    );
    if block_seal {
        finish_seal.send(()).unwrap();
    } else {
        finish_start.store(true, Ordering::Release);
    }
    service.shutdown().unwrap();
    assert!(held.lock().unwrap().is_none());
    assert_eq!(effects.count("reaped"), 1);
    assert_eq!(effects.count("seal"), 1);
    assert_eq!(effects.count("scratch-released"), 1);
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
    let signals = Signals::new(&[RouteId(1), RouteId(2)], &[]);
    let failure = Notice::TrackFailed(Source::Camera, SourceFailure::Timeout);
    let recovery = Notice::TrackRecovered(Source::Camera);
    signals.notify(failure, 1);
    signals.notify(recovery, 1);
    let latest = Notice::TrackFailed(Source::Camera, SourceFailure::ProcessExit);
    signals.notify(latest, 1);
    let verified = [RouteId(1), RouteId(2)];
    for expected in [(recovery, 1), (latest, 2)] {
        for destination in verified {
            let notification = signals.take_notification(Some(&verified)).unwrap();
            assert_eq!(notification.destination, destination);
            assert_eq!((notification.notice, notification.occurrences), expected);
        }
    }
    assert!(signals.take_notification(Some(&verified)).is_none());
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

#[derive(Default)]
struct PublishedEvents {
    readiness: VecDeque<ReadyEvent>,
    availability: std::collections::HashMap<crate::storage::IncidentId, EventAvailability>,
}

struct EventPublication {
    state: Arc<Mutex<PublishedEvents>>,
    effects: Effects,
    file: PathBuf,
    unblock_open: Option<Arc<AtomicBool>>,
}

impl Publication for EventPublication {
    fn publish_next(&mut self, _: &AtomicBool) -> PublicationProgress {
        PublicationProgress::Idle
    }

    fn status(&mut self, _: &AtomicBool) -> PublicationStatus {
        PublicationStatus::default()
    }

    fn take_ready_event(&mut self, _: &AtomicBool) -> Option<ReadyEvent> {
        self.state.lock().unwrap().readiness.pop_front()
    }

    fn event_availability(
        &mut self,
        event: crate::storage::IncidentId,
        _: &AtomicBool,
    ) -> EventAvailability {
        self.effects.add("inspect");
        self.state
            .lock()
            .unwrap()
            .availability
            .get(&event)
            .copied()
            .unwrap_or_default()
    }

    fn open_event_media(
        &mut self,
        media: EventMedia,
        _: &AtomicBool,
    ) -> io::Result<Option<fs::File>> {
        self.effects.add("open_event");
        if let Some(unblock) = &self.unblock_open {
            eventually(|| unblock.load(Ordering::Acquire).then_some(()));
        }
        let state = self.state.lock().unwrap();
        if state
            .availability
            .get(&media.event)
            .and_then(|event| event.revision(media.kind))
            == Some(media.revision)
        {
            fs::File::open(&self.file).map(Some)
        } else {
            Ok(None)
        }
    }
}

impl EventPublication {
    fn new(fixture: &Fixture) -> Self {
        let file = fixture.0.join("published");
        fs::write(&file, b"synthetic published media").unwrap();
        Self {
            state: Default::default(),
            effects: Effects::default(),
            file,
            unblock_open: None,
        }
    }
}

fn events_reply(
    control: &Control,
    origin: ControlOrigin,
    command: EventCommand,
) -> Result<EventReply, EventError> {
    let reply = control
        .submit_event(origin, command)
        .unwrap()
        .wait(WAIT)
        .unwrap();
    assert_eq!(reply.requester, origin);
    reply.result
}

fn automatic_reply(
    control: &Control,
    route: Option<RouteId>,
    command: DeliveryCommand,
) -> Result<EventReply, EventError> {
    let reply = control
        .submit_automatic_delivery(route, command)
        .unwrap()
        .wait(WAIT)
        .unwrap();
    assert_eq!(reply.requester, ControlOrigin { actor: None, route });
    reply.result
}

fn seed_incident(storage: &mut Storage, triggered_at_ms: i64) -> Incident {
    Incident {
        id: storage.start_incident(triggered_at_ms).unwrap().incident,
        triggered_at_ms,
    }
}

#[test]
fn events_history_is_bounded_and_only_grants_available_requester_media() {
    let fixture = Fixture::new();
    let mut storage = Storage::open(&fixture.settings()).unwrap();
    let incidents: Vec<_> = (0..105).map(|i| seed_incident(&mut storage, i)).collect();
    let incident = *incidents.last().unwrap();
    let publication = EventPublication::new(&fixture);
    let state = Arc::clone(&publication.state);
    let effects = publication.effects.clone();
    state.lock().unwrap().availability.insert(
        incident.id,
        EventAvailability {
            preview_revision: Some(1),
            recording: Some(FinalizedRecording {
                total_duration: Duration::from_secs(8),
                revision: None,
            }),
        },
    );
    let (service, Transport(control), _) =
        launch(&fixture, TestRecorder::default(), publication, None);
    let Ok(EventReply::Recent(events)) = events_reply(&control, ALICE, EventCommand::Recent) else {
        panic!("expected history");
    };
    assert_eq!(
        events
            .iter()
            .map(|event| event.incident)
            .collect::<Vec<_>>(),
        incidents.into_iter().rev().take(100).collect::<Vec<_>>()
    );
    assert_eq!(
        events[0].recording,
        Some(RecordingSummary {
            total_duration: Duration::from_secs(8),
            media: None,
        })
    );
    assert!(
        events[1..]
            .iter()
            .all(|event| event.preview.is_none() && event.recording.is_none())
    );
    let handle = events[0].preview.unwrap();

    let denied = [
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
                actor: Some(crate::orchestrator::ActorId(0)),
                route: ALICE.route,
            },
            Denial::InvalidActor,
        ),
        (
            ControlOrigin {
                actor: ALICE.actor,
                route: Some(RouteId(0)),
            },
            Denial::InvalidRoute,
        ),
        (
            ControlOrigin {
                actor: ALICE.actor,
                route: BOB.route,
            },
            Denial::Unauthorized,
        ),
    ];
    for (origin, denial) in denied {
        for command in [
            EventCommand::Recent,
            EventCommand::Open(handle),
            EventCommand::Delivery(DeliveryCommand::Begin(handle)),
        ] {
            assert!(matches!(events_reply(&control, origin, command),
                Err(EventError::Denied(actual)) if actual == denial));
        }
    }
    assert!(matches!(
        events_reply(&control, BOB, EventCommand::Open(handle)),
        Err(EventError::StaleHandle)
    ));
    assert!(matches!(
        automatic_reply(&control, ALICE.route, DeliveryCommand::Begin(handle)),
        Err(EventError::StaleHandle)
    ));
    assert_eq!(effects.count("inspect"), 100);
    assert_eq!(effects.count("open_event"), 0);
    assert_eq!(storage.restore_intent().unwrap(), DesiredState::Disarmed);

    let Ok(EventReply::Opened(mut file)) =
        events_reply(&control, ALICE, EventCommand::Open(handle))
    else {
        panic!("expected the published file");
    };
    let mut bytes = Vec::new();
    io::Read::read_to_end(&mut file, &mut bytes).unwrap();
    assert_eq!(bytes, b"synthetic published media");

    let Ok(EventReply::Delivery { attempt, .. }) = events_reply(
        &control,
        ALICE,
        EventCommand::Delivery(DeliveryCommand::Begin(handle)),
    ) else {
        panic!("expected requester-bound delivery");
    };
    let receipt =
        EventCommand::Delivery(DeliveryCommand::Report(attempt, DeliveryOutcome::Ambiguous));
    assert!(matches!(
        events_reply(&control, BOB, receipt),
        Err(EventError::StaleAttempt)
    ));
    assert!(matches!(
        events_reply(&control, ALICE, receipt),
        Ok(EventReply::DeliveryReported {
            outcome: DeliveryOutcome::Ambiguous,
            ..
        })
    ));

    state
        .lock()
        .unwrap()
        .availability
        .get_mut(&incident.id)
        .unwrap()
        .preview_revision = Some(2);
    assert!(matches!(
        events_reply(&control, ALICE, EventCommand::Open(handle)),
        Err(EventError::Unavailable)
    ));
    service.shutdown().unwrap();

    let publication = EventPublication::new(&fixture);
    let effects = publication.effects.clone();
    let (service, Transport(control), _) =
        launch(&fixture, TestRecorder::default(), publication, None);
    assert!(matches!(
        events_reply(&control, ALICE, EventCommand::Open(handle)),
        Err(EventError::StaleHandle)
    ));
    assert_eq!(effects.count("open_event"), 0);
    service.shutdown().unwrap();
}

#[test]
fn events_preview_delivery_precedes_finalization_and_does_not_stall_recording() {
    let fixture = Fixture::new();
    let route = RouteId(3001);
    let settings = fixture.settings_with_routes("2001, 3001");
    let mut storage = Storage::open(&settings).unwrap();
    let incident = seed_incident(&mut storage, 1234);
    let publication = EventPublication::new(&fixture);
    let published = Arc::clone(&publication.state);
    let media_effects = publication.effects.clone();
    let recorder_effects = Effects::default();
    let source = TestSource::new(recorder_effects.clone(), None);
    let source_for_worker = source.clone();
    let service = Service::start_with(
        settings,
        TestRecorder {
            effects: recorder_effects.clone(),
            ..TestRecorder::default()
        },
        publication,
        move |_, _, _| Ok(Box::new(source_for_worker.clone())),
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let control = service.control();
    let transport = Transport(control.clone());
    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|state| state.camera == TrackState::Running);
    source.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(400, 1, 255);
    transport.actual(ActualState::Recording);

    {
        let mut published = published.lock().unwrap();
        published.availability.insert(
            incident.id,
            EventAvailability {
                preview_revision: Some(1),
                recording: None,
            },
        );
        published.readiness.push_back(ReadyEvent {
            incident,
            kind: EventMediaKind::Preview,
        });
    }
    assert!(control.take_event_notification(None).is_none());
    assert!(control.take_event_notification(BOB.route).is_none());
    let preview = eventually(|| control.take_event_notification(Some(route)));
    assert_eq!(preview.destination, route);
    assert_eq!(preview.ready, EventMediaKind::Preview);
    assert_eq!(preview.event.incident, incident);
    assert!(preview.event.recording.is_none());
    assert_eq!(recorder_effects.count("seal"), 0);
    let handle = preview.event.preview.unwrap();

    for (destination, denial) in [
        (None, Denial::MissingRoute),
        (Some(RouteId(0)), Denial::InvalidRoute),
        (BOB.route, Denial::Unauthorized),
    ] {
        assert!(
            matches!(automatic_reply(&control, destination, DeliveryCommand::Begin(handle)),
            Err(EventError::Denied(actual)) if actual == denial)
        );
    }
    assert!(matches!(
        automatic_reply(&control, ALICE.route, DeliveryCommand::Begin(handle)),
        Err(EventError::StaleHandle)
    ));
    assert_eq!(media_effects.count("open_event"), 0);

    let Ok(EventReply::Delivery {
        attempt: first,
        file: stalled_transfer,
    }) = automatic_reply(&control, Some(route), DeliveryCommand::Begin(handle))
    else {
        panic!("expected preview delivery");
    };
    source.state.lock().unwrap().units += 1;
    recorder_effects.wait("unit");
    transport.actual(ActualState::Recording);
    assert!(matches!(
        automatic_reply(&control, Some(route), DeliveryCommand::Begin(handle)),
        Err(EventError::Busy)
    ));
    assert!(matches!(
        automatic_reply(
            &control,
            ALICE.route,
            DeliveryCommand::Report(first, DeliveryOutcome::Delivered)
        ),
        Err(EventError::StaleAttempt)
    ));

    drop(stalled_transfer);
    assert!(
        matches!(automatic_reply(&control, Some(route), DeliveryCommand::Report(first, DeliveryOutcome::RetryableFailure)),
        Ok(EventReply::DeliveryReported { attempt, outcome: DeliveryOutcome::RetryableFailure }) if attempt == first)
    );
    let Ok(EventReply::Delivery { attempt: next, .. }) =
        automatic_reply(&control, Some(route), DeliveryCommand::Begin(handle))
    else {
        panic!("expected another attempt");
    };
    assert_ne!(first, next);
    assert!(matches!(
        automatic_reply(
            &control,
            Some(route),
            DeliveryCommand::Report(first, DeliveryOutcome::Delivered)
        ),
        Err(EventError::StaleAttempt)
    ));
    assert!(matches!(
        events_reply(
            &control,
            ALICE,
            EventCommand::Delivery(DeliveryCommand::Report(next, DeliveryOutcome::Delivered))
        ),
        Err(EventError::StaleAttempt)
    ));
    assert!(
        matches!(automatic_reply(&control, Some(route), DeliveryCommand::Report(next, DeliveryOutcome::Delivered)),
        Ok(EventReply::DeliveryReported { attempt, outcome: DeliveryOutcome::Delivered }) if attempt == next)
    );

    transport.intent(Command::Disarm, DesiredState::Disarmed);
    transport.actual(ActualState::Disarmed);
    recorder_effects.wait("seal");
    let duration = Duration::from_millis(12_345);
    {
        let mut published = published.lock().unwrap();
        published
            .availability
            .get_mut(&incident.id)
            .unwrap()
            .recording = Some(FinalizedRecording {
            total_duration: duration,
            revision: Some(1),
        });
        published.readiness.push_back(ReadyEvent {
            incident,
            kind: EventMediaKind::Recording,
        });
    }
    let finalized = eventually(|| control.take_event_notification(Some(route)));
    assert_eq!(finalized.ready, EventMediaKind::Recording);
    assert_eq!(finalized.event.incident, incident);
    assert!(finalized.event.preview.is_some());
    let recording = finalized.event.recording.unwrap();
    assert_eq!(recording.total_duration, duration);
    assert!(matches!(
        automatic_reply(
            &control,
            Some(route),
            DeliveryCommand::Begin(recording.media.unwrap())
        ),
        Ok(EventReply::Delivery { .. })
    ));
    {
        let mut published = published.lock().unwrap();
        published
            .availability
            .get_mut(&incident.id)
            .unwrap()
            .recording
            .as_mut()
            .unwrap()
            .revision = None;
        published.readiness.push_back(ReadyEvent {
            incident,
            kind: EventMediaKind::Recording,
        });
    }
    let metadata = eventually(|| control.take_event_notification(Some(route)));
    assert_eq!(
        metadata.event.recording,
        Some(RecordingSummary {
            total_duration: duration,
            media: None,
        })
    );
    service.shutdown().unwrap();
}

#[test]
fn events_denied_lookup_does_not_reserve_work_and_intent_keeps_its_slot() {
    let fixture = Fixture::new();
    let publication = EventPublication::new(&fixture);
    let effects = publication.effects.clone();
    let mut storage = Storage::open(&fixture.settings()).unwrap();
    let incident = seed_incident(&mut storage, 999);
    // Keep the storage worker occupied so any reserved history operation is observable.
    let entered = Arc::new(AtomicBool::new(false));
    let unblock = Arc::new(AtomicBool::new(false));
    let worker_entered = Arc::clone(&entered);
    let worker_unblock = Arc::clone(&unblock);
    let source = TestSource::new(Effects::default(), None);
    let service = Service::start_with(
        fixture.settings(),
        TestRecorder::default(),
        publication,
        move |_, _, _| Ok(Box::new(source.clone())),
        move |storage, write| {
            worker_entered.store(true, Ordering::Release);
            eventually(|| worker_unblock.load(Ordering::Acquire).then_some(()));
            storage.commit_intent(write.desired())
        },
    )
    .unwrap();
    let control = service.control();
    let arm = control.submit(ALICE, Command::Arm).unwrap();
    eventually(|| entered.load(Ordering::Acquire).then_some(()));

    let crossed = ControlOrigin {
        actor: ALICE.actor,
        route: BOB.route,
    };
    assert!(matches!(
        events_reply(&control, crossed, EventCommand::Recent),
        Err(EventError::Denied(Denial::Unauthorized))
    ));
    let history = control.submit_event(BOB, EventCommand::Recent).unwrap();
    assert!(matches!(
        events_reply(&control, ALICE, EventCommand::Recent),
        Err(EventError::Busy)
    ));
    assert_eq!(effects.count("inspect"), 0);

    unblock.store(true, Ordering::Release);
    assert_eq!(
        arm.wait(WAIT).unwrap().result,
        Reply::Acknowledged(DesiredState::Armed)
    );
    let reply = history.wait(WAIT).unwrap();
    assert_eq!(reply.requester, BOB);
    let Ok(EventReply::Recent(events)) = reply.result else {
        panic!("expected history");
    };
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].incident, incident);
    assert_eq!(effects.count("inspect"), 1);
    service.shutdown().unwrap();
}

#[test]
fn events_shutdown_while_disarmed_replies_before_publication_open_finishes() {
    let fixture = Fixture::new();
    let mut storage = Storage::open(&fixture.settings()).unwrap();
    let incident = seed_incident(&mut storage, 1234);
    let mut publication = EventPublication::new(&fixture);
    publication.state.lock().unwrap().availability.insert(
        incident.id,
        EventAvailability {
            preview_revision: Some(1),
            recording: None,
        },
    );
    let unblock_open = Arc::new(AtomicBool::new(false));
    publication.unblock_open = Some(Arc::clone(&unblock_open));
    let effects = publication.effects.clone();
    let (service, transport, _) = launch(&fixture, TestRecorder::default(), publication, None);
    assert_eq!(transport.state().lifecycle.actual, ActualState::Disarmed);
    let control = &transport.0;
    let Ok(EventReply::Recent(events)) = events_reply(control, ALICE, EventCommand::Recent) else {
        panic!("expected history");
    };
    let ticket = control
        .submit_event(
            ALICE,
            EventCommand::Delivery(DeliveryCommand::Begin(events[0].preview.unwrap())),
        )
        .unwrap();
    effects.wait("open_event");
    control.request_shutdown();
    let reply = ticket.wait(WAIT);
    unblock_open.store(true, Ordering::Release);
    let reply = reply.unwrap();

    assert_eq!(reply.requester, ALICE);
    assert!(matches!(reply.result, Err(EventError::Stopped)));
    service.shutdown().unwrap();
}

type ManualTicket = RequestTicket<Result<ManualReply, ManualError>>;

fn manual_ticket(
    transport: &Transport,
    origin: ControlOrigin,
    command: ManualCommand,
) -> ManualTicket {
    transport.0.submit_manual(origin, command).unwrap()
}

fn manual_result(ticket: ManualTicket, origin: ControlOrigin) -> Result<ManualReply, ManualError> {
    let reply = ticket.wait(WAIT).unwrap();
    assert_eq!(reply.requester, origin);
    reply.result
}

fn manual_call(
    transport: &Transport,
    origin: ControlOrigin,
    command: ManualCommand,
) -> Result<ManualReply, ManualError> {
    manual_result(manual_ticket(transport, origin, command), origin)
}

struct ManualBuilder {
    windows: mpsc::Sender<(u32, u32)>,
    gate: Option<mpsc::Receiver<()>>,
}

impl manual::MediaBuilder for ManualBuilder {
    fn build(
        &mut self,
        window: manual::Window,
        output: &mut dyn io::Write,
        _: &AtomicBool,
    ) -> io::Result<()> {
        self.windows
            .send((window.first_frame, window.frames))
            .unwrap();
        if let Some(gate) = self.gate.take() {
            gate.recv_timeout(WAIT).unwrap();
        }
        output.write_all(b"manual fixture")
    }
}

fn launch_manual(
    settings: Settings,
    release: Option<Arc<AtomicBool>>,
    gate: Option<Receiver<()>>,
) -> (
    Service,
    Transport,
    Receiver<TestSource>,
    Receiver<(u32, u32)>,
) {
    launch_manual_with_recorder(settings, release, gate, TestRecorder::default())
}

fn launch_manual_with_recorder(
    settings: Settings,
    release: Option<Arc<AtomicBool>>,
    gate: Option<Receiver<()>>,
    recorder: TestRecorder,
) -> (
    Service,
    Transport,
    Receiver<TestSource>,
    Receiver<(u32, u32)>,
) {
    let (opened, sessions) = mpsc::channel();
    let (windows, staged) = mpsc::channel();
    let effects = recorder.effects.clone();
    let service = Service::start_with_builder(
        settings,
        recorder,
        TestPublication::default(),
        move |_, mode, _| {
            let temporary = !matches!(mode, SourceMode::Surveillance);
            let source = TestSource::new(
                effects.clone(),
                if temporary { release.clone() } else { None },
            );
            effects.add("open");
            opened.send(source.clone()).unwrap();
            Ok(Box::new(source))
        },
        |storage, write| storage.commit_intent(write.desired()),
        ManualBuilder { windows, gate },
    )
    .unwrap();
    let transport = Transport(service.control());
    (service, transport, sessions, staged)
}

fn manual_video(
    scratch: &crate::camera::CaptureSession,
    generation: u64,
    seconds: u64,
) -> MediaLease {
    use crate::camera::{Codec, RandomAccess, Timing, UnitInfo, VideoFormat};
    scratch.publish_fixture(
        UnitInfo {
            bytes: 1,
            timing: Timing {
                generation,
                presentation_ns: (seconds * 1_000_000_000) as i64,
                decode_ns: (seconds * 1_000_000_000) as i64,
                playable_duration: Duration::from_secs(1),
            },
            codec: Codec::H264 {
                format: VideoFormat {
                    width: 1920,
                    height: 1080,
                    frames_per_second: 15,
                },
                boundary: RandomAccess::ClosedIdr,
                frames: 15,
            },
        },
        &[42],
    )
}

fn manual_scratch(fixture: &Fixture) -> crate::camera::CaptureSession {
    let capture = crate::camera::CaptureSession::stalled_read_fixture(&fixture.settings(), || {});
    drop(capture.take_unit());
    capture
}

fn submit_snapshot(
    transport: &Transport,
    sessions: &Receiver<TestSource>,
    scratch: &crate::camera::CaptureSession,
    windows: &Receiver<(u32, u32)>,
    seconds: u64,
) -> ManualMedia {
    let ticket = manual_ticket(
        transport,
        ALICE,
        ManualCommand::Capture(ManualKind::Snapshot),
    );
    let source = sessions.recv_timeout(WAIT).unwrap();
    source
        .state
        .lock()
        .unwrap()
        .manual_units
        .push_back(manual_video(scratch, 1, seconds));
    assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 1));
    let ManualReply::Captured(media) = manual_result(ticket, ALICE).unwrap() else {
        panic!("expected snapshot");
    };
    assert_eq!(
        source.effects.count("stop"),
        source.effects.count("stopped")
    );
    assert_eq!(transport.state().camera, TrackState::Stopped);
    media
}

fn begin_manual(transport: &Transport, media: ManualMedia) -> (ManualAttempt, ManualRead) {
    let ManualReply::Delivery {
        attempt,
        media: sent,
        reader,
    } = manual_call(transport, ALICE, ManualCommand::BeginDelivery(media.handle)).unwrap()
    else {
        panic!("expected delivery");
    };
    assert_eq!(sent, media);
    (attempt, reader)
}

fn assert_released(reader: &ManualRead) {
    assert!(reader.is_cancelled());
    assert!(reader.released());
    assert_eq!(
        reader.read_at(0, &mut [0]).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[test]
fn disarmed_snapshot_finishes_after_video_only_decode_fallback() {
    let fixture = Fixture::new();
    let (launched, attempts) = mpsc::channel();
    let (windows, staged) = mpsc::channel();
    let effects = Effects::default();
    let source_effects = effects.clone();
    let service = Service::start_with_builder(
        fixture.settings(),
        TestRecorder::default(),
        TestPublication::default(),
        move |capture, mode, _| {
            assert!(matches!(mode, SourceMode::Snapshot));
            source_effects.add("open");
            Ok(Box::new(
                crate::camera::tests::start_video_only_decode_recovery(capture, launched.clone())?,
            ))
        },
        |storage, write| storage.commit_intent(write.desired()),
        ManualBuilder {
            windows,
            gate: None,
        },
    )
    .unwrap();
    let transport = Transport(service.control());
    assert!(matches!(
        manual_call(
            &transport,
            ALICE,
            ManualCommand::Capture(ManualKind::Snapshot)
        ),
        Ok(ManualReply::Captured(_))
    ));
    assert_eq!(staged.try_recv().unwrap(), (0, 1));
    assert_eq!(attempts.try_iter().count(), 1);
    assert_eq!(effects.count("open"), 1);
    let status = transport.state();
    assert_eq!(status.camera, TrackState::Stopped);
    assert_eq!(status.lifecycle.desired, DesiredState::Disarmed);
    service.shutdown().unwrap();
}

#[test]
fn manual_authorization_retry_and_terminal_cleanup() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (service, transport, sessions, windows) = launch_manual(fixture.settings(), None, None);
    for origin in [
        ControlOrigin {
            actor: None,
            route: ALICE.route,
        },
        ControlOrigin {
            actor: ALICE.actor,
            route: None,
        },
        ControlOrigin {
            actor: ALICE.actor,
            route: BOB.route,
        },
    ] {
        assert!(matches!(
            manual_call(&transport, origin, ManualCommand::Capture(ManualKind::Clip)),
            Err(ManualError::Denied(_))
        ));
    }
    assert!(sessions.try_recv().is_err());
    let media = submit_snapshot(&transport, &sessions, &scratch, &windows, 0);
    for command in [
        ManualCommand::Open(media.handle),
        ManualCommand::BeginDelivery(media.handle),
    ] {
        assert!(matches!(
            manual_call(&transport, BOB, command),
            Err(ManualError::StaleHandle)
        ));
    }
    let (first, reader) = begin_manual(&transport, media);
    let mut payload = vec![0; media.bytes as usize];
    assert_eq!(reader.read_at(0, &mut payload).unwrap(), payload.len());
    assert!(matches!(
        manual_call(
            &transport,
            BOB,
            ManualCommand::Report(first, DeliveryOutcome::Delivered)
        ),
        Err(ManualError::StaleAttempt)
    ));
    assert!(matches!(
        manual_call(
            &transport,
            ALICE,
            ManualCommand::Report(first, DeliveryOutcome::RetryableFailure)
        ),
        Ok(ManualReply::DeliveryReported(
            DeliveryOutcome::RetryableFailure
        ))
    ));
    assert!(reader.is_cancelled());
    assert!(!reader.released());
    let (retry, again) = begin_manual(&transport, media);
    assert_ne!(retry, first);
    let mut retried = vec![0; payload.len()];
    assert_eq!(again.read_at(0, &mut retried).unwrap(), retried.len());
    assert_eq!(payload, retried);
    assert!(matches!(
        manual_call(
            &transport,
            ALICE,
            ManualCommand::Report(first, DeliveryOutcome::Delivered)
        ),
        Err(ManualError::StaleAttempt)
    ));
    assert!(!again.is_cancelled());
    assert!(matches!(
        manual_call(
            &transport,
            ALICE,
            ManualCommand::Report(retry, DeliveryOutcome::Ambiguous)
        ),
        Ok(ManualReply::DeliveryReported(DeliveryOutcome::Ambiguous))
    ));
    assert_released(&again);

    for (index, outcome) in [
        DeliveryOutcome::Delivered,
        DeliveryOutcome::TerminalFailure,
        DeliveryOutcome::RetryableFailure,
    ]
    .into_iter()
    .enumerate()
    {
        let media = submit_snapshot(&transport, &sessions, &scratch, &windows, index as u64 + 1);
        let (attempt, reader) = begin_manual(&transport, media);
        assert!(matches!(
            manual_call(&transport, ALICE, ManualCommand::Report(attempt, outcome)),
            Ok(ManualReply::DeliveryReported(observed)) if observed == outcome
        ));
        if outcome == DeliveryOutcome::RetryableFailure {
            let ManualReply::Opened(opened) =
                manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
            else {
                panic!("expected retained payload");
            };
            transport.intent(Command::Disarm, DesiredState::Disarmed);
            assert_released(&opened);
        }
        assert_released(&reader);
        assert!(matches!(
            manual_call(
                &transport,
                ALICE,
                ManualCommand::BeginDelivery(media.handle)
            ),
            Err(ManualError::StaleHandle)
        ));
    }
    service.shutdown().unwrap();
}

#[test]
fn manual_expiry_disarm_and_shutdown_cancel_in_flight_delivery() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (service, transport, sessions, windows) =
        launch_manual(fixture.settings_with_delivery("2001, 2002", 1), None, None);
    let media = submit_snapshot(&transport, &sessions, &scratch, &windows, 0);
    let (attempt, reader) = begin_manual(&transport, media);
    eventually(|| reader.released().then_some(()));
    assert_released(&reader);
    assert!(matches!(
        manual_call(&transport, ALICE, ManualCommand::Open(media.handle)),
        Err(ManualError::StaleHandle)
    ));
    assert!(matches!(
        manual_call(
            &transport,
            ALICE,
            ManualCommand::Report(attempt, DeliveryOutcome::Delivered)
        ),
        Err(ManualError::StaleAttempt)
    ));
    let next = submit_snapshot(&transport, &sessions, &scratch, &windows, 1);
    let (attempt, reader) = begin_manual(&transport, next);
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    assert_released(&reader);
    assert!(matches!(
        manual_call(
            &transport,
            ALICE,
            ManualCommand::Report(attempt, DeliveryOutcome::RetryableFailure)
        ),
        Err(ManualError::StaleAttempt)
    ));
    let last = submit_snapshot(&transport, &sessions, &scratch, &windows, 2);
    let (_, reader) = begin_manual(&transport, last);
    service.shutdown().unwrap();
    assert_released(&reader);
}

#[test]
fn manual_arm_waits_for_temporary_source_release() {
    let fixture = Fixture::new();
    let release = Arc::new(AtomicBool::new(false));
    let (service, transport, sessions, _) =
        launch_manual(fixture.settings(), Some(Arc::clone(&release)), None);
    let ticket = manual_ticket(&transport, ALICE, ManualCommand::Capture(ManualKind::Clip));
    let temporary = sessions.recv_timeout(WAIT).unwrap();
    transport.intent(Command::Arm, DesiredState::Armed);
    assert!(matches!(
        manual_result(ticket, ALICE),
        Err(ManualError::Cancelled)
    ));
    temporary.effects.wait("stop");
    assert_eq!(temporary.effects.count("open"), 1);
    assert_eq!(temporary.effects.count("stopped"), 0);
    release.store(true, Ordering::Release);
    let armed = sessions.recv_timeout(WAIT).unwrap();
    assert_eq!(armed.effects.count("stopped"), 1);
    armed.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    service.shutdown().unwrap();
}

#[test]
fn manual_camera_reopen_and_disarm_fence_unfinished_shared_capture() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (finish, gate) = mpsc::channel();
    let (service, transport, sessions, windows) =
        launch_manual(fixture.settings(), None, Some(gate));
    transport.intent(Command::Arm, DesiredState::Armed);
    let shared = sessions.recv_timeout(WAIT).unwrap();
    shared.gray(200, 1, 0, true);
    transport.actual(ActualState::Armed);
    let snapshot = ManualCommand::Capture(ManualKind::Snapshot);
    let ticket = manual_ticket(&transport, ALICE, snapshot);
    transport.state();
    shared
        .state
        .lock()
        .unwrap()
        .manual_units
        .push_back(manual_video(&scratch, 1, 0));
    // The sample at 200 ms should be chosen over the segment's first frame.
    assert_eq!(windows.recv_timeout(WAIT).unwrap(), (3, 1));
    shared.event(
        Source::Camera,
        track(TrackState::Reopening, 1),
        EventKind::Lost(SourceFailure::Unavailable),
    );
    shared.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    assert!(matches!(
        manual_result(ticket, ALICE),
        Err(ManualError::SourceLost)
    ));
    assert_eq!(shared.effects.count("open"), 1);
    finish.send(()).unwrap();

    let ticket = eventually(|| {
        let mut ticket = manual_ticket(&transport, ALICE, snapshot);
        transport.state();
        match ticket.try_recv() {
            Ok(reply) if matches!(reply.result, Err(ManualError::Busy)) => None,
            Err(mpsc::TryRecvError::Empty) => Some(ticket),
            _ => panic!("expected an admitted request or busy"),
        }
    });
    let clip = manual_ticket(&transport, ALICE, ManualCommand::Capture(ManualKind::Clip));
    assert!(matches!(manual_result(clip, ALICE), Err(ManualError::Busy)));
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    assert!(matches!(
        manual_result(ticket, ALICE),
        Err(ManualError::Cancelled)
    ));
    transport.actual(ActualState::Disarmed);
    transport.intent(Command::Arm, DesiredState::Armed);
    let replacement = sessions.recv_timeout(WAIT).unwrap();
    replacement.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    let ticket = manual_ticket(&transport, ALICE, snapshot);
    transport.state();
    transport.0.request_shutdown();
    assert!(matches!(
        manual_result(ticket, ALICE),
        Err(ManualError::Stopped)
    ));
    service.shutdown().unwrap();
}

#[test]
fn manual_input_pressure_releases_leases_without_losing_recorder_units() {
    let fixture = Fixture::new();
    let (reading, entered) = mpsc::sync_channel(1);
    let release = Arc::new(AtomicBool::new(false));
    let resume = Arc::clone(&release);
    let scratch =
        crate::camera::CaptureSession::stalled_read_fixture(&fixture.settings(), move || {
            let _ = reading.try_send(());
            eventually(|| resume.load(Ordering::Acquire).then_some(()));
        });
    drop(scratch.take_unit());
    let (service, transport, sessions, _) = launch_manual(fixture.settings(), None, None);
    transport.intent(Command::Arm, DesiredState::Armed);
    let shared = sessions.recv_timeout(WAIT).unwrap();
    shared.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    shared.trigger(300, 1, 255);
    transport.actual(ActualState::Recording);

    let ticket = manual_ticket(&transport, ALICE, ManualCommand::Capture(ManualKind::Clip));
    transport.state();
    shared
        .state
        .lock()
        .unwrap()
        .manual_units
        .push_back(manual_video(&scratch, 1, 0));
    entered.recv_timeout(WAIT).unwrap();
    {
        let mut state = shared.state.lock().unwrap();
        for index in 1..=12 {
            state
                .manual_units
                .push_back(manual_video(&scratch, 1, index));
        }
    }
    assert!(matches!(
        manual_result(ticket, ALICE),
        Err(ManualError::Capacity)
    ));
    eventually(|| (shared.effects.count("unit") == 13).then_some(()));
    assert_eq!(transport.state().recording, RecordingStatus::Active);
    // The recorder's ownership and accounting are released even though the
    // manual copy is still blocked inside its read.
    assert_eq!(scratch.status().scratch_used, 0);
    release.store(true, Ordering::Release);
    service.shutdown().unwrap();
}

#[test]
fn manual_snapshot_completes_while_recorder_seals() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (release, gate) = mpsc::channel();
    let recorder = TestRecorder {
        seal_gate: Some(gate),
        writes: [Err(RecordingWriteError::StorageFull)].into(),
        ..Default::default()
    };
    let (service, transport, sessions, windows) =
        launch_manual_with_recorder(fixture.settings(), None, None, recorder);
    transport.intent(Command::Arm, DesiredState::Armed);
    let shared = sessions.recv_timeout(WAIT).unwrap();
    shared.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    shared.trigger(300, 1, 255);
    transport.actual(ActualState::Recording);
    shared.state.lock().unwrap().units += 1;
    shared.effects.wait("sealing");
    assert_eq!(transport.state().lifecycle.actual, ActualState::Finalizing);

    let ticket = manual_ticket(
        &transport,
        ALICE,
        ManualCommand::Capture(ManualKind::Snapshot),
    );
    transport.state();
    let [video_limit, audio_limit] = crate::camera::queue_limits(&fixture.settings());
    // Fill the combined allowance with AAC before exposing the video lease.
    shared.state.lock().unwrap().units += audio_limit + video_limit;
    eventually(|| (shared.state.lock().unwrap().units == 0).then_some(()));
    shared
        .state
        .lock()
        .unwrap()
        .manual_units
        .push_back(manual_video(&scratch, 1, 1));
    assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 1));
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    assert_eq!(transport.state().recording, RecordingStatus::Sealing);
    assert_eq!(shared.effects.count("unit"), 1);
    release.send(()).unwrap();
    shared.effects.wait("video_unit");
    assert_eq!(shared.effects.count("unit"), audio_limit + 2);
    service.shutdown().unwrap();
}

#[test]
fn manual_revocation_reclaims_stalled_transfer_and_pending_capture() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (service, transport, sessions, windows) = launch_manual(fixture.settings(), None, None);
    let media = submit_snapshot(&transport, &sessions, &scratch, &windows, 0);
    let (attempt, reader) = begin_manual(&transport, media);
    assert!(!transport.0.revoke_requester(ControlOrigin {
        actor: ALICE.actor,
        route: BOB.route
    }));
    assert!(!reader.is_cancelled());
    assert!(transport.0.revoke_requester(ALICE));
    assert!(reader.is_cancelled());
    eventually(|| reader.released().then_some(()));
    assert_released(&reader);
    for command in [
        ManualCommand::Open(media.handle),
        ManualCommand::BeginDelivery(media.handle),
        ManualCommand::Report(attempt, DeliveryOutcome::RetryableFailure),
    ] {
        assert!(matches!(
            manual_call(&transport, ALICE, command),
            Err(ManualError::Denied(Denial::Unauthorized))
        ));
    }
    let pending = manual_ticket(&transport, BOB, ManualCommand::Capture(ManualKind::Clip));
    let source = sessions.recv_timeout(WAIT).unwrap();
    assert!(transport.0.revoke_requester(BOB));
    assert!(matches!(
        manual_result(pending, BOB),
        Err(ManualError::Denied(Denial::Unauthorized))
    ));
    source.effects.wait("stopped");
    service.shutdown().unwrap();
}

fn manual_audio(
    scratch: &crate::camera::CaptureSession,
    generation: u64,
    seconds: i64,
) -> MediaLease {
    use crate::camera::{AudioFormat, Codec, Timing, UnitInfo};
    let start = seconds * 1_000_000_000;
    scratch.publish_fixture(
        UnitInfo {
            timing: Timing {
                generation,
                presentation_ns: start,
                decode_ns: start,
                playable_duration: Duration::from_secs(1),
            },
            codec: Codec::AacLc {
                format: AudioFormat {
                    sample_rate_hz: 16_000,
                },
                samples: 16_000,
                priming: 0,
                padding: 0,
            },
            bytes: 1,
        },
        &[42],
    )
}

fn manual_clip_with_audio_runs(audio: &[(u64, std::ops::Range<i64>)], video_start: u64) {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (service, transport, sessions, windows) = launch_manual(fixture.settings(), None, None);
    let ticket = manual_ticket(&transport, ALICE, ManualCommand::Capture(ManualKind::Clip));
    let source = sessions.recv_timeout(WAIT).unwrap();
    {
        let mut state = source.state.lock().unwrap();
        for (generation, range) in audio {
            for second in range.clone() {
                state
                    .manual_units
                    .push_back(manual_audio(&scratch, *generation, second));
            }
        }
    }
    for index in video_start..video_start + 5 {
        eventually(|| {
            source
                .state
                .lock()
                .unwrap()
                .manual_units
                .is_empty()
                .then_some(())
        });
        source
            .state
            .lock()
            .unwrap()
            .manual_units
            .push_back(manual_video(&scratch, 1, index));
    }
    assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 75));
    assert!(
        matches!(manual_result(ticket, ALICE), Ok(ManualReply::Captured(media)) if media.audio == ManualAudio::Synchronized)
    );
    service.shutdown().unwrap();
}

#[test]
fn manual_clip_keeps_complete_audio_across_later_reopen() {
    manual_clip_with_audio_runs(&[(1, 0..5), (2, 6..7)], 0);
}

#[test]
fn manual_clip_uses_reopened_audio_that_covers_the_window() {
    manual_clip_with_audio_runs(&[(1, 0..1), (2, 2..7)], 2);
}

#[test]
fn manual_timely_collection_survives_late_coordinator_poll() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (service, transport, sessions, windows) = launch_manual(fixture.settings(), None, None);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    let ticket = manual_ticket(
        &transport,
        ALICE,
        ManualCommand::Capture(ManualKind::Snapshot),
    );
    transport.state();
    let (release, gate) = mpsc::channel();
    {
        let mut state = source.state.lock().unwrap();
        state.manual_units.push_back(manual_video(&scratch, 1, 1));
        state.empty_unit_gate = Some(gate);
    }
    assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 1));
    // The builder has seen the collected window, but the coordinator has
    // not yet read its report. Hold the poll beyond the collection deadline.
    thread::sleep(Duration::from_millis(2600));
    release.send(()).unwrap();
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    service.shutdown().unwrap();
}

mod telegram {
    use serde_json::json;

    use super::*;
    use crate::telegram::{
        Error, Update,
        control::{PollSource, Step},
        service::{ACKNOWLEDGEMENT_CAPACITY, Adapter, Outbound, REQUESTER_CAPACITY, Text},
    };

    #[derive(Default)]
    struct Poller {
        updates: Vec<Update>,
        offsets: Vec<i64>,
    }

    impl Poller {
        fn batch(updates: impl IntoIterator<Item = Update>) -> Self {
            Self {
                updates: updates.into_iter().collect(),
                ..Self::default()
            }
        }

        fn step(&mut self, adapter: &mut Adapter) -> Step {
            adapter.step(self, Instant::now, || false)
        }
    }

    impl PollSource for Poller {
        fn poll(&mut self, offset: i64, _: u32, limit: usize) -> Result<Vec<Update>, Error> {
            self.offsets.push(offset);
            assert!(self.updates.len() <= limit);
            Ok(std::mem::take(&mut self.updates))
        }
    }

    fn update(id: i64, origin: ControlOrigin, action: &str, callback: bool) -> Update {
        let chat = json!({"id": origin.route.unwrap().0, "type": "private"});
        let sender = origin.actor.map(|actor| json!({"id": actor.0}));
        let body = if callback {
            json!({
                "update_id": id,
                "callback_query": {
                    "id": format!("query-{id}"), "from": sender, "data": action,
                    "message": {"message_id": 41, "date": 100, "chat": chat, "from": {"id": 99}}
                }
            })
        } else {
            json!({
                "update_id": id,
                "message": {
                    "message_id": 41, "date": 100, "chat": chat, "from": sender,
                    "text": format!("/{action}"),
                    "entities": [{"type": "bot_command", "offset": 0, "length": action.len() + 1}]
                }
            })
        };
        serde_json::from_value(body).unwrap()
    }

    fn text(outbound: Outbound) -> Text {
        let Outbound::Text(text) = outbound else {
            panic!("expected a text intent");
        };
        text
    }

    fn next_text(adapter: &mut Adapter) -> Text {
        text(eventually(|| adapter.take_outbound(&[])))
    }

    #[test]
    fn private_actions_use_exact_pairs_and_revalidate_local_replies() {
        let fixture = Fixture::new();
        let recorder = TestRecorder::default();
        let effects = recorder.effects.clone();
        let (service, transport, _) = launch(&fixture, recorder, TestPublication::default(), None);
        let mut adapter = Adapter::new(service.control(), 1, None).unwrap();
        let crossed = ControlOrigin {
            actor: ALICE.actor,
            route: BOB.route,
        };
        let unknown = ControlOrigin {
            actor: None,
            route: ALICE.route,
        };
        let mut source = Poller::batch([
            update(1, crossed, "arm", true),
            update(2, unknown, "snapshot", false),
            update(3, ALICE, "events:41", true),
            update(4, ALICE, "start", true),
            update(5, BOB, "help", false),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(adapter.offset(), 6);
        let start = next_text(&mut adapter);
        assert_eq!(start.destination, ALICE.route.unwrap());
        assert_eq!(
            start.keyboard().unwrap().map(|button| button.callback_data),
            [
                "start", "arm", "disarm", "status", "snapshot", "clip", "events", "help"
            ]
        );
        let help = next_text(&mut adapter);
        assert_eq!(help.destination, BOB.route.unwrap());
        assert!(help.keyboard().is_none());
        for command in [
            "start", "arm", "disarm", "status", "snapshot", "clip", "events", "help",
        ] {
            assert!(help.text.contains(&format!("/{command}")));
        }
        let ack = adapter.take_acknowledgement().unwrap();
        assert_eq!(ack.id, "query-4");
        assert_eq!(ack.requester, ALICE);
        assert!(adapter.take_acknowledgement().is_none());
        assert!(adapter.take_outbound(&[]).is_none());
        assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
        assert_eq!(effects.count("open"), 0);

        let mut source = Poller::batch([
            update(6, ALICE, "start", true),
            update(7, BOB, "help", true),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(transport.0.revoke_requester(ALICE));
        assert!(transport.0.revoke_requester(BOB));
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
        let mut source = Poller::batch([update(8, ALICE, "arm", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(adapter.offset(), 9);
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
        service.shutdown().unwrap();
        assert_eq!(effects.count("open"), 0);
    }

    #[test]
    fn revocation_before_coordinator_execution_prevents_effects_and_busy_retries_same_offset() {
        let fixture = Fixture::new();
        Storage::open(&fixture.settings())
            .unwrap()
            .commit_intent(DesiredState::Armed)
            .unwrap();
        let (service, transport, sessions) = launch(
            &fixture,
            TestRecorder::default(),
            TestPublication::default(),
            None,
        );
        let camera = sessions.recv_timeout(WAIT).unwrap();
        camera.gray(100, 1, 0, true);
        transport.actual(ActualState::Armed);
        let (release, gate) = mpsc::channel();
        camera.state.lock().unwrap().empty_unit_gate = Some(gate);
        eventually(|| {
            camera
                .state
                .lock()
                .unwrap()
                .empty_unit_gate
                .is_none()
                .then_some(())
        });

        let held: Vec<_> = (0..INGRESS)
            .map(|_| transport.ticket(BOB, Command::Status))
            .collect();
        let mut adapter = Adapter::new(service.control(), 1, None).unwrap();
        let mut source = Poller::batch([update(1, ALICE, "disarm", true)]);
        for _ in 0..REQUESTER_CAPACITY + 1 {
            assert_eq!(source.step(&mut adapter), Step::Backpressure);
            assert_eq!(adapter.offset(), 1);
        }
        assert!(adapter.take_acknowledgement().is_none());
        release.send(()).unwrap();
        for ticket in held {
            ticket.wait(WAIT).unwrap();
        }

        // Hold the coordinator again with a vacant ingress so it accepts the
        // request into the mailbox before the exact pair is revoked.
        let (release, gate) = mpsc::channel();
        camera.state.lock().unwrap().empty_unit_gate = Some(gate);
        eventually(|| {
            camera
                .state
                .lock()
                .unwrap()
                .empty_unit_gate
                .is_none()
                .then_some(())
        });
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(source.offsets, [1]);
        assert_eq!(adapter.offset(), 2);
        assert!(transport.0.revoke_requester(ALICE));
        release.send(()).unwrap();
        assert_eq!(transport.state().lifecycle.desired, DesiredState::Armed);
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
        assert_eq!(camera.effects.count("stop"), 0);
        service.shutdown().unwrap();

        // A disconnected ingress permanently refuses these updates without
        // exhausting requester space or producing acknowledgements.
        let mut source = Poller::batch((2..=40).map(|id| update(id, BOB, "status", true)));
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(adapter.offset(), 41);
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
    }

    #[test]
    fn revocation_during_authorized_write_suppresses_handoff_but_settles_intent() {
        let fixture = Fixture::new();
        let (entered, writing) = mpsc::channel();
        let (allow, gate) = mpsc::channel();
        let (opened, sessions) = mpsc::channel();
        let service = Service::start_with(
            fixture.settings(),
            TestRecorder::default(),
            TestPublication::default(),
            move |_, _, _| {
                let source = TestSource::new(Effects::default(), None);
                opened.send(source.clone()).unwrap();
                Ok(Box::new(source))
            },
            move |storage, write| {
                entered.send(write.desired()).unwrap();
                gate.recv_timeout(WAIT).unwrap();
                storage.commit_intent(write.desired())
            },
        )
        .unwrap();
        let transport = Transport(service.control());
        let mut adapter = Adapter::new(service.control(), 1, None).unwrap();
        let mut source = Poller::batch([update(1, ALICE, "arm", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(writing.recv_timeout(WAIT).unwrap(), DesiredState::Armed);
        assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
        assert!(transport.0.revoke_requester(ALICE));
        allow.send(()).unwrap();
        let camera = sessions.recv_timeout(WAIT).unwrap();
        camera.gray(100, 1, 0, true);
        assert_eq!(
            transport.actual(ActualState::Armed).lifecycle.desired,
            DesiredState::Armed
        );
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
        assert!(writing.try_recv().is_err());
        assert!(sessions.try_recv().is_err());
        service.shutdown().unwrap();
        assert_eq!(
            Storage::open(&fixture.settings())
                .unwrap()
                .restore_intent()
                .unwrap(),
            DesiredState::Armed
        );
    }

    #[test]
    fn requester_and_acknowledgement_limits_preserve_offsets_and_prioritize_replies() {
        let fixture = Fixture::new();
        let (service, _, _) = launch(
            &fixture,
            TestRecorder::default(),
            TestPublication::default(),
            None,
        );
        let mut adapter = Adapter::new(service.control(), 0, None).unwrap();
        let full = i64::try_from(REQUESTER_CAPACITY).unwrap();
        let mut source = Poller::batch((0..=full).map(|id| update(id, ALICE, "start", true)));
        assert_eq!(source.step(&mut adapter), Step::Backpressure);
        assert_eq!(adapter.offset(), full);
        assert_eq!(adapter.dropped_acknowledgements(), 0);
        assert!(
            text(adapter.take_outbound(&[ALICE.route.unwrap()]).unwrap())
                .keyboard()
                .is_some()
        );
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(adapter.offset(), full + 1);
        assert_eq!(source.offsets, [0]);
        assert_eq!(adapter.dropped_acknowledgements(), 1);
        for id in 0..ACKNOWLEDGEMENT_CAPACITY {
            assert_eq!(
                adapter.take_acknowledgement().unwrap().id,
                format!("query-{id}")
            );
        }
        assert!(adapter.take_acknowledgement().is_none());
        source.updates = vec![update(full, ALICE, "start", true)];
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(source.offsets, [0, full + 1]);
        for _ in 0..REQUESTER_CAPACITY {
            assert!(
                text(adapter.take_outbound(&[ALICE.route.unwrap()]).unwrap())
                    .keyboard()
                    .is_some()
            );
        }
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
        service.shutdown().unwrap();
    }
    #[test]
    fn status_events_and_notices_use_typed_fields_and_private_delivery_routes() {
        let fixture = Fixture::new();
        let delivery_only = RouteId(2003);
        let unverified = RouteId(2004);
        let verified_unconfigured = RouteId(2005);
        let settings = fixture.settings_with_routes("2003, 2004");
        let mut storage = Storage::open(&settings).unwrap();
        let events: Vec<_> = (0..105)
            .map(|index| seed_incident(&mut storage, 1_700_000_000_000 + index))
            .collect();
        let latest = *events.last().unwrap();
        let publication = EventPublication::new(&fixture);
        let effects = publication.effects.clone();
        let published = Arc::clone(&publication.state);
        {
            let mut state = published.lock().unwrap();
            state.availability.insert(
                latest.id,
                EventAvailability {
                    preview_revision: Some(1),
                    recording: Some(FinalizedRecording {
                        total_duration: Duration::from_millis(8_500),
                        revision: Some(2),
                    }),
                },
            );
            state.readiness.push_back(ReadyEvent {
                incident: latest,
                kind: EventMediaKind::Recording,
            });
        }
        let service = Service::start_with(
            settings,
            TestRecorder::default(),
            publication,
            |_, _, _| Ok(Box::new(TestSource::new(Effects::default(), None))),
            |storage, write| storage.commit_intent(write.desired()),
        )
        .unwrap();
        let control = service.control();
        let mut adapter = Adapter::new(control.clone(), 1, None).unwrap();

        // Wait until the published event has reached both configured queues.
        eventually(|| {
            let notices = control.signals.notices.lock().unwrap();
            notices
                .iter()
                .all(|destination| !destination.events.is_empty())
                .then_some(())
        });
        for _ in 0..4 {
            assert!(adapter.take_outbound(&[verified_unconfigured]).is_none());
        }
        control
            .signals
            .notify(Notice::Pressure(Pressure::RecorderInput), 2);
        control.signals.notify(
            Notice::TrackFailed(Source::Microphone, SourceFailure::ProcessExit),
            1,
        );
        let verified = [delivery_only, verified_unconfigured];
        let mut found = Vec::new();
        for _ in 0..8 {
            if let Some(intent) = adapter.take_outbound(&verified) {
                let notice = text(intent);
                assert_eq!(notice.destination, delivery_only);
                found.push(notice.text);
            }
        }
        assert_eq!(found.len(), 4);
        assert_eq!(found[0], "Surveillance service started (1 occurrences)");
        assert!(
            found
                .iter()
                .any(|entry| entry == "Recorder input queue is full (2 occurrences)")
        );
        assert!(
            found
                .iter()
                .any(|entry| entry == "Microphone became unavailable (1 occurrences)")
        );
        assert!(found.iter().any(|entry| entry.starts_with(
            "Event recording finalized
"
        )
            && entry.contains("preview available | original available | duration 8.500 s")));
        let newly_verified = [delivery_only, unverified];
        for expected in &found {
            let notice = text(adapter.take_outbound(&newly_verified).unwrap());
            assert_eq!(notice.destination, unverified);
            assert_eq!(&notice.text, expected);
        }
        assert!(adapter.take_outbound(&newly_verified).is_none());
        assert_eq!(effects.count("open_event"), 0);

        let delivery_sender = ControlOrigin {
            actor: ALICE.actor,
            route: Some(delivery_only),
        };
        let mut source = Poller::batch([
            update(1, delivery_sender, "arm", true),
            update(2, BOB, "status", false),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let status = next_text(&mut adapter);
        assert_eq!(status.destination, BOB.route.unwrap());
        for field in [
            "Desired state: disarmed",
            "Actual state: disarmed",
            "Camera: stopped",
            "Microphone: stopped",
            "Recording: idle",
            "Free space: unknown",
            "Pending deliveries: unknown",
            "Last event: Event",
            "Uptime:",
        ] {
            assert!(status.text.contains(field), "{}", status.text);
        }
        assert!(status.text.contains(&latest.triggered_at_ms.to_string()));
        assert!(adapter.take_acknowledgement().is_none());

        let mut source = Poller::batch([update(3, ALICE, "events", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let first = next_text(&mut adapter);
        let mut pages = vec![first.text];
        pages.extend(
            std::iter::from_fn(|| adapter.take_outbound(&[])).map(|intent| text(intent).text),
        );
        assert!(pages.len() > 1);
        let mut rows = Vec::new();
        for page in &pages {
            assert!(page.is_ascii() && page.len() <= 4096);
            let mut lines = page.lines();
            assert_eq!(lines.next(), Some("Recent events"));
            rows.extend(lines);
        }
        assert_eq!(rows.len(), 100);
        for (row, event) in rows.iter().zip(events.iter().rev()) {
            assert!(row.starts_with(&format!(
                "Event {} at {} ",
                event.id.get(),
                event.triggered_at_ms
            )));
            assert!(row.contains(if event.id == latest.id {
                "preview available | original available | duration 8.500 s"
            } else {
                "preview unavailable | original unavailable | duration unknown"
            }));
        }
        assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
        let mut source = Poller::batch([update(4, ALICE, "events", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(next_text(&mut adapter).text.starts_with("Recent events"));
        assert!(control.revoke_requester(ALICE));
        assert!(adapter.take_outbound(&[]).is_none());
        assert!(adapter.take_acknowledgement().is_none());
        assert_eq!(effects.count("open_event"), 0);
        service.shutdown().unwrap();
    }

    fn queue_video(source: &TestSource, scratch: &crate::camera::CaptureSession, seconds: u64) {
        eventually(|| {
            source
                .state
                .lock()
                .unwrap()
                .manual_units
                .is_empty()
                .then_some(())
        });
        source
            .state
            .lock()
            .unwrap()
            .manual_units
            .push_back(manual_video(scratch, 1, seconds));
    }

    #[test]
    fn stalled_clip_keeps_status_responsive_and_media_survives_saturation_and_retry() {
        let fixture = Fixture::new();
        let scratch = manual_scratch(&fixture);
        let (unblock, gate) = mpsc::channel();
        let (service, transport, sessions, windows) =
            launch_manual(fixture.settings(), None, Some(gate));
        let mut adapter = Adapter::new(service.control(), 1, None).unwrap();
        let mut source = Poller::batch([update(1, ALICE, "clip", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let camera = sessions.recv_timeout(WAIT).unwrap();
        for second in 0..5 {
            queue_video(&camera, &scratch, second);
        }
        assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 75));

        transport.wait_state(|status| {
            status.publication
                == PublicationStatus {
                    archive_free_bytes: Some(5_000_000_000),
                    pending_deliveries: Some(4),
                }
        });
        let mut source = Poller::batch([update(2, BOB, "status", false)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let status = next_text(&mut adapter);
        assert_eq!(status.destination, BOB.route.unwrap());
        assert!(status.text.contains("Desired state: disarmed"));
        assert!(
            status.text.contains("Free space: 5000000000 bytes"),
            "{}",
            status.text
        );
        assert!(status.text.contains("Pending deliveries: 4"));
        assert!(adapter.take_outbound(&[]).is_none());

        let end = 2 + i64::try_from(REQUESTER_CAPACITY).unwrap();
        let mut source = Poller::batch((3..=end).map(|id| update(id, BOB, "help", false)));
        assert_eq!(source.step(&mut adapter), Step::Backpressure);
        assert_eq!(adapter.offset(), end);
        unblock.send(()).unwrap();
        let mut helps = 0;
        let (requester, media) = loop {
            match eventually(|| adapter.take_outbound(&[])) {
                Outbound::Manual { requester, media } => break (requester, media),
                Outbound::Text(reply) => {
                    assert_eq!(reply.destination, BOB.route.unwrap());
                    assert!(reply.text.starts_with("Available commands"));
                    helps += 1;
                }
            }
        };
        assert_eq!(requester, ALICE);
        assert_eq!(media.kind, ManualKind::Clip);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(source.offsets, [3]);
        assert_eq!(adapter.offset(), end + 1);
        helps += std::iter::from_fn(|| adapter.take_outbound(&[])).count();
        assert_eq!(helps, REQUESTER_CAPACITY);
        assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
        assert!(adapter.take_acknowledgement().is_none());

        let begin = ManualCommand::BeginDelivery(media.handle);
        assert!(matches!(
            manual_call(&transport, BOB, begin),
            Err(ManualError::StaleHandle)
        ));
        let mut previous = None;
        for outcome in [
            DeliveryOutcome::RetryableFailure,
            DeliveryOutcome::Delivered,
        ] {
            let ManualReply::Delivery {
                attempt,
                reader,
                media: payload,
            } = manual_call(&transport, requester, begin).unwrap()
            else {
                panic!("expected requester-bound delivery");
            };
            assert_eq!(payload, media);
            assert_ne!(previous, Some(attempt));
            previous = Some(attempt);
            let mut bytes = [0; 14];
            assert_eq!(reader.read_at(0, &mut bytes).unwrap(), bytes.len());
            assert_eq!(&bytes, b"manual fixture");
            assert!(matches!(
                manual_call(&transport, requester, ManualCommand::Report(attempt, outcome)),
                Ok(ManualReply::DeliveryReported(result)) if result == outcome
            ));
            assert!(reader.is_cancelled());
        }
        assert!(matches!(
            manual_call(&transport, requester, begin),
            Err(ManualError::StaleHandle)
        ));

        let mut source = Poller::batch([update(end + 1, ALICE, "arm", false)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(next_text(&mut adapter).text.contains("set to armed"));
        let _camera = sessions.recv_timeout(WAIT).unwrap();
        let mut source = Poller::batch([update(end + 2, ALICE, "disarm", false)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(next_text(&mut adapter).text.contains("set to disarmed"));
        service.shutdown().unwrap();
    }

    #[test]
    fn snapshot_handoff_obeys_revocation_and_expiry_at_begin_delivery() {
        let fixture = Fixture::new();
        let scratch = manual_scratch(&fixture);
        let (service, transport, sessions, windows) =
            launch_manual(fixture.settings_with_delivery("2001, 2002", 1), None, None);
        let mut adapter = Adapter::new(service.control(), 1, None).unwrap();
        let mut source = Poller::batch([update(1, ALICE, "snapshot", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let camera = sessions.recv_timeout(WAIT).unwrap();
        queue_video(&camera, &scratch, 0);
        assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 1));
        let Outbound::Manual { requester, media } = eventually(|| adapter.take_outbound(&[]))
        else {
            panic!("expected snapshot");
        };
        let begin = ManualCommand::BeginDelivery(media.handle);
        let Ok(ManualReply::Opened(reader)) =
            manual_call(&transport, requester, ManualCommand::Open(media.handle))
        else {
            panic!("expected snapshot reader");
        };
        eventually(|| reader.released().then_some(()));
        assert!(matches!(
            manual_call(&transport, requester, begin),
            Err(ManualError::StaleHandle)
        ));

        let mut source = Poller::batch([update(2, BOB, "snapshot", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let camera = sessions.recv_timeout(WAIT).unwrap();
        queue_video(&camera, &scratch, 1);
        assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 1));
        // Keep the successful capture in its reservation until revocation.
        eventually(|| adapter.has_ready_capture(BOB).then_some(()));
        assert!(transport.0.revoke_requester(BOB));
        assert!(adapter.take_outbound(&[]).is_none());
        assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
        assert!(adapter.take_acknowledgement().is_none());
        service.shutdown().unwrap();
    }
}
