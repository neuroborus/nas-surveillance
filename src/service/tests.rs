mod runtime;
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
        Settings::parse(&self.settings_text(routes, attempt_seconds)).unwrap()
    }

    fn settings_text(&self, routes: &str, attempt_seconds: u32) -> String {
        include_str!("../../config.example.toml")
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
            )
    }

    fn archive_settings(&self, audio: bool) -> Settings {
        self.archive_settings_with_routes(audio, "2001, 2002")
    }

    fn archive_settings_with_routes(&self, audio: bool, routes: &str) -> Settings {
        Settings::parse(
            &self
                .settings_text(routes, 120)
                .replace(
                    "min_archive_free_bytes = 10000000000",
                    "min_archive_free_bytes = 1",
                )
                .replace("max_recording_seconds = 3600", "max_recording_seconds = 12")
                .replace("quiet_seconds = 10", "quiet_seconds = 1")
                .replace("width = 1920", "width = 320")
                .replace("height = 1080", "height = 180")
                .replace("input_fps = 30", "input_fps = 15")
                .replace("output_fps = 15", "output_fps = 10")
                .replace("bitrate_kbps = 2000", "bitrate_kbps = 400")
                .replace(
                    "enabled = true",
                    if audio {
                        "enabled = true"
                    } else {
                        "enabled = false"
                    },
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

fn eventually<T>(inspect: impl FnMut() -> Option<T>) -> T {
    eventually_within(WAIT, inspect)
}

#[track_caller]
fn eventually_within<T>(budget: Duration, mut inspect: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + budget;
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
    first_video_ns: Option<i64>,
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
                first_video_ns: None,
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
    capacity_gate: Option<Receiver<()>>,
    retry_start_gate: Option<(mpsc::Sender<()>, Receiver<()>)>,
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
        if self.effects.count("record") == 2
            && let Some((entered, release)) = self.retry_start_gate.take()
        {
            entered.send(()).unwrap();
            release.recv_timeout(WAIT).unwrap();
            if cancelled.load(Ordering::Acquire) {
                self.effects.add("retry-cancelled");
            }
        }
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
            if let Some(gate) = self.capacity_gate.take() {
                gate.recv_timeout(WAIT).unwrap();
            }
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

    fn discard(&mut self, _: RecordingId) -> EffectOutcome {
        self.active = false;
        self.effects.add("retry-discarded");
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
                None,
                |_, _, _| panic!("shutdown must prevent opening capture"),
                &shutdown,
            );
        });
        assert!(matches!(
            eventually(|| worker.receive()),
            SourceReport::Opened(SourceOwner::Surveillance(completed), Err(CaptureError::Cancelled)) if completed == id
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
                .any(|entry| entry.value.notice == Notice::ShuttingDown)
        );
        assert!(
            pending
                .iter()
                .any(|entry| entry.value.notice == Notice::Stopped)
        );
        assert_eq!(
            pending
                .iter()
                .filter(|entry| entry.value.notice == Notice::Pressure(Pressure::Control))
                .map(|entry| entry.value.occurrences)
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
fn capture_epoch_rejects_negative_and_unrepresentable_unix_milliseconds() {
    let epoch = CaptureEpoch {
        sampled_at: Instant::now(),
        elapsed_at_sample: Duration::ZERO,
        wall: Some(UNIX_EPOCH - Duration::from_secs(1)),
    };
    assert_eq!(epoch.unix_ms(Duration::from_millis(999)), None);
    assert_eq!(epoch.unix_ms(Duration::from_secs(1)), Some(0));
    assert_eq!(epoch.unix_ms(Duration::from_millis(1234)), Some(234));
    assert_eq!(epoch.unix_ms(Duration::MAX), None);
}

#[test]
fn reopened_generation_ignores_a_capacity_report_already_in_flight() {
    let fixture = Fixture::new();
    let capacity = Arc::new(AtomicBool::new(false));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let effects = Effects::default();
    let (release, probe) = mpsc::channel();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder {
            capacity: Some(Arc::clone(&capacity)),
            capacity_gate: Some(probe),
            starts: Arc::clone(&starts),
            effects: effects.clone(),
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
    effects.wait("record");
    transport.actual(ActualState::Armed);
    capacity.store(true, Ordering::Release);
    effects.wait("capacity-ready");

    source.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    source.gray(600, 2, 100, true);
    transport.wait_state(|s| s.recording == RecordingStatus::Starting);
    // The superseded probe can return now. The fresh attempt gets its own
    // capacity decision and does not inherit the old report.
    capacity.store(false, Ordering::Release);
    release.send(()).unwrap();
    eventually(|| (effects.count("record") == 2).then_some(()));
    transport.actual(ActualState::Armed);
    source.gray(800, 2, 100, true);
    assert_eq!(starts.lock().unwrap().len(), 2);

    capacity.store(true, Ordering::Release);
    transport.actual(ActualState::Recording);
    let starts = starts.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(starts.windows(2).all(|pair| pair[0].0 != pair[1].0));
    assert!(starts.iter().all(|(id, at)| {
        id.session() == starts[0].0.session() && *at == Duration::from_millis(400)
    }));
    drop(starts);
    service.shutdown().unwrap();
}

#[test]
fn superseded_retry_that_wins_admission_is_discarded_before_fresh_trigger() {
    let fixture = Fixture::new();
    let capacity = Arc::new(AtomicBool::new(false));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let effects = Effects::default();
    let (entered, blocked) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder {
            capacity: Some(Arc::clone(&capacity)),
            starts: Arc::clone(&starts),
            effects: effects.clone(),
            retry_start_gate: Some((entered, resume)),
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
    effects.wait("record");
    transport.actual(ActualState::Armed);

    capacity.store(true, Ordering::Release);
    blocked.recv_timeout(WAIT).unwrap();
    source.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    source.gray(600, 2, 100, false);
    assert_eq!(transport.state().recording, RecordingStatus::Starting);
    release.send(()).unwrap();
    effects.wait("retry-cancelled");
    effects.wait("retry-discarded");
    assert_eq!(
        transport.actual(ActualState::Armed).recording,
        RecordingStatus::Idle
    );
    assert_eq!(starts.lock().unwrap().len(), 2);

    source.gray(800, 2, 100, true);
    transport.actual(ActualState::Recording);
    let starts = starts.lock().unwrap();
    assert_eq!(starts.len(), 3);
    assert!(starts.windows(2).all(|pair| pair[0].0 != pair[1].0));
    assert!(
        starts
            .iter()
            .all(|(_, at)| *at == Duration::from_millis(400))
    );
    drop(starts);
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
            last_event: None,
            archive_ingress: false,
            admission: None,
            media: None,
            retry: None,
            recording: RecordingStatus::Idle,
            recording_start: None,
            publication_in_flight: false,
            publication_failed: false,
            publication_status: PublicationStatus::default(),
            refresh_publication: Instant::now(),
            refresh_snapshot: Instant::now(),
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
                    Ok(Box::new(source.clone())),
                ))
                .is_ok()
        );
        coordinator.poll_workers();
        assert!(matches!(
            recorder_port.commands.try_recv(),
            Ok(RecordOperation::Begin(id, ..)) if id == session
        ));
        let observe = |coordinator: &mut Coordinator<'_>, at, brightness| {
            source.queue_gray(at, 1, brightness, true);
            coordinator.poll_media();
        };
        observe(&mut coordinator, 0, 0);
        observe(&mut coordinator, 200, 100);
        observe(&mut coordinator, 400, 100);
        let RecordOperation::Start(attempt, cancelled) = recorder_port.commands.try_recv().unwrap()
        else {
            panic!("expected first start");
        };
        let recording = attempt.id;
        if !fail_start {
            assert!(
                recorder_port
                    .reports
                    .try_send(RecordReport::Started(attempt, EffectOutcome::Succeeded))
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
                Ok(RecordOperation::Finalize { id, .. }) if id == recording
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
            RecordReport::Started(attempt, EffectOutcome::Failed)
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
                RecordOperation::Start(attempt, _)
                    if attempt.id.session() == session && attempt.id != recording
                        && attempt.trigger.at == Duration::from_millis(11800)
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
    assert_eq!(status.last_event, None);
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

    fn video_publication_wait(&self) -> Duration {
        self.capture.video_publication_wait()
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
        let unit = self.capture.take_unit()?;
        if unit.info().codec.source() == Source::Camera {
            self.detector
                .state
                .lock()
                .unwrap()
                .first_video_ns
                .get_or_insert(unit.info().timing.presentation_ns);
        }
        self.detector.effects.add(match unit.info().codec.source() {
            Source::Camera => "capture-video",
            Source::Microphone => "capture-audio",
        });
        Some(unit)
    }

    fn quiesce(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.capture.quiesce(drain)?;
        assert_eq!(self.capture.status().camera.state, TrackState::Stopped);
        assert!(matches!(
            self.capture.status().microphone.state,
            TrackState::Stopped | TrackState::Disabled
        ));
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
            let (entry, _) = signals.take_notification(Some(&verified)).unwrap();
            let notification = entry.value;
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
    last_ready: Option<Incident>,
    readiness: VecDeque<ReadyEvent>,
    availability: std::collections::HashMap<crate::storage::IncidentId, EventAvailability>,
}

struct EventPublication {
    state: Arc<Mutex<PublishedEvents>>,
    effects: Effects,
    file: PathBuf,
    unblock_open: Option<Arc<AtomicBool>>,
    first_snapshot: Option<Receiver<()>>,
}

impl Publication for EventPublication {
    fn publish_next(&mut self, _: &AtomicBool) -> PublicationProgress {
        PublicationProgress::Idle
    }

    fn status(&mut self, _: &AtomicBool) -> PublicationStatus {
        PublicationStatus::default()
    }

    fn last_ready_event(&mut self, _: &AtomicBool) -> Option<Option<Incident>> {
        if let Some(resume) = self.first_snapshot.take() {
            self.effects.add("snapshot");
            resume.recv_timeout(WAIT).unwrap();
        }
        Some(self.state.lock().unwrap().last_ready)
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
            first_snapshot: None,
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
fn status_starts_unknown_and_refreshes_only_from_ready_snapshots() {
    let fixture = Fixture::new();
    let mut storage = Storage::open(&fixture.settings()).unwrap();
    let ready = seed_incident(&mut storage, 1234);
    let admitted = seed_incident(&mut storage, 2345);
    let mut publication = EventPublication::new(&fixture);
    publication.state.lock().unwrap().last_ready = Some(ready);
    let published = Arc::clone(&publication.state);
    let effects = publication.effects.clone();
    let (release, snapshot) = mpsc::channel();
    publication.first_snapshot = Some(snapshot);
    let (service, transport, _) = launch(&fixture, TestRecorder::default(), publication, None);

    effects.wait("snapshot");
    assert_eq!(storage.recent_incidents().unwrap(), [admitted, ready]);
    assert_eq!(transport.state().last_event, None);
    release.send(()).unwrap();
    transport.wait_state(|status| status.last_event == Some(ready));
    published.lock().unwrap().last_ready = None;
    transport.wait_state(|status| status.last_event.is_none());
    assert_eq!(storage.recent_incidents().unwrap(), [admitted, ready]);
    service.shutdown().unwrap();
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
fn events_automatic_begin_and_report_follow_committed_routes() {
    let fixture = Fixture::new();
    let settings = fixture.settings_with_routes("2001");
    let mut store = crate::storage::MediaStorage::open(&settings).unwrap();
    let previous = ALICE.route;
    let added = Some(RouteId(3001));
    let event = store.start_incident(1234).unwrap().incident;
    let incident = Incident {
        id: event,
        triggered_at_ms: 1234,
    };
    let availability = EventAvailability {
        preview_revision: Some(1),
        recording: None,
    };
    let publication = EventPublication::new(&fixture);
    publication
        .state
        .lock()
        .unwrap()
        .availability
        .insert(event, availability);
    let effects = publication.effects.clone();
    let service = Service::start_with(
        settings,
        TestRecorder::default(),
        publication,
        |_, _, _| panic!("event delivery opened a device"),
        |_, _| panic!("event delivery wrote intent"),
    )
    .unwrap();
    let control = service.control();
    let observer = control.notice_policy_observer();
    assert!(store.delivery_route_policy().observe_notices(&observer));
    let ready = events::EventUpdate {
        ready: ReadyEvent {
            incident,
            kind: EventMediaKind::Preview,
        },
        availability,
    };
    control.signals.notify_event(ready);
    assert!(control.take_event_notification(added).is_none());
    let old_handle = control
        .take_event_notification(previous)
        .unwrap()
        .event
        .preview
        .unwrap();
    let Ok(EventReply::Delivery {
        attempt: old_attempt,
        ..
    }) = automatic_reply(&control, previous, DeliveryCommand::Begin(old_handle))
    else {
        panic!("initial route should be allowed");
    };

    store
        .replace_delivery_authorization(&fixture.settings_with_routes("3001"))
        .unwrap();
    for command in [
        DeliveryCommand::Begin(old_handle),
        DeliveryCommand::Report(old_attempt, DeliveryOutcome::Delivered),
    ] {
        assert!(matches!(
            automatic_reply(&control, previous, command),
            Err(EventError::Denied(Denial::Unauthorized))
        ));
    }
    assert_eq!(effects.count("open_event"), 1);

    control.signals.notify_event(ready);
    let handle = control
        .take_event_notification(added)
        .unwrap()
        .event
        .preview
        .unwrap();
    let Ok(EventReply::Delivery { attempt, .. }) =
        automatic_reply(&control, added, DeliveryCommand::Begin(handle))
    else {
        panic!("committed addition should be allowed");
    };
    assert!(matches!(
        automatic_reply(&control, added, DeliveryCommand::Report(attempt, DeliveryOutcome::Delivered)),
        Ok(EventReply::DeliveryReported { attempt: reported, outcome: DeliveryOutcome::Delivered }) if reported == attempt
    ));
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
    payload: Vec<u8>,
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
        output.write_all(&self.payload)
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
    launch_manual_with_recorder(
        settings,
        release,
        gate,
        TestRecorder::default(),
        b"manual fixture",
    )
}

fn launch_manual_with_recorder(
    settings: Settings,
    release: Option<Arc<AtomicBool>>,
    gate: Option<Receiver<()>>,
    recorder: TestRecorder,
    payload: &[u8],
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
        ManualBuilder {
            windows,
            gate,
            payload: payload.to_vec(),
        },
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
            payload: b"manual fixture".to_vec(),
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
        launch_manual_with_recorder(fixture.settings(), None, None, recorder, b"manual fixture");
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
fn journal_setup_pressure_hides_empty_incident_and_retries_original_trigger() {
    for (errno, hold_registration) in [(libc::ENOSPC, true), (libc::EDQUOT, false)] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings(false);
        let mut store = MediaStorage::open(&settings).unwrap();
        store.fail_next_handoff_journal_sync(errno);
        let store = Arc::new(Mutex::new(store));
        let db = fixture.connect();
        let hold = if hold_registration {
            "BEFORE UPDATE OF phase ON media
             WHEN OLD.phase = 'writing' AND NEW.phase = 'deleting'"
        } else {
            "BEFORE DELETE ON media WHEN OLD.phase = 'deleting'"
        };
        db.execute_batch(&format!(
            "CREATE TRIGGER defer_setup_cleanup {hold}
             BEGIN SELECT RAISE(ABORT, 'fixture holds cleanup'); END;"
        ))
        .unwrap();
        let source = TestSource::new(Effects::default(), None);
        let opened = source.clone();
        let service =
            Service::with_archive_source(settings, Arc::clone(&store), move |_, mode, _| {
                assert!(matches!(mode, SourceMode::Surveillance));
                Ok(Box::new(opened.clone()))
            })
            .unwrap();
        let transport = Transport(service.control());
        let before = clock_ms();
        transport.intent(Command::Arm, DesiredState::Armed);
        transport.wait_state(|status| status.camera == TrackState::Running);
        source.gray(100, 1, 0, true);
        transport.actual(ActualState::Armed);
        let after = clock_ms();
        source.trigger(300, 1, 255);
        eventually(|| {
            transport
                .notices()
                .iter()
                .any(|entry| entry.notice == Notice::MediaFailed(MediaFailure::RecordingStart))
                .then_some(())
        });

        // A publication failure shows recovery already tried the blocked
        // transition. The setup row remains recognizable in either phase.
        eventually(|| {
            transport
                .notices()
                .iter()
                .any(|entry| entry.notice == Notice::PublicationFailed)
                .then_some(())
        });
        let phase = if hold_registration {
            "writing"
        } else {
            "deleting"
        };
        let failed: (i64, i64) = db
            .query_row(
                "SELECT i.id, i.triggered_at_ms FROM media m
             JOIN event_parts p ON p.id = m.part
             JOIN incidents i ON i.id = p.incident_id
             WHERE m.phase = ? AND m.replay_source_bytes = 0 AND m.replay_journal_bytes = 0
               AND m.handoff_pressure = 1 AND m.handoff_failed = 3",
                [phase],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert!((before + 500..=after + 500).contains(&failed.1));
        assert!(
            store
                .lock()
                .unwrap()
                .storage()
                .recent_incidents()
                .unwrap()
                .is_empty()
        );
        let EventReply::Recent(events) =
            events_reply(&transport.0, ALICE, EventCommand::Recent).unwrap()
        else {
            panic!("expected history")
        };
        assert!(events.is_empty());

        db.execute_batch("DROP TRIGGER defer_setup_cleanup")
            .unwrap();
        transport.actual(ActualState::Recording);
        let incidents = store.lock().unwrap().storage().recent_incidents().unwrap();
        assert_eq!(incidents.len(), 1);
        assert_ne!(incidents[0].id.get(), failed.0);
        assert_eq!(incidents[0].triggered_at_ms, failed.1);
        let old_routes: i64 = db
            .query_row(
                "SELECT count(*) FROM preview_intents WHERE incident = ?",
                [failed.0],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(old_routes, 0);
        service.shutdown().unwrap();
    }
}

#[test]
fn ready_preview_stays_in_history_during_empty_archive_retirement() {
    use crate::storage::{MediaProducer, RecordingLimits, RecordingStart};
    use std::io::{Read, Write};

    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let store = Mutex::new(MediaStorage::open(&settings).unwrap());
    let producer = MediaProducer::new(&store);
    let now = clock_ms();
    let abandoned = producer
        .reserve_handoff(
            RecordingStart::Incident {
                triggered_at_ms: now,
            },
            RecordingLimits {
                source: 16,
                output: 16,
                journal_fragments: 512,
                journal_terminal: 256,
            },
            now,
        )
        .unwrap();

    {
        let mut store = store.lock().unwrap();
        let preview = store.begin_preview(abandoned.part.incident).unwrap();
        store
            .grow(preview, 2, 0)
            .unwrap()
            .source
            .write_all(b"ok")
            .unwrap();
        store.publish(preview, now, &[]).unwrap();
    }
    let db = fixture.connect();
    db.execute_batch(
        "CREATE TRIGGER defer_archive_cleanup BEFORE DELETE ON media
         WHEN OLD.phase = 'deleting' AND OLD.handoff = 1
         BEGIN SELECT RAISE(ABORT, 'fixture holds cleanup'); END;",
    )
    .unwrap();
    assert!(producer.retire_at(abandoned.media, now).is_err());
    assert_eq!(
        store.lock().unwrap().pending_recovery_after(None).unwrap(),
        [(
            abandoned.media,
            crate::storage::RecoveryTransition::Retirement
        )],
    );

    let store = store.lock().unwrap();
    assert_eq!(
        store.storage().recent_incidents().unwrap(),
        [Incident {
            id: abandoned.part.incident,
            triggered_at_ms: now
        }],
    );
    let ready = store
        .event_ready_media(abandoned.part.incident, None)
        .unwrap();
    assert_eq!(ready.len(), 1);
    assert!(ready[0].preview);
    let mut bytes = [0; 2];
    ready[0]
        .open()
        .unwrap()
        .unwrap()
        .read_exact(&mut bytes)
        .unwrap();
    assert_eq!(&bytes, b"ok");
}

#[test]
fn archive_snapshot_completes_with_full_recorder_ingress_during_seal() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let settings = Arc::new(fixture.archive_settings(false));
    let mut store = MediaStorage::open(&settings).unwrap();
    let (entered, blocked) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    store.stall_next_seal(move || {
        entered.send(()).unwrap();
        resume.recv_timeout(WAIT).unwrap();
    });
    let store = Arc::new(Mutex::new(store));
    let (recorder, publication) = recording::ports(Arc::clone(&settings), Arc::clone(&store));
    let source = TestSource::new(Effects::default(), None);
    let source_for_worker = source.clone();
    let (windows, staged) = mpsc::channel();
    let ingress = crate::camera::queue_limits(&settings)
        .into_iter()
        .sum::<usize>();
    let service = Service::start_coordinator(
        settings,
        recorder,
        publication,
        move |_, mode, _| {
            assert!(matches!(mode, SourceMode::Surveillance));
            Ok(Box::new(source_for_worker.clone()))
        },
        (
            ServiceStorage::Archive(store),
            |storage: &mut Storage, write: IntentWrite| storage.commit_intent(write.desired()),
            false,
        ),
        ManualBuilder {
            windows,
            gate: None,
            payload: b"media".to_vec(),
        },
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|status| status.camera == TrackState::Running);
    source.gray(100, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(300, 1, 255);
    transport.actual(ActualState::Recording);
    source.gray(1500, 1, 255, true);
    blocked.recv_timeout(WAIT).unwrap();

    source.state.lock().unwrap().units += ingress + 1;
    eventually(|| {
        transport
            .notices()
            .iter()
            .any(|entry| entry.notice == Notice::Pressure(Pressure::RecorderInput))
            .then_some(())
    });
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
        .push_back(manual_video(&scratch, 1, 2));
    assert_eq!(staged.recv_timeout(WAIT).unwrap(), (0, 1));
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    assert_eq!(transport.state().recording, RecordingStatus::Sealing);
    release.send(()).unwrap();
    transport.actual(ActualState::Armed);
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
    mod hosted_media;

    use serde_json::{Value, json};

    use super::*;
    use crate::telegram::{
        BotClient, Error, Failure, Update,
        control::{PollSource, Step},
        service::{ACKNOWLEDGEMENT_CAPACITY, Adapter, Outbound, REQUESTER_CAPACITY, Text},
        tests::{
            BLOCKED_RESPONSE, TestClock, async_response, lookup_client, mock_send, request_bytes,
            scripted_lookup, start_test_verifier, use_storage_policy, wait_for_lookup_completion,
            wait_for_proof, with_mock_send,
        },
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
            adapter.step_with_source(self, Instant::now, || false)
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
        serde_json::from_value(update_body(id, origin, action, callback)).unwrap()
    }

    fn update_body(id: i64, origin: ControlOrigin, action: &str, callback: bool) -> Value {
        let chat = json!({"id": origin.route.unwrap().0, "type": "private"});
        let sender = origin.actor.map(|actor| json!({"id": actor.0}));
        if callback {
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
        }
    }

    fn test_client(fixture: &Fixture) -> Arc<BotClient> {
        Arc::new(lookup_client(&fixture.settings()))
    }

    fn text(outbound: Outbound) -> Text {
        let Outbound::Text(text) = outbound else {
            panic!("expected a text intent");
        };
        text
    }

    fn next_text(adapter: &mut Adapter) -> Text {
        text(eventually(|| adapter.take_outbound()))
    }

    #[test]
    fn private_actions_use_exact_pairs_and_revalidate_local_replies() {
        let fixture = Fixture::new();
        let recorder = TestRecorder::default();
        let effects = recorder.effects.clone();
        let (service, transport, _) = launch(&fixture, recorder, TestPublication::default(), None);
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 1, None).unwrap();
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
        assert!(adapter.take_outbound().is_none());
        assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
        assert_eq!(effects.count("open"), 0);

        let mut source = Poller::batch([
            update(6, ALICE, "start", true),
            update(7, BOB, "help", true),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(transport.0.revoke_requester(ALICE));
        assert!(transport.0.revoke_requester(BOB));
        assert!(adapter.take_outbound().is_none());
        assert!(adapter.take_acknowledgement().is_none());
        let mut source = Poller::batch([update(8, ALICE, "arm", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(adapter.offset(), 9);
        assert!(adapter.take_outbound().is_none());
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
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 1, None).unwrap();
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
        assert!(adapter.take_outbound().is_none());
        assert!(adapter.take_acknowledgement().is_none());
        assert_eq!(camera.effects.count("stop"), 0);
        service.shutdown().unwrap();

        // A disconnected ingress permanently refuses these updates without
        // exhausting requester space or producing acknowledgements.
        let mut source = Poller::batch((2..=40).map(|id| update(id, BOB, "status", true)));
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(adapter.offset(), 41);
        assert!(adapter.take_outbound().is_none());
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
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 1, None).unwrap();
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
        assert!(adapter.take_outbound().is_none());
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
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 0, None).unwrap();
        let full = i64::try_from(REQUESTER_CAPACITY).unwrap();
        let mut source = Poller::batch((0..=full).map(|id| update(id, ALICE, "start", true)));
        assert_eq!(source.step(&mut adapter), Step::Backpressure);
        assert_eq!(adapter.offset(), full);
        assert_eq!(adapter.dropped_acknowledgements(), 0);
        assert!(text(adapter.take_outbound().unwrap()).keyboard().is_some());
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
            assert!(text(adapter.take_outbound().unwrap()).keyboard().is_some());
        }
        assert!(adapter.take_outbound().is_none());
        assert!(adapter.take_acknowledgement().is_none());
        service.shutdown().unwrap();
    }
    #[test]
    fn status_events_and_notices_use_typed_fields_and_private_delivery_routes() {
        let fixture = Fixture::new();
        let delivery_only = RouteId(2003);
        let unverified = RouteId(2004);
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
            state.last_ready = Some(latest);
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
        let (mut client, lookups) = scripted_lookup(&fixture.settings_with_routes("2003, 2004"));
        let clock = TestClock::install(&mut client);
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let mut adapter = Adapter::new(control.clone(), Arc::clone(&client), 1, None).unwrap();

        // Wait until the published event has reached both configured queues.
        eventually(|| {
            let notices = control.signals.notices.lock().unwrap();
            notices
                .iter()
                .all(|destination| !destination.events.is_empty())
                .then_some(())
        });
        for _ in 0..4 {
            assert!(adapter.take_outbound().is_none());
        }
        control
            .signals
            .notify(Notice::Pressure(Pressure::RecorderInput), 2);
        control.signals.notify(
            Notice::TrackFailed(Source::Microphone, SourceFailure::ProcessExit),
            1,
        );
        lookups.recv_timeout(WAIT).unwrap().accept();
        wait_for_proof(&verifier, delivery_only);
        let mut found = Vec::new();
        for _ in 0..8 {
            if let Some(intent) = adapter.take_outbound() {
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
        clock.advance_to(&client, Duration::from_secs(1));
        lookups.recv_timeout(WAIT).unwrap().accept();
        wait_for_proof(&verifier, unverified);
        for expected in &found {
            let notice = text(adapter.take_outbound().unwrap());
            assert_eq!(notice.destination, unverified);
            assert_eq!(&notice.text, expected);
        }
        assert!(adapter.take_outbound().is_none());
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
        pages
            .extend(std::iter::from_fn(|| adapter.take_outbound()).map(|intent| text(intent).text));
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
        assert!(adapter.take_outbound().is_none());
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
    fn text_handoff_distinguishes_expired_automatic_scope_from_requester_permission() {
        let fixture = Fixture::new();
        let settings = fixture.settings_with_routes("2001");
        let (mut client, lookups) = scripted_lookup(&settings);
        let clock = TestClock::install(&mut client);
        let (client, sends) = with_mock_send(client, |request| async move {
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(body["chat_id"], 2001);
            match body["text"].as_str().unwrap() {
                "Surveillance controls" => assert_eq!(
                    body["reply_markup"]["inline_keyboard"][0]
                        .as_array()
                        .unwrap()
                        .len(),
                    8
                ),
                "Surveillance service started (3 occurrences)" => {
                    assert!(body.get("reply_markup").is_none());
                }
                other => panic!("unexpected reply: {other}"),
            }
            Ok(async_response(
                200,
                r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2001}}}"#,
            ))
        });
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let service = Service::start_with(
            settings,
            TestRecorder::default(),
            TestPublication::default(),
            |_, _, _| panic!("text handoff started a device"),
            |_, _| panic!("text handoff wrote intent"),
        )
        .unwrap();
        let mut adapter = Adapter::new(service.control(), Arc::clone(&client), 1, None).unwrap();
        let first = lookups.recv_timeout(WAIT).unwrap();
        assert!(adapter.take_outbound().is_none());
        first.accept();
        wait_for_proof(&verifier, ALICE.route.unwrap());

        let automatic = next_text(&mut adapter);
        assert!(automatic.text.starts_with("Surveillance service started"));
        let mut source = Poller::batch([update(1, ALICE, "start", false)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let reply = next_text(&mut adapter);
        assert_eq!(automatic.destination, reply.destination);
        clock.advance_to(&client, Duration::from_secs(7 * 60));
        let refresh = lookups.recv_timeout(WAIT).unwrap();
        clock.advance_to(&client, Duration::from_secs(15 * 60));
        service.control().signals.notify(Notice::Started, 2);
        assert!(matches!(
            adapter.send_text(automatic),
            Err(Error::NotStarted)
        ));
        assert_eq!(sends.load(Ordering::Relaxed), 0);
        assert_eq!(adapter.send_text(reply).unwrap().message_id, 46);
        assert_eq!(sends.load(Ordering::Relaxed), 1);
        assert!(adapter.take_outbound().is_none());
        refresh.accept();
        wait_for_proof(&verifier, ALICE.route.unwrap());
        let retried = next_text(&mut adapter);
        assert_eq!(retried.text, "Surveillance service started (3 occurrences)");
        assert_eq!(adapter.send_text(retried).unwrap().message_id, 46);
        assert!(adapter.take_outbound().is_none());

        let mut source = Poller::batch([update(2, ALICE, "help", false)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let reply = next_text(&mut adapter);
        assert!(service.control().revoke_requester(ALICE));
        assert!(matches!(adapter.send_text(reply), Err(Error::NotStarted)));
        assert_eq!(sends.load(Ordering::Relaxed), 2);
        service.shutdown().unwrap();
    }

    #[test]
    fn committed_removal_cancels_stalled_binder_text_and_suppresses_late_result() {
        let fixture = Fixture::new();
        let settings = fixture.settings();
        let mut store = crate::storage::MediaStorage::open(&settings).unwrap();
        let mut client = lookup_client(&settings);
        use_storage_policy(&mut client, &store);
        let (started, reached_http) = mpsc::channel();
        let (client, sends) = with_mock_send(client, move |request| {
            let started = started.clone();
            async move {
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                assert_eq!(body["chat_id"], 2001);
                let (late, response) = tokio::sync::oneshot::channel::<()>();
                started.send(late).unwrap();
                let _ = response.await;
                Ok(async_response(
                    200,
                    r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2001}}}"#,
                ))
            }
        });
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        wait_for_proof(&verifier, ALICE.route.unwrap());
        let (service, _, _) = launch(
            &fixture,
            TestRecorder::default(),
            TestPublication::default(),
            None,
        );
        let mut adapter = Adapter::new(service.control(), client, 1, None).unwrap();
        let notice = next_text(&mut adapter);
        assert_eq!(notice.destination, ALICE.route.unwrap());
        let (done, completed) = mpsc::channel();
        let sender = thread::spawn(move || {
            done.send(adapter.send_text(notice)).unwrap();
        });
        let late = reached_http.recv_timeout(WAIT).unwrap();
        store
            .replace_delivery_authorization(&fixture.settings_with_routes("2002"))
            .unwrap();
        assert!(matches!(
            completed.recv_timeout(WAIT).unwrap(),
            Err(Error::Ambiguous(_))
        ));
        assert!(late.send(()).is_err());
        sender.join().unwrap();
        assert_eq!(sends.load(Ordering::Relaxed), 1);
        assert!(verifier.status(ALICE.route.unwrap()).is_none());
        service.shutdown().unwrap();
    }

    #[test]
    fn event_notice_expiry_cancels_stalled_http_and_fences_old_handoffs_after_reproof() {
        let fixture = Fixture::new();
        let settings = fixture.settings_with_routes("2001");
        let mut storage = Storage::open(&settings).unwrap();
        let incidents = [1_700_000_000_000, 1_700_000_000_001]
            .map(|triggered| seed_incident(&mut storage, triggered));
        let (mut client, lookups) = scripted_lookup(&settings);
        let clock = TestClock::install(&mut client);
        let (started, reached_http) = mpsc::channel();
        let started = Mutex::new(Some(started));
        let (client, sends) = with_mock_send(client, move |request| {
            let started = started.lock().unwrap().take();
            async move {
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                assert_eq!(body["chat_id"], 2001);
                assert!(
                    body["text"]
                        .as_str()
                        .unwrap()
                        .starts_with("Event preview ready")
                );
                if let Some(started) = started {
                    let (late, response) = tokio::sync::oneshot::channel::<()>();
                    started.send(late).unwrap();
                    let _ = response.await;
                }
                Ok(async_response(200, RECEIPT))
            }
        });
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let service = Service::start_with(
            settings,
            TestRecorder::default(),
            TestPublication::default(),
            |_, _, _| panic!("event notice started a device"),
            |_, _| panic!("event notice wrote intent"),
        )
        .unwrap();
        let control = service.control();
        let mut adapter = Adapter::new(control.clone(), Arc::clone(&client), 1, None).unwrap();
        let route = ALICE.route.unwrap();
        lookups.recv_timeout(WAIT).unwrap().accept();
        wait_for_proof(&verifier, route);
        assert!(
            next_text(&mut adapter)
                .text
                .starts_with("Surveillance service started")
        );

        for incident in incidents {
            control.signals.notify_event(events::EventUpdate {
                ready: ReadyEvent {
                    incident,
                    kind: EventMediaKind::Preview,
                },
                availability: EventAvailability {
                    preview_revision: Some(1),
                    recording: None,
                },
            });
        }
        let in_flight = next_text(&mut adapter);
        let old_handoff = next_text(&mut adapter);
        assert_ne!(in_flight.text, old_handoff.text);
        let expected_retry = old_handoff.text.clone();
        let (done, completed) = mpsc::channel();
        let sender = thread::spawn(move || {
            done.send(adapter.send_text(in_flight)).unwrap();
            adapter
        });
        let late = reached_http.recv_timeout(WAIT).unwrap();
        clock.advance_to(&client, Duration::from_secs(7 * 60));
        let refresh = lookups.recv_timeout(WAIT).unwrap();
        clock.advance_to(&client, Duration::from_secs(15 * 60));
        assert!(matches!(
            completed.recv_timeout(WAIT).unwrap(),
            Err(Error::Ambiguous(_))
        ));
        assert!(late.send(()).is_err());
        let mut adapter = sender.join().unwrap();
        refresh.accept();
        wait_for_proof(&verifier, route);
        assert!(matches!(
            adapter.send_text(old_handoff),
            Err(Error::NotStarted)
        ));
        assert_eq!(sends.load(Ordering::Relaxed), 1);
        let retried = next_text(&mut adapter);
        assert_eq!(retried.text, expected_retry);
        assert_eq!(adapter.send_text(retried).unwrap().message_id, 46);
        assert!(adapter.take_outbound().is_none());
        assert_eq!(sends.load(Ordering::Relaxed), 2);
        service.shutdown().unwrap();
    }

    #[test]
    fn returned_notice_handoffs_keep_latest_health_details_and_oldest_event_eviction() {
        let fixture = Fixture::new();
        let settings = fixture.settings_with_routes("2001");
        let mut storage = Storage::open(&settings).unwrap();
        let (mut client, lookups) = scripted_lookup(&settings);
        let clock = TestClock::install(&mut client);
        let (client, sends) = with_mock_send(client, |_| async {
            panic!("an expired handoff reached HTTP");
        });
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let service = Service::start_with(
            settings,
            TestRecorder::default(),
            TestPublication::default(),
            |_, _, _| panic!("notice started a device"),
            |_, _| panic!("notice wrote intent"),
        )
        .unwrap();
        let control = service.control();
        let mut adapter = Adapter::new(control.clone(), Arc::clone(&client), 1, None).unwrap();
        let route = ALICE.route.unwrap();
        lookups.recv_timeout(WAIT).unwrap().accept();
        wait_for_proof(&verifier, route);
        assert!(
            next_text(&mut adapter)
                .text
                .starts_with("Surveillance service started")
        );

        control.signals.notify(
            Notice::RecordingWriteFailed(RecordingWriteError::StorageFull),
            1,
        );
        let older_failure = next_text(&mut adapter);
        control.signals.notify(Notice::RecordingWriteRecovered, 1);
        let recovery = next_text(&mut adapter);
        control.signals.notify(
            Notice::RecordingWriteFailed(RecordingWriteError::WriteFailed),
            2,
        );
        let newer_failure = next_text(&mut adapter);

        let mut publish_event = |index| {
            control.signals.notify_event(events::EventUpdate {
                ready: ReadyEvent {
                    incident: seed_incident(&mut storage, 1_700_000_000_000 + index),
                    kind: EventMediaKind::Preview,
                },
                availability: EventAvailability {
                    preview_revision: Some(1),
                    recording: None,
                },
            });
        };
        publish_event(0);
        let oldest_event = next_text(&mut adapter);
        publish_event(1);
        let next_event = next_text(&mut adapter);
        let expected_event = next_event.text.clone();

        clock.advance_to(&client, Duration::from_secs(7 * 60));
        let refresh = lookups.recv_timeout(WAIT).unwrap();
        clock.advance_to(&client, Duration::from_secs(15 * 60));
        for notice in [
            older_failure,
            recovery,
            newer_failure,
            oldest_event,
            next_event,
        ] {
            assert!(matches!(adapter.send_text(notice), Err(Error::NotStarted)));
        }
        for index in 2..=events::EVENT_NOTICES {
            publish_event(index as i64);
        }
        assert!(adapter.take_outbound().is_none());
        refresh.accept();
        wait_for_proof(&verifier, route);

        assert_eq!(
            next_text(&mut adapter).text,
            "Recording writes recovered (1 occurrences)"
        );
        assert_eq!(
            next_text(&mut adapter).text,
            "Recording write failed (3 occurrences)"
        );
        assert_eq!(next_text(&mut adapter).text, expected_event);
        for _ in 1..events::EVENT_NOTICES {
            assert!(adapter.take_outbound().is_some());
        }
        assert!(adapter.take_outbound().is_none());
        assert_eq!(sends.load(Ordering::Relaxed), 0);
        service.shutdown().unwrap();
    }

    #[test]
    fn newly_allowed_delivery_only_route_receives_health_and_event_notices() {
        let fixture = Fixture::new();
        let settings = fixture.settings_with_routes("2001");
        let mut store = crate::storage::MediaStorage::open(&settings).unwrap();
        let (mut client, lookups) = scripted_lookup(&settings);
        use_storage_policy(&mut client, &store);
        let clock = TestClock::install(&mut client);
        let (observed, texts) = mpsc::channel();
        let (client, sends) = with_mock_send(client, move |request| {
            let observed = observed.clone();
            async move {
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                assert_eq!(body["chat_id"], 2003);
                observed
                    .send(body["text"].as_str().unwrap().to_owned())
                    .unwrap();
                Ok(async_response(
                    200,
                    r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2003}}}"#,
                ))
            }
        });
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let service = Service::start_with(
            settings,
            TestRecorder::default(),
            TestPublication::default(),
            |_, _, _| panic!("delivery-only route opened a device"),
            |_, _| panic!("delivery-only route wrote intent"),
        )
        .unwrap();
        let control = service.control();
        let mut adapter = Adapter::new(control.clone(), Arc::clone(&client), 1, None).unwrap();
        let initial = lookups.recv_timeout(WAIT).unwrap();
        let route = RouteId(2003);
        store
            .replace_delivery_authorization(&fixture.settings_with_routes("2003"))
            .unwrap();
        initial.accept();
        wait_for_lookup_completion(&client);
        clock.advance_to(&client, Duration::from_secs(1));
        let added = lookups.recv_timeout(WAIT).unwrap();
        assert_eq!(added.route, route);
        control
            .signals
            .notify(Notice::Pressure(Pressure::RecorderInput), 2);
        let incident = store.start_incident(1_700_000_000_000).unwrap().incident;
        control.signals.notify_event(events::EventUpdate {
            ready: ReadyEvent {
                incident: Incident {
                    id: incident,
                    triggered_at_ms: 1_700_000_000_000,
                },
                kind: EventMediaKind::Preview,
            },
            availability: EventAvailability {
                preview_revision: Some(1),
                recording: None,
            },
        });
        assert!(adapter.take_outbound().is_none());
        added.accept();
        wait_for_proof(&verifier, route);

        for _ in 0..2 {
            let notice = next_text(&mut adapter);
            adapter.send_text(notice).unwrap();
        }
        assert_eq!(
            texts.recv_timeout(WAIT).unwrap(),
            "Recorder input queue is full (2 occurrences)"
        );
        assert!(
            texts
                .recv_timeout(WAIT)
                .unwrap()
                .starts_with("Event preview ready")
        );
        let origin = ControlOrigin {
            actor: ALICE.actor,
            route: Some(route),
        };
        let mut source = Poller::batch([
            update(1, origin, "arm", false),
            update(2, origin, "arm", true),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(adapter.take_acknowledgement().is_none());
        assert!(adapter.take_outbound().is_none());
        assert_eq!(sends.load(Ordering::Relaxed), 2);
        service.shutdown().unwrap();
    }

    #[test]
    fn current_bot_block_fences_refresh_and_replayed_updates_for_delivery_only_route() {
        let fixture = Fixture::new();
        let route = RouteId(2003);
        let settings = fixture.settings_with_routes("2003");
        let mut store = crate::storage::MediaStorage::open(&settings).unwrap();
        let (mut client, lookups) = scripted_lookup(&settings);
        use_storage_policy(&mut client, &store);
        let clock = TestClock::install(&mut client);
        let (client, sends) = with_mock_send(client, |request| async move {
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(body["chat_id"], 2003);
            Ok(async_response(403, BLOCKED_RESPONSE))
        });
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let request = lookups.recv_timeout(WAIT).unwrap();
        assert_eq!(request.route, route);
        request.accept();
        wait_for_proof(&verifier, route);
        let recorder = TestRecorder::default();
        let effects = recorder.effects.clone();
        let service = Service::start_with(
            settings,
            recorder,
            TestPublication::default(),
            |_, _, _| panic!("a delivery-only route started a device"),
            |_, _| panic!("a delivery-only route wrote intent"),
        )
        .unwrap();
        let mut adapter = Adapter::new(service.control(), Arc::clone(&client), 1, None).unwrap();
        let notice = next_text(&mut adapter);
        let delivery_only = ControlOrigin {
            actor: ALICE.actor,
            route: Some(route),
        };
        let mut source = Poller::batch([update(1, delivery_only, "arm", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(adapter.take_acknowledgement().is_none());

        clock.advance_to(&client, Duration::from_secs(7 * 60));
        let old_refresh = lookups.recv_timeout(WAIT).unwrap();
        assert!(matches!(
            adapter.send_text(notice),
            Err(Error::Terminal(crate::telegram::Failure::BotBlocked))
        ));
        old_refresh.accept();
        wait_for_lookup_completion(&client);
        assert!(adapter.take_outbound().is_none());
        assert_eq!(verifier.status(route).unwrap().expires_at, None);
        store
            .replace_delivery_authorization(&fixture.settings_with_routes("2002"))
            .unwrap();
        store
            .replace_delivery_authorization(&fixture.settings_with_routes("2003"))
            .unwrap();
        clock.advance_to(&client, Duration::from_secs(60 * 60));

        let mut source = Poller::batch([
            update(1, delivery_only, "arm", true),
            update(2, delivery_only, "help", false),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(adapter.take_outbound().is_none());
        assert!(adapter.take_acknowledgement().is_none());
        assert_eq!(effects.count("start"), 0);
        assert_eq!(sends.load(Ordering::Relaxed), 1);
        let status = verifier.status(route).unwrap();
        assert!(status.blocked);
        assert_eq!(status.expires_at, None);
        assert_eq!(status.next_check, None);
        assert!(matches!(
            lookups.recv_timeout(Duration::from_millis(20)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        drop(verifier);

        let mut fresh = lookup_client(&fixture.settings_with_routes("2003"));
        use_storage_policy(&mut fresh, &store);
        let fresh = Arc::new(fresh);
        let fresh = start_test_verifier(&fresh);
        wait_for_proof(&fresh, route);
        assert!(!fresh.status(route).unwrap().blocked);
        service.shutdown().unwrap();
    }

    #[test]
    fn stalled_clip_keeps_status_responsive_and_media_survives_saturation_and_retry() {
        let fixture = Fixture::new();
        let scratch = manual_scratch(&fixture);
        let (unblock, gate) = mpsc::channel();
        let (service, transport, sessions, windows) =
            launch_manual(fixture.settings(), None, Some(gate));
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 1, None).unwrap();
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
        assert!(adapter.take_outbound().is_none());

        let end = 2 + i64::try_from(REQUESTER_CAPACITY).unwrap();
        let mut source = Poller::batch((3..=end).map(|id| update(id, BOB, "help", false)));
        assert_eq!(source.step(&mut adapter), Step::Backpressure);
        assert_eq!(adapter.offset(), end);
        unblock.send(()).unwrap();
        let mut helps = 0;
        let (requester, media) = loop {
            match eventually(|| adapter.take_outbound()) {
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
        helps += std::iter::from_fn(|| adapter.take_outbound()).count();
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
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 1, None).unwrap();
        let mut source = Poller::batch([update(1, ALICE, "snapshot", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let camera = sessions.recv_timeout(WAIT).unwrap();
        queue_video(&camera, &scratch, 0);
        assert_eq!(windows.recv_timeout(WAIT).unwrap(), (0, 1));
        let Outbound::Manual { requester, media } = eventually(|| adapter.take_outbound()) else {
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
        eventually(|| adapter.ready_capture(BOB));
        assert!(transport.0.revoke_requester(BOB));
        assert!(adapter.take_outbound().is_none());
        assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
        assert!(adapter.take_acknowledgement().is_none());
        service.shutdown().unwrap();
    }

    const TABLELESS_PHOTO: &[u8] = &[
        0xff, 0xd8, // SOI
        0xff, 0xc0, 0, 11, 8, 0, 1, 0, 1, 1, 1, 0x11, 0, // baseline frame, 1x1
        0xff, 0xda, 0, 8, 1, 1, 0, 0, 63, 0, // scan header
        0x3f, 0xff, 0xd9, // synthetic scan and EOI
    ];
    // One grayscale block at level 128. Its DC difference and AC end-of-block
    // use one-bit codes, and its quantization coefficients are all one.
    const PHOTO: &[u8] = &{
        let mut photo = [0; 109 + TABLELESS_PHOTO.len()];
        photo[0] = 0xff;
        photo[1] = 0xd8;
        photo[2] = 0xff;
        photo[3] = 0xdb;
        photo[5] = 67;
        let mut i = 7;
        while i < 71 {
            photo[i] = 1;
            i += 1;
        }
        photo[71] = 0xff;
        photo[72] = 0xc4;
        photo[74] = 38;
        photo[76] = 1; // DC table 0 has one symbol of length one.
        photo[93] = 0x10; // AC table 0.
        photo[94] = 1;
        let mut i = 2;
        while i < TABLELESS_PHOTO.len() {
            photo[109 + i] = TABLELESS_PHOTO[i];
            i += 1;
        }
        photo
    };
    const CLIP: &[u8] = b"\0\0\0\x14ftypisom\0\0\x02\0isom";
    const RECEIPT: &str = r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2001}}}"#;

    fn hosted_capture(
        adapter: &mut Adapter,
        sessions: &Receiver<TestSource>,
        scratch: &crate::camera::CaptureSession,
        clip: bool,
    ) -> ManualMedia {
        let action = if clip { "clip" } else { "snapshot" };
        let mut source = Poller::batch([update(1, ALICE, action, clip)]);
        assert_eq!(source.step(adapter), Step::Ready);
        let camera = sessions.recv_timeout(WAIT).unwrap();
        for second in 0..if clip { 5 } else { 1 } {
            queue_video(&camera, scratch, second);
        }
        eventually(|| adapter.ready_capture(ALICE))
    }

    async fn assert_multipart(
        request: reqwest::Request,
        method: &str,
        filename: &str,
        mime: &str,
        payload: &[u8],
    ) -> Vec<u8> {
        assert_eq!(request.url().path(), format!("/botsynthetic/{method}"));
        let length: usize = request.headers()["content-length"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let boundary = request.headers()["content-type"]
            .to_str()
            .unwrap()
            .strip_prefix("multipart/form-data; boundary=")
            .unwrap()
            .to_owned();
        let body = request_bytes(request).await.unwrap();
        assert_eq!(length, body.len());
        let trailer = format!("\r\n--{boundary}--\r\n");
        assert!(body.ends_with(trailer.as_bytes()));
        let start = body.len() - trailer.len() - payload.len();
        assert_eq!(&body[start..start + payload.len()], payload);
        let headers = std::str::from_utf8(&body[..start]).unwrap();
        assert!(headers.contains("name=\"chat_id\"\r\n\r\n2001\r\n"));
        assert!(headers.contains(&format!("filename=\"{filename}\"")));
        assert!(headers.ends_with(&format!("Content-Type: {mime}\r\n\r\n")));
        body
    }

    #[test]
    fn hosted_manual_photo_retries_settlement_under_pressure_before_a_fresh_send() {
        let fixture = Fixture::new();
        let scratch = manual_scratch(&fixture);
        let settings = fixture.settings_with_routes("2002");
        let client = lookup_client(&settings);
        let (service, transport, sessions, _windows) =
            launch_manual_with_recorder(settings, None, None, TestRecorder::default(), PHOTO);
        let (first_sent, first) = mpsc::channel();
        let (retryable, response) = tokio::sync::oneshot::channel();
        let response = Mutex::new(Some(response));
        let sends = AtomicUsize::new(0);
        let (second_sent, second) = mpsc::channel();
        let (retried, retry) = mpsc::channel();
        let (confirm, receipt) = tokio::sync::oneshot::channel();
        let receipt = Mutex::new(Some(receipt));
        let (client, calls) = with_mock_send(client, move |request| {
            let index = sends.fetch_add(1, Ordering::Relaxed);
            let response = (index == 0).then(|| response.lock().unwrap().take().unwrap());
            let first_sent = first_sent.clone();
            let second_sent = second_sent.clone();
            let retried = retried.clone();
            let receipt = (index == 2).then(|| receipt.lock().unwrap().take().unwrap());
            async move {
                if index == 1 {
                    second_sent.send(Instant::now()).unwrap();
                    // The connector failed before sending a request.
                    return Err(Failure::Connect);
                }
                if index == 3 {
                    assert!(request.url().path().ends_with("/sendMessage"));
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    assert_eq!(body["chat_id"], 2001);
                    assert_eq!(body["text"], "Manual capture delivered.");
                    return Ok(async_response(200, RECEIPT));
                }
                assert_multipart(request, "sendPhoto", "photo.jpg", "image/jpeg", PHOTO).await;
                match index {
                    0 => {
                        first_sent.send(()).unwrap();
                        response.unwrap().await.unwrap();
                        Ok(async_response(
                            429,
                            r#"{"ok":false,"error_code":429,"parameters":{"retry_after":1}}"#,
                        ))
                    }
                    2 => {
                        retried.send(()).unwrap();
                        Ok(async_response(200, receipt.unwrap().await.unwrap()))
                    }
                    _ => panic!("unexpected media redispatch"),
                }
            }
        });
        let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
            .unwrap()
            .with_manual_delivery()
            .unwrap();
        let media = hosted_capture(&mut adapter, &sessions, &scratch, false);
        let ManualReply::Opened(original) =
            manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
        else {
            panic!("expected original photo lease")
        };
        let hold_replies = || {
            (1..=REPLIES)
                .map(|used| {
                    let ticket = transport.ticket(BOB, Command::Status);
                    if used < REPLIES {
                        transport.state();
                    }
                    ticket
                })
                .collect::<Vec<_>>()
        };
        let wait_for_pressure = || {
            eventually(|| {
                transport.0.take_notification().and_then(|notification| {
                    matches!(notification.notice, Notice::Pressure(Pressure::Control)).then_some(())
                })
            });
        };

        let held = hold_replies();
        assert!(adapter.take_outbound().is_none());
        wait_for_pressure();
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        drop(held);
        first.recv_timeout(WAIT).unwrap();
        while transport.0.take_notification().is_some() {}

        let held = hold_replies();
        let released_at = Instant::now();
        retryable.send(()).unwrap();
        wait_for_pressure();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(!original.is_cancelled());
        drop(held);

        assert!(second.recv_timeout(WAIT).unwrap() >= released_at + Duration::from_secs(1));
        retry.recv_timeout(WAIT).unwrap();
        let retained_until = original.retained_until().unwrap();
        assert!(Instant::now() < retained_until && retained_until < media.expires_at);
        assert!(retained_until <= Instant::now() + Duration::from_secs(10));
        assert!(matches!(
            manual_call(
                &transport,
                ALICE,
                ManualCommand::BeginDelivery(media.handle)
            ),
            Err(ManualError::Busy)
        ));
        confirm.send(RECEIPT).unwrap();
        let reply = next_text(&mut adapter);
        assert_eq!(reply.destination, ALICE.route.unwrap());
        assert_eq!(reply.text, "Manual capture delivered.");
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(adapter.send_text(reply).unwrap().message_id, 46);
        assert_eq!(calls.load(Ordering::Relaxed), 4);
        assert!(original.is_cancelled());
        assert!(matches!(
            manual_call(
                &transport,
                ALICE,
                ManualCommand::BeginDelivery(media.handle)
            ),
            Err(ManualError::StaleHandle)
        ));
        service.shutdown().unwrap();
    }

    #[test]
    fn hosted_manual_clip_reports_degraded_audio_and_never_replays_uncertain_acceptance() {
        for (response, expected) in [
            (
                Some((403, r#"{"ok":false,"error_code":403}"#)),
                "Manual delivery failed.",
            ),
            (
                Some((
                    200,
                    r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2002}}}"#,
                )),
                "Manual delivery could not be confirmed.",
            ),
            (None, "Manual delivery could not be confirmed."),
        ] {
            let fixture = Fixture::new();
            let scratch = manual_scratch(&fixture);
            let (service, transport, sessions, _windows) = launch_manual_with_recorder(
                fixture.settings(),
                None,
                None,
                TestRecorder::default(),
                CLIP,
            );
            let (client, calls) = mock_send(move |request| async move {
                let body =
                    assert_multipart(request, "sendVideo", "video.mp4", "video/mp4", CLIP).await;
                let wire = String::from_utf8_lossy(&body);
                assert!(wire.contains("name=\"caption\"\r\n\r\nAudio is degraded."));
                assert!(!wire.contains("name=\"supports_streaming\""));
                // The complete upload was consumed. Losing the response
                // leaves remote acceptance possible.
                response
                    .map(|(status, body)| async_response(status, body))
                    .ok_or(Failure::Exchange)
            });
            let client = Arc::new(client);
            let mut adapter = Adapter::new(service.control(), client.clone(), 1, None)
                .unwrap()
                .with_manual_delivery()
                .unwrap();
            let media = hosted_capture(&mut adapter, &sessions, &scratch, true);
            assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
            let ManualReply::Opened(reader) =
                manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
            else {
                panic!("expected clip lease")
            };
            let reply = next_text(&mut adapter);
            assert_eq!(reply.destination, ALICE.route.unwrap());
            assert_eq!(reply.text, expected);
            assert!(matches!(
                manual_call(
                    &transport,
                    ALICE,
                    ManualCommand::BeginDelivery(media.handle)
                ),
                Err(ManualError::StaleHandle)
            ));
            assert_released(&reader);
            assert!(adapter.revoke_requester(ALICE));
            assert!(matches!(adapter.send_text(reply), Err(Error::NotStarted)));
            drop(adapter);
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            service.shutdown().unwrap();
        }
    }

    #[test]
    fn hosted_manual_fences_expired_and_invalid_photos_before_http() {
        let mut wide = PHOTO.to_vec();
        let frame = PHOTO.len() - TABLELESS_PHOTO.len();
        wide[frame + 10] = 21;
        let mut large = PHOTO.to_vec();
        large[frame + 7..frame + 11].copy_from_slice(&[0x13, 0x89, 0x13, 0x89]);
        let mut missing_quantization = PHOTO.to_vec();
        missing_quantization[frame + 14] = 1;
        let mut missing_huffman = PHOTO.to_vec();
        missing_huffman[frame + 21] = 0x01;
        let mut invalid_huffman = PHOTO.to_vec();
        invalid_huffman[76] = 2;

        let cases = [
            (PHOTO, true),
            (b"not a JPEG".as_slice(), false),
            (TABLELESS_PHOTO, false),
            (missing_quantization.as_slice(), false),
            (missing_huffman.as_slice(), false),
            (invalid_huffman.as_slice(), false),
            (wide.as_slice(), false),
            (large.as_slice(), false),
        ];
        for (payload, expire) in cases {
            let fixture = Fixture::new();
            let scratch = manual_scratch(&fixture);
            let seconds = if expire { 1 } else { 30 };
            let (service, transport, sessions, _windows) = launch_manual_with_recorder(
                fixture.settings_with_delivery("2001, 2002", seconds),
                None,
                None,
                TestRecorder::default(),
                payload,
            );
            let (client, calls) = mock_send(|_| async { panic!("unexpected send") });
            let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
                .unwrap()
                .with_manual_delivery()
                .unwrap();
            let media = hosted_capture(&mut adapter, &sessions, &scratch, false);
            let ManualReply::Opened(reader) =
                manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
            else {
                panic!("expected photo lease")
            };
            if expire {
                eventually(|| reader.released().then_some(()));
            }
            let reply = next_text(&mut adapter);
            assert_eq!(reply.destination, ALICE.route.unwrap());
            assert_eq!(
                reply.text,
                if expire {
                    "Manual capture expired or was cancelled."
                } else {
                    "Manual delivery failed."
                }
            );
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            assert!(reader.is_cancelled());
            service.shutdown().unwrap();
        }
    }

    #[test]
    fn hosted_manual_drops_retry_after_beyond_shortened_retention() {
        let fixture = Fixture::new();
        let scratch = manual_scratch(&fixture);
        let (service, transport, sessions, _windows) = launch_manual_with_recorder(
            fixture.settings(),
            None,
            None,
            TestRecorder::default(),
            PHOTO,
        );
        let (client, calls) = mock_send(|_| async {
            Ok(async_response(
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":12}}"#,
            ))
        });
        let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
            .unwrap()
            .with_manual_delivery()
            .unwrap();
        let media = hosted_capture(&mut adapter, &sessions, &scratch, false);
        let ManualReply::Opened(reader) =
            manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
        else {
            panic!("expected photo lease")
        };
        let reply = next_text(&mut adapter);
        assert_eq!(
            reply.text,
            "Manual delivery retry is outside the retention window."
        );
        assert!(reader.retained_until().unwrap() < media.expires_at);
        assert!(!reader.is_cancelled());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        service.shutdown().unwrap();
    }

    struct StalledPoll {
        entered: mpsc::Sender<()>,
        release: Receiver<()>,
    }

    impl PollSource for StalledPoll {
        fn poll(&mut self, _: i64, _: u32, _: usize) -> Result<Vec<Update>, Error> {
            self.entered.send(()).unwrap();
            self.release.recv_timeout(2 * WAIT).unwrap();
            Ok(Vec::new())
        }
    }

    #[test]
    fn polling_accepts_a_thread_local_stop_predicate() {
        let fixture = Fixture::new();
        let (service, _, _, _windows) = launch_manual(fixture.settings(), None, None);
        let mut adapter = Adapter::new(service.control(), test_client(&fixture), 1, None).unwrap();
        let stop = std::cell::Cell::new(false);
        let mut source = Poller::default();
        assert_eq!(
            adapter.step_with_source(&mut source, Instant::now, || stop.get()),
            Step::Ready
        );
        stop.set(true);
        assert_eq!(
            adapter.step_with_source(&mut source, Instant::now, || stop.get()),
            Step::Stopped
        );
        assert_eq!(source.offsets, [1]);
        service.shutdown().unwrap();
    }

    #[test]
    fn hosted_manual_shutdown_during_poll_closes_exchange_before_poll_returns() {
        hosted_manual_shutdown_closes_exchange(true);
    }

    #[test]
    fn hosted_manual_shutdown_between_polls_closes_exchange() {
        hosted_manual_shutdown_closes_exchange(false);
    }

    fn hosted_manual_shutdown_closes_exchange(polling_in_progress: bool) {
        let fixture = Fixture::new();
        let scratch = manual_scratch(&fixture);
        let (service, transport, sessions, windows) = launch_manual_with_recorder(
            fixture.settings(),
            None,
            None,
            TestRecorder::default(),
            PHOTO,
        );
        let (entered, pending) = mpsc::channel();
        let (holding, closed) = mpsc::channel::<()>();
        let (late, response) = tokio::sync::oneshot::channel::<&'static str>();
        let exchange = Mutex::new(Some((response, holding)));
        let (client, calls) = mock_send(move |request| {
            let (response, holding) = exchange.lock().unwrap().take().unwrap();
            entered.send(()).unwrap();
            async move {
                let _unread = (request, holding);
                Ok(async_response(200, response.await.unwrap()))
            }
        });
        let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
            .unwrap()
            .with_manual_delivery()
            .unwrap();
        let media = hosted_capture(&mut adapter, &sessions, &scratch, false);
        let ManualReply::Opened(reader) =
            manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
        else {
            panic!("expected photo lease");
        };
        assert!(adapter.take_outbound().is_none());
        pending.recv_timeout(WAIT).unwrap();

        let shutdown = adapter.manual_shutdown().unwrap();
        if polling_in_progress {
            let (entered, polling) = mpsc::channel();
            let (release, resume) = mpsc::channel();
            thread::scope(|scope| {
                let poll = scope.spawn(|| {
                    adapter.step_with_source(
                        &mut StalledPoll {
                            entered,
                            release: resume,
                        },
                        Instant::now,
                        || false,
                    )
                });
                polling.recv_timeout(WAIT).unwrap();
                shutdown.request();
                let exchange = closed.recv_timeout(WAIT);
                release.send(()).unwrap();
                assert_eq!(exchange, Err(mpsc::RecvTimeoutError::Disconnected));
                assert_eq!(poll.join().unwrap(), Step::Stopped);
            });
        } else {
            shutdown.request();
            assert_eq!(
                closed.recv_timeout(WAIT),
                Err(mpsc::RecvTimeoutError::Disconnected)
            );
            let mut source = Poller::default();
            assert_eq!(source.step(&mut adapter), Step::Stopped);
            assert!(source.offsets.is_empty());
        }
        assert!(late.send(RECEIPT).is_err());
        assert!(adapter.take_outbound().is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        assert!(reader.is_cancelled());
        eventually(|| reader.released().then_some(()));
        assert!(matches!(
            manual_call(&transport, ALICE, ManualCommand::Open(media.handle)),
            Err(ManualError::StaleHandle)
        ));
        let fresh = submit_snapshot(&transport, &sessions, &scratch, &windows, 1);
        assert_ne!(fresh.handle, media.handle);
        assert!(Instant::now() < media.expires_at);
        service.shutdown().unwrap();
    }

    #[test]
    fn hosted_manual_denies_unverified_and_mismatched_updates_before_effects() {
        let fixture = Fixture::new();
        let recorder = TestRecorder::default();
        let effects = recorder.effects.clone();
        let (service, transport, sessions, builds) =
            launch_manual_with_recorder(fixture.settings(), None, None, recorder, PHOTO);
        let (client, calls) = mock_send(|_| async { panic!("unexpected send") });
        let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
            .unwrap()
            .with_manual_delivery()
            .unwrap();
        let mismatched = ControlOrigin {
            actor: ALICE.actor,
            route: BOB.route,
        };
        let unknown = ControlOrigin {
            actor: Some(crate::orchestrator::ActorId(999)),
            route: ALICE.route,
        };
        let mut id = 0;
        for origin in [
            unknown,
            mismatched,
            ControlOrigin {
                actor: None,
                route: ALICE.route,
            },
        ] {
            for action in ["snapshot", "clip"] {
                for callback in [false, true] {
                    id += 1;
                    assert_eq!(
                        Poller::batch([update(id, origin, action, callback)]).step(&mut adapter),
                        Step::Ready
                    );
                }
            }
        }
        assert_eq!(adapter.offset(), id + 1);
        assert!(adapter.take_acknowledgement().is_none());
        assert!(adapter.take_outbound().is_none());
        assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
        service.shutdown().unwrap();
        assert_eq!(effects.count("open"), 0);
        assert!(sessions.try_recv().is_err());
        assert!(builds.try_recv().is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn hosted_manual_stall_stops_on_verification_loss_expiry_disarm_or_shutdown() {
        use crate::telegram::ManualDeliveryEvent;

        enum Stop {
            Withdraw,
            Expire,
            Disarm,
            Shutdown,
        }

        // More than two upload chunks so a body held unread applies producer
        // backpressure. The separate FFmpeg cases verify playable payloads.
        let clip = [b'v'; 256 * 1024];
        for stop in [Stop::Withdraw, Stop::Expire, Stop::Disarm, Stop::Shutdown] {
            let fixture = Fixture::new();
            let scratch = manual_scratch(&fixture);
            let seconds = if matches!(stop, Stop::Expire) { 2 } else { 30 };
            let (service, transport, sessions, _windows) = launch_manual_with_recorder(
                fixture.settings_with_delivery("2001, 2002", seconds),
                None,
                None,
                TestRecorder::default(),
                &clip,
            );
            let (entered, pending) = mpsc::channel();
            let (closed, stopped) = mpsc::channel::<()>();
            let (late, response) = tokio::sync::oneshot::channel::<&'static str>();
            let exchange = Mutex::new(Some((response, closed)));
            let (mut client, calls) = mock_send(move |request| {
                let (response, closed) = exchange.lock().unwrap().take().unwrap();
                entered.send(()).unwrap();
                async move {
                    // Hold the real multipart body without polling it at all.
                    let _kept = (request, closed);
                    Ok(async_response(200, response.await.unwrap()))
                }
            });
            let (observed, events) = mpsc::channel();
            let (resume, producer_gate) = mpsc::channel();
            let producer_gate = Mutex::new(producer_gate);
            client.manual_delivery_probe = Some(Box::new(move |event| {
                let finishing = matches!(event, ManualDeliveryEvent::ProducerFinishing);
                observed.send(event).unwrap();
                if finishing {
                    producer_gate.lock().unwrap().recv_timeout(WAIT).unwrap();
                }
            }));
            let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
                .unwrap()
                .with_manual_delivery()
                .unwrap();
            let media = hosted_capture(&mut adapter, &sessions, &scratch, true);
            assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
            let ManualReply::Opened(reader) =
                manual_call(&transport, ALICE, ManualCommand::Open(media.handle)).unwrap()
            else {
                panic!("expected clip lease")
            };
            let (previous, previous_reader) = begin_manual(&transport, media);
            assert!(matches!(
                manual_call(
                    &transport,
                    ALICE,
                    ManualCommand::Report(previous, DeliveryOutcome::RetryableFailure)
                ),
                Ok(ManualReply::DeliveryReported(
                    DeliveryOutcome::RetryableFailure
                ))
            ));
            assert!(previous_reader.is_cancelled());
            assert!(adapter.take_outbound().is_none());
            pending.recv_timeout(WAIT).unwrap();
            let ManualDeliveryEvent::Attempt(attempt_reader) = events.recv_timeout(WAIT).unwrap()
            else {
                panic!("expected worker custody");
            };

            let report = ManualCommand::Report(previous, DeliveryOutcome::Delivered);
            assert!(matches!(
                manual_call(&transport, ALICE, report),
                Err(ManualError::StaleAttempt)
            ));
            assert!(!reader.is_cancelled());
            let mut poll = Poller::batch([
                update(2, BOB, "status", false),
                update(3, BOB, "snapshot", true),
                update(4, BOB, "help", false),
            ]);
            assert_eq!(poll.step(&mut adapter), Step::Ready);
            assert_eq!(adapter.take_acknowledgement().unwrap().requester, BOB);
            let mut replies = (0..3)
                .map(|_| {
                    let reply = next_text(&mut adapter);
                    assert_eq!(reply.destination, BOB.route.unwrap());
                    reply.text
                })
                .collect::<Vec<_>>();
            replies.sort_unstable();
            assert!(replies[0].starts_with("Available commands"));
            assert!(replies[1].contains("Desired state: disarmed"));
            assert_eq!(replies[2], "Manual capture is busy. Try again.");
            assert!(sessions.try_recv().is_err());
            assert_eq!(calls.load(Ordering::Relaxed), 1);

            let mut next = 5;
            if matches!(stop, Stop::Disarm) {
                let overflow = next + REQUESTER_CAPACITY as i64;
                let mut poll = Poller::batch((next..=overflow).map(|id| {
                    update(id, BOB, if id == overflow { "clip" } else { "help" }, false)
                }));
                assert_eq!(poll.step(&mut adapter), Step::Backpressure);
                assert_eq!(adapter.offset(), overflow);
                assert_eq!(next_text(&mut adapter).destination, BOB.route.unwrap());
                assert_eq!(poll.step(&mut adapter), Step::Ready);
                assert_eq!(poll.offsets, [next]);
                assert_eq!(adapter.offset(), overflow + 1);
                let mut busy = 0;
                for _ in 0..REQUESTER_CAPACITY {
                    let reply = next_text(&mut adapter);
                    assert_eq!(reply.destination, BOB.route.unwrap());
                    if reply.text == "Manual capture is busy. Try again." {
                        busy += 1;
                    } else {
                        assert!(reply.text.starts_with("Available commands"));
                    }
                }
                assert_eq!(busy, 1);
                assert!(sessions.try_recv().is_err());
                next = overflow + 1;
            }

            match stop {
                Stop::Withdraw => {
                    assert!(adapter.revoke_requester(ALICE));
                    assert!(transport.0.authorize_requester(ALICE).is_err());
                    let notice = transport
                        .0
                        .take_verified_notification(&[ALICE.route.unwrap()])
                        .unwrap();
                    assert_eq!(notice.destination, ALICE.route.unwrap());
                }
                Stop::Expire => {}
                Stop::Disarm => {
                    assert_eq!(
                        Poller::batch([update(next, BOB, "disarm", false)]).step(&mut adapter),
                        Step::Ready
                    );
                    let reply = next_text(&mut adapter);
                    assert_eq!(reply.destination, BOB.route.unwrap());
                    assert!(reply.text.contains("set to disarmed"));
                }
                Stop::Shutdown => transport.0.request_shutdown(),
            }
            assert_eq!(
                stopped.recv_timeout(WAIT),
                Err(mpsc::RecvTimeoutError::Disconnected)
            );
            assert!(late.send(RECEIPT).is_err());
            assert!(matches!(
                events.recv_timeout(WAIT).unwrap(),
                ManualDeliveryEvent::ProducerFinishing
            ));
            // The coordinator can reclaim the file while the worker still
            // owns its attempt reader and waits for the upload thread.
            eventually(|| reader.released().then_some(()));
            assert_released(&reader);
            assert!(matches!(
                events.recv_timeout(Duration::from_millis(100)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            assert!(attempt_reader.upgrade().is_some());
            resume.send(()).unwrap();
            assert!(matches!(
                events.recv_timeout(WAIT).unwrap(),
                ManualDeliveryEvent::JobFinished
            ));
            assert!(attempt_reader.upgrade().is_none());
            assert!(adapter.take_outbound().is_none());
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            if matches!(stop, Stop::Expire | Stop::Disarm) {
                assert!(matches!(
                    manual_call(&transport, ALICE, report),
                    Err(ManualError::StaleAttempt)
                ));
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
    }
}

const ARCHIVE_WAIT: Duration = Duration::from_secs(45);

#[track_caller]
fn wait_for_archive(transport: &Transport, incident: Incident) -> ServiceStatus {
    eventually_within(ARCHIVE_WAIT, || {
        let status = transport.state();
        (status.last_event == Some(incident)).then_some(status)
    })
}

fn archived_fixture_service(
    settings: Settings,
    store: Arc<Mutex<MediaStorage>>,
    detector: TestSource,
) -> Service {
    Service::with_archive_source(settings, store, move |capture, mode, cancelled| {
        assert!(matches!(mode, SourceMode::Surveillance));
        let capture = capture
            .start_synthetic_surveillance(SyntheticInput::default(), Arc::clone(cancelled))?;
        detector.effects.add("archive-open");
        Ok(Box::new(GeneratedSource {
            capture,
            detector: detector.clone(),
        }))
    })
    .unwrap()
}

fn clock_ms() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn archived_file(fixture: &Fixture, part: i64, audio: bool) {
    let path = fixture
        .0
        .join("recordings")
        .join(format!("part-{part}.mp4"));
    let audio_track = std::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "a",
            "-show_entries",
            "stream=codec_name",
            "-of",
            "csv=p=0",
        ])
        .arg(&path)
        .output()
        .unwrap();
    assert!(audio_track.status.success());
    assert_eq!(
        String::from_utf8_lossy(&audio_track.stdout).trim(),
        if audio { "aac" } else { "" }
    );
    let mut ffmpeg = std::process::Command::new("ffmpeg");
    ffmpeg
        .args(["-nostdin", "-v", "error", "-xerror", "-i"])
        .arg(path)
        .args(["-map", "0:v:0"]);
    if audio {
        ffmpeg.args(["-map", "0:a:0"]);
    }
    let decoded = ffmpeg.args(["-f", "null", "-"]).output().unwrap();
    assert!(
        decoded.status.success(),
        "{}",
        String::from_utf8_lossy(&decoded.stderr)
    );
}

#[test]
fn archive_snapshot_pages_sparse_history_and_busy_delivery_queue() {
    use std::io::Write;

    let fixture = Fixture::new();
    let settings = Arc::new(fixture.archive_settings(false));
    let now = clock_ms();
    let mut store = MediaStorage::open(&settings).unwrap();
    let mut publish = |trigger| {
        let part = store.start_incident(trigger).unwrap();
        let media = store.begin_archive(part).unwrap();
        let mut grant = store.grow(media, 1, 4).unwrap();
        grant.output.as_mut().unwrap().write_all(b"full").unwrap();
        drop(grant);
        store
            .publish(media, now, settings.delivery_routes())
            .unwrap();
        (part.incident, media)
    };
    let (older, _) = publish(now - 2);
    let (_, unreadable) = publish(now - 1);
    // Keep an unreadable newest ready row in the same scan as an older
    // readable one, behind more than one page of unready incidents.
    store.mark_snapshot_unreadable(unreadable);
    for _ in 0..70 {
        store.start_incident(now).unwrap();
    }
    let store = Arc::new(Mutex::new(store));
    let db = fixture.connect();
    for index in 0..70 {
        db.execute(
            "INSERT INTO media_jobs(media_key, route, kind) VALUES (?, 2001, 'legacy_spool')",
            [10_000 + index],
        )
        .unwrap();
    }
    let (_, mut publisher) = recording::ports(Arc::clone(&settings), Arc::clone(&store));
    let shutdown = AtomicBool::new(false);
    assert_eq!(publisher.status(&shutdown).pending_deliveries, None);
    assert_eq!(publisher.last_ready_event(&shutdown), None);
    assert_eq!(publisher.status(&shutdown).pending_deliveries, None);
    assert_eq!(publisher.last_ready_event(&shutdown), None);
    assert_eq!(publisher.status(&shutdown).pending_deliveries, Some(74));
    assert_eq!(publisher.last_ready_event(&shutdown), None); // Unreadable newest ready file.
    let incident = publisher.last_ready_event(&shutdown).flatten().unwrap();
    assert_eq!(incident.id, older);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_archive_stabilizes_after_pressure_and_keeps_ready_status_during_io() {
    use crate::storage::{MediaProducer, RecordingLimits, RecordingStart};

    let fixture = Fixture::new();
    let settings = fixture.archive_settings(true);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
    let transport = Transport(service.control());
    assert_eq!(transport.actual(ActualState::Disarmed).last_event, None);
    assert_eq!(effects.count("archive-open"), 0);

    // One existing owner consumes the only local slot. An automatic
    // admission rejected at this boundary cannot allocate an incident.
    let now = clock_ms();
    let occupied = store
        .lock()
        .unwrap()
        .reserve_recording(
            RecordingStart::Incident {
                triggered_at_ms: now,
            },
            RecordingLimits {
                source: 4096,
                output: 4096,
                journal_fragments: 4096,
                journal_terminal: 256,
            },
            now,
        )
        .unwrap();
    let epoch_before = clock_ms();
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    let epoch_after = clock_ms();
    effects.wait("capture-audio");
    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= 2).then_some(())
    });
    assert_eq!(
        fs::read_dir(fixture.0.join("recordings")).unwrap().count(),
        0
    );

    let first_video = detector.state.lock().unwrap().first_video_ns.unwrap();
    let trigger_ns = 600_000_000;
    assert!(
        first_video < trigger_ns,
        "fixture needs video before the trigger"
    );
    detector.trigger(400, 1, 100);
    eventually(|| {
        transport
            .notices()
            .iter()
            .any(|entry| entry.notice == Notice::MediaFailed(MediaFailure::RecordingStart))
            .then_some(())
    });
    assert_eq!(
        store
            .lock()
            .unwrap()
            .storage()
            .recent_incidents()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        fs::read_dir(fixture.0.join("recordings")).unwrap().count(),
        0
    );

    detector.event(
        Source::Camera,
        track(TrackState::Reopening, 1),
        EventKind::Reopening { attempt: 1 },
    );
    transport.wait_state(|state| state.camera == TrackState::Reopening);
    MediaProducer::new(&store)
        .retire_at(occupied.media, clock_ms())
        .unwrap();
    detector.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    detector.gray(800, 1, 100, true);
    detector.gray(1000, 2, 100, false);
    assert_eq!(transport.state().recording, RecordingStatus::Idle);
    detector.gray(1200, 2, 100, true);
    transport.actual(ActualState::Recording);
    let [incident] = store
        .lock()
        .unwrap()
        .storage()
        .recent_incidents()
        .unwrap()
        .try_into()
        .unwrap();
    assert!((epoch_before + 600..=epoch_after + 600).contains(&incident.triggered_at_ms));
    assert_eq!(transport.state().last_event, None);

    // Make coverage through the intended cut available before advancing the
    // controlled detector clock. Capture and archive I/O run at real speed.
    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= 3 && effects.count("capture-audio") >= 42).then_some(())
    });

    let (entered_mux, mux_waiting) = mpsc::channel();
    let (allow_mux, resume_mux) = mpsc::channel();
    let mut owner = store.lock().unwrap();
    owner.stall_next_mux(move || {
        entered_mux.send(()).unwrap();
        resume_mux.recv_timeout(WAIT).unwrap();
    });
    // The dark-to-bright change at 1.6 s breaks the first quiet interval.
    detector.gray(1400, 2, 100, true);
    detector.gray(1600, 2, 170, true);
    for at in [1800, 2200, 2400] {
        detector.gray(at, 2, 170, true);
        assert_eq!(transport.state().recording, RecordingStatus::Active);
    }
    detector.gray(2600, 2, 170, true);
    transport.wait_state(|status| status.recording == RecordingStatus::Sealing);
    assert_eq!(transport.state().last_event, None);
    drop(owner);

    if let Err(error) = mux_waiting.recv_timeout(ARCHIVE_WAIT) {
        let db = fixture.connect();
        let media = db.prepare("SELECT phase, replay_source_bytes, replay_journal_bytes, handoff_failed, handoff_pending, seal_bytes, handoff_closed_ms FROM media").unwrap()
            .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<i64>>(2)?, row.get::<_, i64>(3)?, row.get::<_, i64>(4)?, row.get::<_, i64>(5)?, row.get::<_, Option<i64>>(6)?))).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        panic!(
            "mux did not start ({error}) with status {:?}, media {media:?}, and notices {:?}",
            transport.state(),
            transport.notices()
        );
    }
    assert_eq!(transport.actual(ActualState::Armed).last_event, None);
    assert_eq!(
        store.lock().unwrap().storage().recent_incidents().unwrap(),
        [incident]
    );
    allow_mux.send(()).unwrap();
    let ready = wait_for_archive(&transport, incident);
    assert_eq!(ready.publication.pending_deliveries, Some(2));

    let db = fixture.connect();
    let (part, start_ns, end_ns, closed_ms): (i64, i64, i64, i64) = db
        .query_row(
            "SELECT m.part, r.start_ns, r.end_ns, r.closed_ms FROM media m
         JOIN recording_outcomes r ON r.media = m.id WHERE m.phase = 'ready'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert!(start_ns < trigger_ns, "expected pre-roll, got {start_ns}");
    // The journal cut is on the capture clock. The muxer rounds the playable
    // tail to the 90 kHz video clock.
    let video_tick_ns = 1_000_000_000_u64.div_ceil(90_000) as i64;
    let latest_end = 2_600_000_000 + video_tick_ns;
    assert!(
        (1_600_000_001..=latest_end).contains(&end_ns),
        "playable end {end_ns}"
    );
    assert_eq!(closed_ms, incident.triggered_at_ms + 2000);
    let path = fixture
        .0
        .join("recordings")
        .join(format!("part-{part}.mp4"));
    let probe = std::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=start_time",
            "-of",
            "csv=p=0",
        ])
        .arg(&path)
        .output()
        .unwrap();
    assert!(probe.status.success());
    let video_start_seconds: f64 = std::str::from_utf8(&probe.stdout)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(start_ns + ((video_start_seconds * 1_000_000_000.0).round() as i64) < trigger_ns);
    let announced = eventually(|| transport.0.take_event_notification(Some(RouteId(2001))));
    let automatic = announced.event.recording.unwrap();
    assert!(
        automatic.media.is_none(),
        "verified route must get metadata only"
    );
    archived_file(&fixture, part, true);
    let EventReply::Recent(events) =
        events_reply(&transport.0, ALICE, EventCommand::Recent).unwrap()
    else {
        panic!("expected event history")
    };
    assert_eq!(events[0].incident, incident);
    let summary = events[0].recording.unwrap();
    assert_eq!(
        summary.total_duration,
        Duration::from_nanos((end_ns - start_ns) as u64)
    );
    let handle = summary.media.unwrap();
    let automatic_reply = transport
        .0
        .submit_automatic_delivery(Some(RouteId(2001)), DeliveryCommand::Begin(handle))
        .unwrap()
        .wait(WAIT)
        .unwrap();
    assert!(matches!(
        automatic_reply.result,
        Err(EventError::StaleHandle)
    ));

    assert!(matches!(
        events_reply(&transport.0, BOB, EventCommand::Open(handle)),
        Err(EventError::StaleHandle)
    ));
    let crossed = ControlOrigin {
        actor: ALICE.actor,
        route: BOB.route,
    };
    assert!(matches!(
        events_reply(&transport.0, crossed, EventCommand::Recent),
        Err(EventError::Denied(_))
    ));
    let EventReply::Opened(file) =
        events_reply(&transport.0, ALICE, EventCommand::Open(handle)).unwrap()
    else {
        panic!("expected the validated recording")
    };
    let bytes = file.metadata().unwrap().len();
    let saved = path.with_extension("fixture");
    fs::rename(&path, &saved).unwrap();
    File::create(&path).unwrap().set_len(bytes).unwrap();
    assert!(matches!(
        events_reply(&transport.0, ALICE, EventCommand::Open(handle)),
        Err(EventError::Unavailable)
    ));
    fs::remove_file(&path).unwrap();
    fs::rename(&saved, &path).unwrap();
    assert_eq!(file.metadata().unwrap().len(), bytes);

    let route_jobs = || -> Vec<(i64, i64)> {
        db.prepare("SELECT id, route FROM media_jobs ORDER BY id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    };
    let jobs = route_jobs();
    assert_eq!(
        jobs.iter().map(|(_, route)| *route).collect::<Vec<_>>(),
        [2001, 2002]
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM ready_media_jobs", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );

    // An admitted newer event remains in history through the periodic refresh
    // and through a fresh coordinator's initial ready snapshot.
    let now = clock_ms();
    let newer = store
        .lock()
        .unwrap()
        .reserve_recording(
            RecordingStart::Incident {
                triggered_at_ms: now,
            },
            RecordingLimits {
                source: 4096,
                output: 4096,
                journal_fragments: 4096,
                journal_terminal: 256,
            },
            now,
        )
        .unwrap();
    assert_ne!(newer.part.incident, incident.id);
    {
        let _blocked = store.lock().unwrap();
        assert_eq!(transport.state().last_event, Some(incident));
    }
    thread::sleep(STATUS_REFRESH + IDLE_POLL * 2);
    assert_eq!(transport.state().last_event, Some(incident));
    transport.intent(Command::Disarm, DesiredState::Disarmed);
    service.shutdown().unwrap();
    drop(store);

    let settings = fixture.archive_settings(true);
    let reopened = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let restart = archived_fixture_service(settings, Arc::clone(&reopened), detector);
    let transport = Transport(restart.control());
    wait_for_archive(&transport, incident);
    assert_eq!(
        reopened
            .lock()
            .unwrap()
            .storage()
            .recent_incidents()
            .unwrap()[0]
            .id,
        newer.part.incident
    );
    assert_eq!(effects.count("archive-open"), 1);
    assert_eq!(route_jobs(), jobs);
    restart.shutdown().unwrap();
}

fn stage_interrupted_archive(
    fixture: &Fixture,
    settings: Settings,
    store: MediaStorage,
    detector: TestSource,
) -> (Connection, Incident, i64, i64) {
    let store = Arc::new(Mutex::new(store));
    let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
    let effects = &detector.effects;
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(200, 1, 100);
    transport.actual(ActualState::Recording);
    let db = fixture.connect();
    let (media, part) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT id, part FROM media WHERE handoff = 1 AND replay_source_bytes > 0",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .ok()
    });
    let incident = store
        .lock()
        .unwrap()
        .storage()
        .recent_incidents()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    service.shutdown().unwrap();
    drop(store);

    // Reproduce the durable state after a crash before committing the seal.
    // The exact committed prefix and claims remain available to replay.
    assert_eq!(
        db.execute(
            "UPDATE media SET seal_bytes = 0, seal_digest = NULL WHERE id = ? AND phase = 'writing'",
            [media],
        )
        .unwrap(),
        1,
    );
    (db, incident, media, part)
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_archive_recovers_interrupted_video_after_reopen() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let store = MediaStorage::open(&settings).unwrap();
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let (db, incident, media, part) =
        stage_interrupted_archive(&fixture, settings, store, detector.clone());
    Storage::open(&fixture.archive_settings(false))
        .unwrap()
        .commit_intent(DesiredState::Disarmed)
        .unwrap();
    let settings = fixture.archive_settings(false);
    let reopened = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let service = archived_fixture_service(settings, reopened, detector);
    let transport = Transport(service.control());
    wait_for_archive(&transport, incident);
    assert_eq!(effects.count("archive-open"), 1);
    let recovered: (i64, i64, i64) = db
        .query_row(
            "SELECT m.id, m.part, count(j.id) FROM media m JOIN media_jobs j ON j.media = m.id
         WHERE m.phase = 'ready' GROUP BY m.id",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(recovered, (media, part, 2));
    archived_file(&fixture, part, false);
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_archive_runtime_serves_ready_work_during_writer_replay() {
    use crate::{
        service::runtime::{ArchiveRuntime, RuntimeError, StartupCancellation},
        storage::{MediaError, StartupProgress, StoragePreflight},
        telegram::runtime::HostedClient,
        telegram::tests::{
            async_response, lookup_client, request_bytes, use_storage_policy, with_mock_send,
        },
    };
    use std::{io::Write, os::unix::fs::DirBuilderExt};

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Outcome {
        Armed,
        Disarmed,
        Cancelled,
        Fatal,
    }

    for outcome in [
        Outcome::Armed,
        Outcome::Disarmed,
        Outcome::Cancelled,
        Outcome::Fatal,
    ] {
        let fixture = Fixture::new();
        let settings = || fixture.archive_settings_with_routes(false, "2001");
        fs::DirBuilder::new()
            .mode(0o700)
            .create(&settings().storage().scratch_path)
            .unwrap();
        let mut store = MediaStorage::open(&settings()).unwrap();
        let now = clock_ms();
        let preview_path = fixture.0.join("preview.mp4");
        let preview_status = std::process::Command::new("ffmpeg")
            .args([
                "-nostdin",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=160x90:rate=15",
                "-t",
                "1.2",
                "-threads",
                "1",
                "-c:v",
                "libx264",
                "-g",
                "15",
                "-bf",
                "0",
                "-movie_timescale",
                "1000000",
            ])
            .arg(&preview_path)
            .status()
            .unwrap();
        assert!(preview_status.success());
        let bytes = fs::read(preview_path).unwrap();
        let ready = store.start_incident(now).unwrap();
        let preview = store.begin_preview(ready.incident).unwrap();
        store
            .grow(preview, bytes.len() as u64, 0)
            .unwrap()
            .source
            .write_all(&bytes)
            .unwrap();
        store.publish(preview, now, &[]).unwrap();

        let effects = Effects::default();
        let detector = TestSource::new(effects.clone(), None);
        let (db, _, media, part) = stage_interrupted_archive(&fixture, settings(), store, detector);

        // Make writer classification page again after the first real handoff
        // in the fatal case. The live scheduler must leave these rows alone.
        let writer_index: String = db
            .query_row(
                "SELECT sql FROM sqlite_schema WHERE name = 'media_writers'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        if outcome == Outcome::Fatal {
            for _ in 0..32 {
                db.execute("INSERT INTO media(phase) VALUES ('writing')", [])
                    .unwrap();
            }
        }
        let prepare =
            || MediaStorage::prepare(&settings(), StoragePreflight::check(&settings()).unwrap());
        let mut replay = prepare().unwrap().startup_replay();
        let (replay_probe, replay_exited) = mpsc::channel();
        replay.exit_probe = Some(replay_probe);
        let (source_entered, source_wait) = mpsc::channel();
        let (release_source, source_gate) = mpsc::channel();
        let (entered, wait) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        let owner = replay.shared_storage();
        let admission = owner.lock().unwrap().startup_admission().unwrap();
        owner.lock().unwrap().stall_next_mux(move || {
            entered.send(()).unwrap();
            let _ = stalled.recv_timeout(ARCHIVE_WAIT);
        });
        drop(owner);

        let startup = StartupCancellation::default();
        startup.claim().unwrap();
        let hosted = HostedClient::default();
        let runtime: ArchiveRuntime = ArchiveRuntime::start_replay(
            settings(),
            replay,
            startup,
            hosted.clone(),
            {
                let effects = effects.clone();
                move |capture, mode, cancelled| {
                    let source = match mode {
                        SourceMode::Surveillance => {
                            effects.add("replay-open");
                            capture.start_synthetic_surveillance(
                                SyntheticInput::default(),
                                Arc::clone(cancelled),
                            )
                        }
                        SourceMode::Snapshot => {
                            effects.add("manual-open");
                            capture.start_synthetic_manual(SyntheticInput::default(), false)
                        }
                        SourceMode::Clip => {
                            source_entered.send(()).unwrap();
                            let _ = source_gate.recv_timeout(ARCHIVE_WAIT);
                            return Err(CaptureError::Cancelled);
                        }
                    }?;
                    Ok(Box::new(source))
                }
            },
            {
                let settings = settings();
                move |_, _, store| {
                    let mut client = lookup_client(&settings);
                    use_storage_policy(&mut client, store);
                    let (client, _) = with_mock_send(client, |request| async move {
                        assert!(
                            request.url().path().ends_with("/sendVideo")
                                || request.url().path().ends_with("/sendMessage")
                        );
                        assert!(!request_bytes(request).await?.is_empty());
                        Ok(async_response(
                            200,
                            r#"{"ok":true,"result":{"message_id":62,"chat":{"id":2001}}}"#,
                        ))
                    });
                    Ok(hosted.bind(client, store))
                }
            },
        )
        .unwrap();
        // Release both blocked workers if an assertion fails before joining.
        let (release, release_source) = (release, release_source);
        wait.recv_timeout(ARCHIVE_WAIT).unwrap();
        let control = runtime.control();
        let transport = Transport(control.clone());
        let status = transport.state();
        assert_eq!(status.lifecycle.desired, DesiredState::Armed);
        assert_eq!(status.camera, TrackState::Stopped);
        assert_eq!(effects.count("replay-open"), 0);

        let client = eventually(|| runtime.hosted_client());
        assert!(Arc::ptr_eq(&client, &runtime.hosted_client().unwrap()));
        let _manual_adapter =
            crate::telegram::service::Adapter::new(control.clone(), client, 0, None)
                .unwrap()
                .with_manual_delivery()
                .unwrap();
        let confirmed = eventually_within(ARCHIVE_WAIT, || {
            db.query_row(
                "SELECT id, confirmed FROM media_jobs WHERE kind = 'preview' AND route = 2001",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?)),
            )
            .ok()
            .and_then(|(id, confirmed)| confirmed.then_some(id))
        });
        let capture = manual_ticket(
            &transport,
            ALICE,
            ManualCommand::Capture(ManualKind::Snapshot),
        );
        let reply = capture.wait(ARCHIVE_WAIT).unwrap();
        let Ok(ManualReply::Captured(manual)) = reply.result else {
            panic!("authorized manual capture did not complete");
        };
        let Ok(ManualReply::Delivery {
            attempt, reader, ..
        }) = manual_call(
            &transport,
            ALICE,
            ManualCommand::BeginDelivery(manual.handle),
        )
        else {
            panic!("manual media could not be attached");
        };
        assert_eq!(effects.count("manual-open"), 1);
        assert_eq!(transport.state().camera, TrackState::Stopped);
        drop(reader);
        assert!(matches!(
            manual_call(
                &transport,
                ALICE,
                ManualCommand::Report(attempt, DeliveryOutcome::Delivered)
            ),
            Ok(ManualReply::DeliveryReported(DeliveryOutcome::Delivered))
        ));
        assert_eq!(
            db.query_row("SELECT phase FROM media WHERE id = ?", [media], |row| {
                row.get::<_, String>(0)
            })
            .unwrap(),
            "writing"
        );
        assert_eq!(prepare().err(), Some(MediaError::State(StorageError::Busy)));

        let stopping = matches!(outcome, Outcome::Cancelled | Outcome::Fatal);
        let pending_clip = stopping.then(|| {
            let ticket = manual_ticket(&transport, ALICE, ManualCommand::Capture(ManualKind::Clip));
            source_wait.recv_timeout(WAIT).unwrap();
            ticket
        });

        if outcome == Outcome::Disarmed {
            transport.intent(Command::Disarm, DesiredState::Disarmed);
        }
        if outcome == Outcome::Cancelled {
            control.request_shutdown();
        }
        if outcome == Outcome::Fatal {
            db.execute("DROP INDEX media_writers", []).unwrap();
        }
        if outcome == Outcome::Cancelled {
            assert!(runtime.hosted_client().is_none());
            assert_eq!(prepare().err(), Some(MediaError::State(StorageError::Busy)));
        }
        release.send(()).unwrap();
        if stopping {
            assert_eq!(
                replay_exited.recv_timeout(ARCHIVE_WAIT),
                Err(RecvTimeoutError::Disconnected),
            );
            assert_eq!(prepare().err(), Some(MediaError::State(StorageError::Busy)));
            release_source.send(()).unwrap();
        }
        drop(pending_clip);

        let original = || {
            db.query_row(
                "SELECT m.phase, j.id
                 FROM media m JOIN media_jobs j ON j.media = m.id
                 WHERE m.id = ? AND j.kind = 'archive' AND j.route = 2001",
                [media],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
            )
            .ok()
            .and_then(|(phase, job)| (phase == "ready").then_some(job))
        };
        let original_job = match outcome {
            Outcome::Armed | Outcome::Disarmed => {
                let job = eventually_within(ARCHIVE_WAIT, original);
                eventually(|| admission.complete().then_some(()));
                if outcome == Outcome::Armed {
                    effects.wait("replay-open");
                    assert_eq!(effects.count("replay-open"), 1);
                } else {
                    assert_eq!(transport.state().lifecycle.desired, DesiredState::Disarmed);
                    assert_eq!(effects.count("replay-open"), 0);
                }
                Some(job)
            }
            Outcome::Cancelled | Outcome::Fatal => None,
        };
        let finish = thread::spawn(move || {
            if outcome == Outcome::Fatal {
                runtime.join()
            } else {
                runtime.shutdown()
            }
        });
        eventually_within(ARCHIVE_WAIT, || finish.is_finished().then_some(()));
        let result = finish.join().unwrap();
        if outcome == Outcome::Fatal {
            assert!(matches!(result, Err(RuntimeError::Replay(_))));
            db.execute(&writer_index, []).unwrap();
        } else {
            result.unwrap();
        }
        if outcome != Outcome::Armed {
            assert_eq!(effects.count("replay-open"), 0);
        }

        let original_job = original_job.or_else(original);
        let mut replay = prepare().unwrap().startup_replay();
        while replay.progress() != StartupProgress::Complete {
            replay.advance_durable(|| false).unwrap();
        }
        let recovered = original().expect("replay must install the original under its existing ID");
        if let Some(job) = original_job {
            assert_eq!(recovered, job);
        }
        let count = db
            .query_row(
                "SELECT count(*) FROM media_jobs WHERE media_key = ? AND kind = 'archive'",
                [media],
                |row| row.get::<_, u32>(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        let settled = db
            .query_row(
                "SELECT confirmed FROM media_jobs WHERE id = ?",
                [confirmed],
                |row| row.get::<_, bool>(0),
            )
            .unwrap();
        assert!(settled);
        archived_file(&fixture, part, false);
    }
}
