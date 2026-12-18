mod live_delivery;
mod runtime;
use std::{
    fs,
    path::{Path, PathBuf},
};

use rusqlite::Connection;

use super::*;
use crate::camera::{
    CameraNoticeQueue, CaptureEvent, CaptureSession, GraySample, MediaObservation, SyntheticInput,
    TrackStatus, VideoEncoder,
};
use crate::storage::EventPart;

const WAIT: Duration = Duration::from_secs(3);
thread_local! {
    pub(super) static COORDINATOR_START_GATE: std::cell::Cell<Option<Receiver<()>>> = const {
        std::cell::Cell::new(None)
    };
}

const ALICE: ControlOrigin = ControlOrigin {
    actor: Some(crate::orchestrator::ActorId(1001)),
    route: Some(RouteId(2001)),
};
const BOB: ControlOrigin = ControlOrigin {
    actor: Some(crate::orchestrator::ActorId(1002)),
    route: Some(RouteId(2002)),
};

pub(super) struct Fixture(PathBuf);

impl Fixture {
    pub(super) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        loop {
            let root = target.join(format!(
                "service-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
            ));
            match fs::create_dir(&root) {
                Ok(()) => return Self(root),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create service fixture: {error}"),
            }
        }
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
        self.archive_settings_with_routes_and_bounds(audio, routes, 12, 1)
    }

    pub(super) fn archive_settings_with_bounds(
        &self,
        audio: bool,
        cap: u32,
        slots: u32,
    ) -> Settings {
        self.archive_settings_with_routes_and_bounds(audio, "2001, 2002", cap, slots)
    }

    fn archive_settings_with_routes_and_bounds(
        &self,
        audio: bool,
        routes: &str,
        cap: u32,
        slots: u32,
    ) -> Settings {
        let settings =
            Settings::parse(&self.archive_settings_text(audio, routes, cap, slots)).unwrap();
        assert_eq!(
            (settings.camera().input_fps, settings.camera().output_fps),
            (15, 10)
        );
        settings
    }

    fn archive_settings_text(&self, audio: bool, routes: &str, cap: u32, slots: u32) -> String {
        self.settings_text(routes, 120)
            .replace(
                "min_archive_free_bytes = 10000000000",
                "min_archive_free_bytes = 1",
            )
            .replace(
                "max_recording_seconds = 3600",
                &format!("max_recording_seconds = {cap}"),
            )
            .replace("pending_parts = 1", &format!("pending_parts = {slots}"))
            .replace("quiet_seconds = 10", "quiet_seconds = 1")
            .replace("width = 1920", "width = 320")
            .replace("height = 1080", "height = 180")
            .replace("input_fps = 30", "input_fps = 15")
            .replace("output_fps = 30", "output_fps = 10")
            .replace("bitrate_kbps = 2000", "bitrate_kbps = 400")
            .replace(
                "enabled = true",
                if audio {
                    "enabled = true"
                } else {
                    "enabled = false"
                },
            )
    }

    pub(super) fn connect(&self) -> Connection {
        let db = Connection::open(self.0.join("state/surveillance.db")).unwrap();
        db.busy_timeout(WAIT).unwrap();
        db
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[track_caller]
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
    // Existing recorder fixtures script an already calibrated detector timeline.
    qualified_video_fixture: bool,
    events: VecDeque<CaptureEvent>,
    camera_notices: CameraNoticeQueue,
    units: usize,
    manual_units: VecDeque<MediaLease>,
    empty_unit_gate: Option<Receiver<()>>,
    first_video_ns: Option<i64>,
    latest_video_end_ns: Option<i64>,
    captured_aac: Option<Vec<(i64, String)>>,
    omit_second_video: bool,
    omitted_video: Option<std::ops::Range<i64>>,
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
                qualified_video_fixture: true,
                events: VecDeque::new(),
                camera_notices: CameraNoticeQueue::default(),
                units: 0,
                manual_units: VecDeque::new(),
                empty_unit_gate: None,
                first_video_ns: None,
                latest_video_end_ns: None,
                captured_aac: None,
                omit_second_video: false,
                omitted_video: None,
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
        let event = CaptureEvent {
            source,
            generation: track.generation,
            at,
            kind,
            occurrences: 1,
            accompanies_camera_loss: false,
        };
        state.events.push_back(event);
        state.camera_notices.observe(event, false);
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

    fn observe_media(&self, limit: usize) -> MediaObservation {
        let mut state = self.state.lock().unwrap();
        let camera_state = state.tracks.camera.state;
        let elapsed = state.time;
        let SourceState {
            events,
            camera_notices,
            ..
        } = &mut *state;
        camera_notices.drain(events, limit, camera_state, elapsed)
    }

    fn take_gray(&self) -> Option<GraySample> {
        self.state.lock().unwrap().gray.take()
    }

    fn uses_qualified_video_fixture(&self) -> bool {
        self.state.lock().unwrap().qualified_video_fixture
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
    observed_times: Option<mpsc::Sender<i64>>,
    writes: VecDeque<Result<RecorderInput, RecordingWriteError>>,
    active: bool,
    // Model a blocking call that consumes the worker thread's park token.
    takes_park_token: bool,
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
        if self.takes_park_token {
            thread::park_timeout(Duration::ZERO);
        }
        if let Some(times) = &self.observed_times {
            times.send(unit.info().timing.presentation_ns).unwrap();
        }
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
        if self.takes_park_token {
            thread::park_timeout(Duration::ZERO);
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
        EventKind::Started,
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
                .filter(|entry| entry.notice == Notice::Pressure(Pressure::RecorderHandoff)),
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
fn recorder_worker_drains_media_queued_during_a_blocking_call_without_its_tick() {
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("expected acquisition");
    };
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(id)) = core.start_recording() else {
        panic!("expected recording");
    };
    let effects = Effects::default();
    let (times, observed) = mpsc::channel();
    let finish = Arc::new(AtomicBool::new(false));
    let recorder = TestRecorder {
        effects: effects.clone(),
        observed_times: Some(times),
        finish_start: Some(Arc::clone(&finish)),
        takes_park_token: true,
        ..TestRecorder::default()
    };
    let (worker, port) = workers::worker_with_capacity(2, 3);
    // More than two bounded batches, queued with one wakeup during the start.
    let leases = 2 * MEDIA_BATCH + 1;
    let (units, ingress) = mpsc::sync_channel(leases);
    // The tick never elapses during the test, so only wakeups make progress.
    let tick = Duration::from_secs(3600);
    let shutdown = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(workers::Wake::default());
    // Stops the worker on success or failure without the notification under
    // test: it disconnects commands, releases the start gate, sets shutdown
    // and interrupts the wait, then allows the fixture deadline for exit.
    struct Running {
        worker: Option<Worker<RecordOperation, RecordReport>>,
        thread: Option<thread::JoinHandle<()>>,
        wake: Arc<workers::Wake>,
        gates: [Arc<AtomicBool>; 2],
    }
    impl Running {
        fn worker(&self) -> &Worker<RecordOperation, RecordReport> {
            self.worker.as_ref().unwrap()
        }

        fn stop(&mut self) -> bool {
            self.worker.take();
            self.gates
                .iter()
                .for_each(|gate| gate.store(true, Ordering::Release));
            self.wake.interrupt();
            let Some(thread) = self.thread.take() else {
                return true;
            };
            let deadline = Instant::now() + WAIT;
            while !thread.is_finished() && Instant::now() < deadline {
                thread::sleep(POLL);
            }
            thread.is_finished() && thread.join().is_ok()
        }
    }
    impl Drop for Running {
        fn drop(&mut self) {
            if !self.stop() {
                eprintln!("recorder worker outlived the fixture deadline");
            }
        }
    }
    let recording = {
        let (shutdown, wake) = (Arc::clone(&shutdown), Arc::clone(&wake));
        thread::spawn(move || {
            workers::record_with_tick(port, ingress, recorder, &shutdown, &wake, tick);
        })
    };
    let mut worker = worker;
    worker.wake_on_send(Arc::clone(&wake));
    let mut running = Running {
        worker: Some(worker),
        thread: Some(recording),
        wake: Arc::clone(&wake),
        gates: [Arc::clone(&shutdown), Arc::clone(&finish)],
    };
    let attempt = RecordingAttempt {
        id,
        trigger: Trigger {
            at: Duration::ZERO,
            generation: 1,
        },
        retry: false,
        parent: None,
    };
    // Each send and media wake reaches a worker that is already waiting with
    // no wakeup pending, so an earlier signal cannot stand in for it.
    eventually(|| wake.idle().then_some(()));
    running.worker().send(RecordOperation::Start(
        attempt,
        Arc::new(AtomicBool::new(false)),
    ));
    // The start consumed the command wakeup. Queue media and wake while it is
    // blocked; it then consumes the thread's park token before returning.
    effects.wait("record");
    let expected = (0..leases)
        .map(|index| Duration::from_millis(index as u64))
        .collect::<Vec<_>>();
    for &at in &expected {
        units
            .try_send((session, MediaLease::history_fixture(at)))
            .unwrap();
    }
    running.worker().wake();
    finish.store(true, Ordering::Release);
    let mut reports = Vec::new();
    let mut seen = Vec::new();
    eventually(|| {
        reports.extend(running.worker().receive());
        seen.extend(observed.try_iter());
        (seen.len() == leases && reports.len() == 2).then_some(())
    });
    assert!(matches!(
        reports[..],
        [
            RecordReport::Started(started, EffectOutcome::Succeeded),
            RecordReport::WriteConfirmed(written),
        ] if started == attempt && written == id
    ));
    let expected = expected
        .iter()
        .map(|at| i64::try_from(at.as_nanos()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(seen, expected);

    eventually(|| wake.idle().then_some(()));
    running.worker().send(RecordOperation::Release(session));
    assert!(matches!(
        eventually(|| running.worker().receive()),
        RecordReport::Released(released) if released == session
    ));
    assert_eq!(effects.count("release"), 1);
    assert!(
        running.stop(),
        "recorder worker exceeded the fixture deadline"
    );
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
fn rejected_first_start_requires_fresh_motion_after_camera_reopen() {
    for reject_after_reopen in [false, true] {
        check_rejected_first_start_after_reopen(reject_after_reopen);
    }
}

fn check_rejected_first_start_after_reopen(reject_after_reopen: bool) {
    let fixture = Fixture::new();
    let capacity = Arc::new(AtomicBool::new(false));
    let finish_start = Arc::new(AtomicBool::new(!reject_after_reopen));
    let starts = Arc::new(Mutex::new(Vec::new()));
    let effects = Effects::default();
    let (service, transport, sessions) = launch(
        &fixture,
        TestRecorder {
            capacity: Some(Arc::clone(&capacity)),
            finish_start: Some(Arc::clone(&finish_start)),
            starts: Arc::clone(&starts),
            effects: effects.clone(),
            ..TestRecorder::default()
        },
        TestPublication::default(),
        None,
    );
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.state.lock().unwrap().qualified_video_fixture = false;
    for time in (0..=1400).step_by(200) {
        source.gray(time, 1, 0, true);
        assert_eq!(transport.state().recording, RecordingStatus::Idle);
    }
    source.trigger(1600, 1, 100);
    effects.wait("record");
    if !reject_after_reopen {
        transport.actual(ActualState::Armed);
    }

    source.event(
        Source::Camera,
        track(TrackState::Reopening, 1),
        EventKind::Reopening { attempt: 1 },
    );
    transport.wait_state(|state| state.camera == TrackState::Reopening);
    if !reject_after_reopen {
        capacity.store(true, Ordering::Release);
        effects.wait("capacity-ready");
    }
    source.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    source.gray(2000, 2, 100, true);
    if reject_after_reopen {
        assert_eq!(transport.state().recording, RecordingStatus::Starting);
        finish_start.store(true, Ordering::Release);
        transport.actual(ActualState::Armed);
        capacity.store(true, Ordering::Release);
    }
    assert_eq!(transport.state().recording, RecordingStatus::Idle);
    for time in (2200..=3400).step_by(200) {
        source.gray(time, 2, 100, true);
        assert_eq!(transport.state().recording, RecordingStatus::Idle);
    }
    source.gray(3600, 2, 200, true);
    assert_eq!(transport.state().recording, RecordingStatus::Idle);
    source.gray(3800, 2, 200, true);
    transport.actual(ActualState::Recording);
    let [(first, first_at), (second, second_at)] =
        starts.lock().unwrap().as_slice().try_into().unwrap();
    assert_eq!(first.session(), second.session());
    assert_ne!(first, second);
    assert_eq!(first_at, Duration::from_millis(1800));
    assert_eq!(second_at, Duration::from_millis(3800));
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
fn video_qualification_fences_transients_and_pending_confirmation_across_reopen() {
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
    source.state.lock().unwrap().qualified_video_fixture = false;

    source.gray(1000, 1, 0, false);
    transport.actual(ActualState::Initializing);
    for (generation, first) in [(1, 1600), (2, 3400)] {
        if generation == 2 {
            source.event(
                Source::Camera,
                track(TrackState::Running, generation),
                EventKind::Recovered,
            );
        }
        source.gray(first, generation, 4, true);
        transport.actual(ActualState::Armed);
        if generation == 2 {
            source.gray(first + 100, generation - 1, 200, true);
            assert_eq!(transport.state().recording, RecordingStatus::Idle);
        }
        source.gray(first + 200, generation, 78, true);
        {
            let mut state = source.state.lock().unwrap();
            let timestamp = Duration::from_millis(first + 400);
            state.time = timestamp;
            state.gray = Some(GraySample {
                generation,
                timestamp,
                width: 320,
                height: 180,
                pixels: (0..320 * 180)
                    .map(|pixel| {
                        if (pixel / 16 + pixel / (320 * 16)) % 2 == 0 {
                            180
                        } else {
                            35
                        }
                    })
                    .collect(),
            });
        }
        eventually(|| source.state.lock().unwrap().gray.is_none().then_some(()));
        for offset in [600, 800, 1000, 1200, 1400] {
            source.gray(first + offset, generation, 120, true);
            assert_eq!(transport.state().recording, RecordingStatus::Idle);
        }
        // Leave confirmation pending on generation one to exercise the fence.
        source.gray(first + 1600, generation, 200, true);
        assert_eq!(transport.state().recording, RecordingStatus::Idle);
    }
    source.gray(5200, 2, 200, true);
    transport.actual(ActualState::Recording);

    source.event(
        Source::Camera,
        track(TrackState::Reopening, 2),
        EventKind::Lost(SourceFailure::Unavailable),
    );
    transport.wait_state(|status| status.camera == TrackState::Reopening);
    source.event(
        Source::Camera,
        track(TrackState::Running, 3),
        EventKind::Recovered,
    );
    source.gray(5400, 3, 0, true);
    source.gray(5600, 3, 78, true);
    transport.actual(ActualState::Recording);
    assert_eq!(effects.count("record"), 1);
    service.shutdown().unwrap();
}

#[test]
fn manual_snapshot_completes_during_video_qualification() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let (service, transport, sessions, windows) = launch_manual(fixture.settings(), None, None);
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.state.lock().unwrap().qualified_video_fixture = false;
    source.gray(200, 1, 0, true);
    transport.actual(ActualState::Armed);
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
    assert_eq!(windows.recv_timeout(WAIT).unwrap(), (3, 1));
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    assert_eq!(transport.state().recording, RecordingStatus::Idle);
    assert_eq!(source.effects.count("open"), 1);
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

#[test]
fn coordinator_confirms_a_gated_retry_only_while_it_remains_eligible() {
    for superseded in [false, true] {
        thread::scope(|scope| {
            with_test_coordinator(scope, |coordinator, source, recorder_port, _, _| {
                for at in [200, 400] {
                    source.queue_gray(at, 1, 100, true);
                    coordinator.poll_media();
                }
                let Ok(RecordOperation::Start(attempt, _)) = recorder_port.commands.try_recv()
                else {
                    panic!("expected start");
                };
                let retry = RecordingAttempt {
                    retry: true,
                    ..attempt
                };
                let start = coordinator.recording_start.as_mut().unwrap();
                start.attempt = retry;
                start.superseded = superseded;
                let report = RecordReport::ConfirmRequested(retry);
                assert!(recorder_port.reports.try_send(report).is_ok());
                coordinator.poll_workers();
                let command = recorder_port.commands.try_recv();
                if superseded {
                    assert!(matches!(command, Ok(RecordOperation::Discard(a)) if a == retry));
                    return;
                }
                assert!(matches!(command, Ok(RecordOperation::Confirm(a)) if a == retry));
                // Success follows durable readiness. Accepting it confirms the
                // retry again, which transfers its preview tail for good.
                let report = RecordReport::Started(retry, EffectOutcome::Succeeded);
                assert!(recorder_port.reports.try_send(report).is_ok());
                coordinator.poll_workers();
                assert!(matches!(
                    recorder_port.commands.try_recv(),
                    Ok(RecordOperation::Confirm(a)) if a == retry
                ));
                assert_eq!(coordinator.recording, RecordingStatus::Active);
            });
        });
    }
}

fn with_test_coordinator<'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    test: impl FnOnce(
        &mut Coordinator<'_>,
        TestSource,
        workers::Port<RecordOperation, RecordReport>,
        workers::Port<SourceOperation, SourceReport>,
        SessionId,
    ),
) {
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
        admission: None,
        archive: None,
        media: None,
        retry: None,
        retry_rollover_stop: None,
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
    source.queue_gray(0, 1, 0, true);
    coordinator.poll_media();
    assert_eq!(coordinator.core.status().actual, ActualState::Armed);
    test(
        &mut coordinator,
        source,
        recorder_port,
        source_port,
        session,
    );
}

fn check_recording_restart<'scope>(scope: &'scope thread::Scope<'scope, '_>, fail_start: bool) {
    for camera_lost in [false, true] {
        with_test_coordinator(
            scope,
            |coordinator, source, recorder_port, source_port, session| {
                let observe = |coordinator: &mut Coordinator<'_>, at, brightness| {
                    source.queue_gray(at, 1, brightness, true);
                    coordinator.poll_media();
                };
                observe(coordinator, 200, 100);
                observe(coordinator, 400, 100);
                let RecordOperation::Start(attempt, cancelled) =
                    recorder_port.commands.try_recv().unwrap()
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
                    observe(coordinator, 400 + seconds * 1000, 100);
                }
                if !fail_start {
                    assert!(matches!(
                        recorder_port.commands.try_recv(),
                        Ok(RecordOperation::Finalize { id, .. }) if id == recording
                    ));
                }
                observe(coordinator, 11600, 0);
                observe(coordinator, 11800, 0);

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
            },
        );
    }
}

fn queue_camera_transition(
    source: &TestSource,
    generation: u64,
    at_ms: u64,
    kind: EventKind,
    decoder_rejected: bool,
) {
    let mut state = source.state.lock().unwrap();
    let track_state = match kind {
        EventKind::Lost(_) | EventKind::EncoderFallback(_) => TrackState::Reopening,
        EventKind::Recovered => TrackState::Running,
        EventKind::RetryExhausted => TrackState::Exhausted,
        _ => unreachable!(),
    };
    state.tracks.camera = track(track_state, generation);
    let at = Duration::from_millis(at_ms);
    state.time = state.time.max(at);
    let event = CaptureEvent {
        source: Source::Camera,
        generation,
        at,
        kind,
        occurrences: 1,
        accompanies_camera_loss: false,
    };
    event.enqueue(&mut state.events);
    state.camera_notices.observe(event, decoder_rejected);
}

fn camera_notices(coordinator: &Coordinator<'_>) -> Vec<(Notice, u64)> {
    std::iter::from_fn(|| {
        coordinator
            .signals
            .take_notification(Some(&[RouteId(2001)]))
    })
    .map(|(entry, _)| (entry.value.notice, entry.value.occurrences))
    .collect()
}

const EXIT: EventKind = EventKind::Lost(SourceFailure::ProcessExit);
const CAMERA_PAIR: [(Notice, u64); 2] = [
    (CAMERA_PROCESS_EXIT, 1),
    (Notice::TrackRecovered(Source::Camera), 1),
];

#[test]
fn idle_camera_notice_uses_first_loss_and_recovery_timestamps() {
    thread::scope(|scope| {
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            queue_camera_transition(&source, 1, 100, EXIT, false);
            queue_camera_transition(&source, 2, 200, EXIT, false);
            queue_camera_transition(&source, 3, 3099, EventKind::Recovered, false);
            source.state.lock().unwrap().time = Duration::from_secs(8);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());

            queue_camera_transition(&source, 3, 8100, EXIT, false);
            queue_camera_transition(&source, 4, 10100, EXIT, false);
            queue_camera_transition(&source, 5, 11100, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR);

            queue_camera_transition(&source, 5, 12000, EXIT, false);
            queue_camera_transition(&source, 6, 14999, EXIT, false);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
            source.state.lock().unwrap().time = Duration::from_secs(15);
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR[..1]);
            queue_camera_transition(&source, 7, 15100, EXIT, false);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
            queue_camera_transition(&source, 8, 15200, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR[1..]);
        });
    });
}

#[test]
fn camera_notice_reports_recording_impact_and_promotes_pending_loss() {
    thread::scope(|scope| {
        for recording in [
            RecordingStatus::Starting,
            RecordingStatus::Active,
            RecordingStatus::Sealing,
        ] {
            with_test_coordinator(scope, |coordinator, source, _, _, _| {
                coordinator.recording = recording;
                queue_camera_transition(&source, 1, 100, EXIT, false);
                coordinator.poll_media();
                assert_eq!(camera_notices(coordinator), CAMERA_PAIR[..1]);
                queue_camera_transition(&source, 2, 200, EventKind::Recovered, false);
                coordinator.poll_media();
                assert_eq!(camera_notices(coordinator), CAMERA_PAIR[1..]);
            });
        }
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            queue_camera_transition(&source, 1, 100, EXIT, false);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
            coordinator.recording = RecordingStatus::Starting;
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR[..1]);
            queue_camera_transition(&source, 2, 200, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR[1..]);
        });
    });
}

#[test]
fn camera_notice_reports_recording_impact_when_recovery_is_already_queued() {
    thread::scope(|scope| {
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            queue_camera_transition(&source, 1, 100, EXIT, false);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());

            coordinator.recording = RecordingStatus::Starting;
            queue_camera_transition(&source, 2, 200, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR);
        });
    });
}

#[test]
fn camera_notices_put_encoder_fallback_before_recovery() {
    thread::scope(|scope| {
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            let failure = SourceFailure::EncoderFailed;
            queue_camera_transition(&source, 1, 100, EventKind::Lost(failure), false);
            queue_camera_transition(&source, 1, 100, EventKind::EncoderFallback(failure), false);
            queue_camera_transition(&source, 2, 200, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(
                camera_notices(coordinator),
                [
                    (Notice::TrackFailed(Source::Camera, failure), 1),
                    (Notice::CameraEncoderFallback, 1),
                    (Notice::TrackRecovered(Source::Camera), 1),
                ]
            );
        });
    });
}

#[test]
fn decoder_rejection_notice_stays_with_its_own_outage() {
    thread::scope(|scope| {
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            queue_camera_transition(&source, 1, 100, EXIT, false);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
            queue_camera_transition(&source, 2, 200, EXIT, true);
            queue_camera_transition(&source, 3, 300, EventKind::Recovered, false);
            queue_camera_transition(&source, 3, 400, EXIT, false);
            queue_camera_transition(&source, 4, 500, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(camera_notices(coordinator), CAMERA_PAIR);

            // The public event coalescer would merge these two outages.
            queue_camera_transition(&source, 4, 600, EXIT, true);
            queue_camera_transition(&source, 5, 700, EXIT, false);
            queue_camera_transition(&source, 6, 800, EventKind::Recovered, false);
            queue_camera_transition(&source, 6, 900, EXIT, false);
            queue_camera_transition(&source, 7, 1000, EventKind::Recovered, false);
            coordinator.poll_media();
            assert_eq!(
                camera_notices(coordinator),
                [(CAMERA_PROCESS_EXIT, 2), CAMERA_PAIR[1]]
            );
        });
    });
}

#[test]
fn camera_notice_overflow_preserves_outage_until_recovery_is_dropped() {
    thread::scope(|scope| {
        for drop_recovery in [false, true] {
            with_test_coordinator(scope, |coordinator, source, _, _, _| {
                queue_camera_transition(&source, 1, 100, EXIT, true);
                coordinator.poll_media();
                assert_eq!(camera_notices(coordinator), CAMERA_PAIR[..1]);

                queue_camera_transition(&source, 2, 200, EXIT, false);
                queue_camera_transition(&source, 3, 300, EventKind::Recovered, false);
                // Fill the 64-slot queue with brief outages. The retry is
                // evicted first, followed by its recovery if one more arrives.
                for generation in 3..35 {
                    let at = 300 + generation * 10;
                    queue_camera_transition(&source, generation, at, EXIT, false);
                    if generation < 34 || drop_recovery {
                        queue_camera_transition(
                            &source,
                            generation + 1,
                            at + 1,
                            EventKind::Recovered,
                            false,
                        );
                    }
                }

                coordinator.poll_media();
                coordinator.poll_media();
                let expected = if drop_recovery {
                    &CAMERA_PAIR[..0]
                } else {
                    &CAMERA_PAIR[1..]
                };
                assert_eq!(camera_notices(coordinator), expected);
            });
        }
    });
}

#[test]
fn idle_camera_notice_waits_for_recovery_beyond_batch_boundary() {
    thread::scope(|scope| {
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            let last_retry = MEDIA_BATCH as u64 / 2;
            // Leave 31 quiet transitions ahead of the target outage.
            queue_camera_transition(&source, 1, 0, EventKind::Recovered, false);
            for generation in 1..last_retry {
                queue_camera_transition(&source, generation, generation, EXIT, false);
                queue_camera_transition(
                    &source,
                    generation + 1,
                    generation,
                    EventKind::Recovered,
                    false,
                );
            }
            queue_camera_transition(&source, last_retry, 100, EXIT, false);
            queue_camera_transition(&source, last_retry + 1, 3099, EventKind::Recovered, false);
            source.state.lock().unwrap().time = Duration::from_secs(4);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
        });
    });
}

#[test]
fn camera_exhaustion_takes_precedence_over_idle_notice_deadline() {
    thread::scope(|scope| {
        with_test_coordinator(scope, |coordinator, source, _, _, _| {
            queue_camera_transition(&source, 1, 100, EXIT, false);
            coordinator.poll_media();
            assert!(camera_notices(coordinator).is_empty());
            queue_camera_transition(&source, 2, 3200, EXIT, false);
            queue_camera_transition(&source, 2, 3200, EventKind::RetryExhausted, false);
            coordinator.poll_media();
            assert_eq!(
                camera_notices(coordinator),
                [(Notice::MediaFailed(MediaFailure::SourceLost), 1)]
            );
        });
    });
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
    use_capture_clock: bool,
}

impl SourceSession for GeneratedSource {
    fn status(&self) -> CaptureStatus {
        self.detector.status()
    }

    fn elapsed(&self) -> Duration {
        if self.use_capture_clock {
            self.capture.elapsed()
        } else {
            self.detector.elapsed()
        }
    }

    fn video_publication_wait(&self) -> Duration {
        self.capture.video_publication_wait()
    }

    fn first_video_ready_at(&self) -> Option<Duration> {
        self.detector.first_video_ready_at()
    }

    fn observe_media(&self, limit: usize) -> MediaObservation {
        self.capture.observe_media(limit)
    }

    fn take_gray(&self) -> Option<GraySample> {
        self.detector.take_gray()
    }

    fn uses_qualified_video_fixture(&self) -> bool {
        self.detector.uses_qualified_video_fixture()
    }

    fn take_unit(&self) -> Option<MediaLease> {
        let unit = self.capture.take_unit()?;
        let info = unit.info();
        if info.codec.source() == Source::Camera {
            let mut state = self.detector.state.lock().unwrap();
            let start = info.timing.presentation_ns;
            let end = start + recording::capture_ns(info.timing.playable_duration);
            if state.omit_second_video && self.detector.effects.count("capture-video") == 1 {
                state.omitted_video = Some(start..end);
                self.detector.effects.add("capture-video");
                return None;
            }
            state.first_video_ns.get_or_insert(start);
            state.latest_video_end_ns = Some(end);
        }
        if let crate::camera::Codec::AacLc {
            priming: 0,
            padding: 0,
            ..
        } = info.codec
            && let Some(trace) = &mut self.detector.state.lock().unwrap().captured_aac
        {
            use sha2::{Digest, Sha256};
            let mut bytes = vec![0; info.bytes as usize];
            let mut offset = 0;
            while offset < bytes.len() {
                let read = unit.read_at(offset as u64, &mut bytes[offset..]).unwrap();
                assert_ne!(read, 0);
                offset += read;
            }
            let header = if bytes[1] & 1 == 1 { 7 } else { 9 };
            trace.push((
                info.timing.presentation_ns,
                format!("{:x}", Sha256::digest(&bytes[header..])),
            ));
        }
        self.detector.effects.add(match unit.info().codec.source() {
            Source::Camera => "capture-video",
            Source::Microphone => "capture-audio",
        });
        Some(unit)
    }

    fn set_manual_consumer(&self, active: bool) {
        self.capture.set_manual_consumer(active);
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
    let _capture = real_time_archive_fixture();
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
                    use_capture_clock: false,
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
            .all(|entry| entry.notice != Notice::Pressure(Pressure::RecorderHandoff))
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
                Err(RecordingWriteError::StagingFull),
                Err(RecordingWriteError::StagingFull),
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
    let failure = RecordingWriteError::StagingFull;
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
    withhold_automatic_recording: bool,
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

    fn automatic_availability(&self, mut availability: EventAvailability) -> EventAvailability {
        if self.withhold_automatic_recording
            && let Some(recording) = &mut availability.recording
        {
            recording.revision = None;
        }
        availability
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
            withhold_automatic_recording: false,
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

fn recorder_saturation_settings(fixture: &Fixture) -> Settings {
    Settings::parse(
        &fixture
            .archive_settings_text(false, "2001", 12, 1)
            .replace("capture_queue_segments = 8", "capture_queue_segments = 1"),
    )
    .unwrap()
}

#[test]
fn recorder_handoff_retries_in_order_and_reports_manual_copy_drop() {
    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let release = Arc::new(AtomicBool::new(false));
    let effects = Effects::default();
    let (observed, times) = mpsc::channel();
    let (service, transport, sessions, staged) = launch_manual_with_recorder(
        recorder_saturation_settings(&fixture),
        None,
        None,
        TestRecorder {
            effects: effects.clone(),
            finish_start: Some(Arc::clone(&release)),
            observed_times: Some(observed),
            ..TestRecorder::default()
        },
        b"snapshot",
    );
    transport.intent(Command::Arm, DesiredState::Armed);
    let source = sessions.recv_timeout(WAIT).unwrap();
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    effects.wait("record");

    source.state.lock().unwrap().time = Duration::from_secs(3);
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
        .extend((0..4).map(|second| manual_video(&scratch, 1, second)));
    assert_eq!(staged.recv_timeout(WAIT).unwrap(), (0, 1));
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    assert_eq!(transport.state().recording, RecordingStatus::Starting);
    let notices = transport.notices();
    assert!(
        notices
            .iter()
            .all(|entry| !matches!(entry.notice, Notice::RecordingWriteFailed(_)))
    );
    let pressure: Vec<_> = notices
        .iter()
        .filter(|entry| {
            matches!(
                entry.notice,
                Notice::Pressure(_) | Notice::RecorderMediaDropped(_)
            )
        })
        .map(|entry| (entry.notice, entry.occurrences))
        .collect();
    assert_eq!(
        pressure,
        [
            (Notice::Pressure(Pressure::RecorderHandoff), 1),
            (Notice::RecorderMediaDropped(Source::Camera), 1),
        ]
    );

    release.store(true, Ordering::Release);
    transport.actual(ActualState::Recording);
    source
        .state
        .lock()
        .unwrap()
        .manual_units
        .push_back(manual_video(&scratch, 1, 4));
    for second in [0, 1, 2, 4] {
        assert_eq!(times.recv_timeout(WAIT).unwrap(), second * 1_000_000_000);
    }
    service.shutdown().unwrap();
    assert!(times.try_recv().is_err());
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
    let (recorder, publication) =
        recording::ports(Arc::clone(&settings), Arc::clone(&store), false);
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
            .any(|entry| entry.notice == Notice::Pressure(Pressure::RecorderHandoff))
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
    transport.actual(ActualState::Armed);
    assert_eq!(transport.state().recording, RecordingStatus::Idle);
    release.send(()).unwrap();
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
    use crate::adapters::telegram::{
        BotClient, Error, Failure, Update,
        control::{PollSource, Step},
        service::{ACKNOWLEDGEMENT_CAPACITY, Adapter, Outbound, REQUESTER_CAPACITY, Text},
        tests::{
            BLOCKED_RESPONSE, TestClock, async_response, lookup_client, mock_send, request_bytes,
            scripted_lookup, start_test_verifier, use_storage_policy, wait_for_lookup_completion,
            wait_for_proof, with_mock_send,
        },
    };

    #[test]
    fn hosted_command_replies_during_menu_setup_and_shutdown_cancels_the_lookup() {
        exercise_hosted_menu_setup(None);
    }

    #[test]
    fn hosted_polling_continues_after_either_menu_request_is_rate_limited() {
        for method in ["getChat", "setMyCommands"] {
            exercise_hosted_menu_setup(Some(method));
        }
    }

    fn exercise_hosted_menu_setup(limited_method: Option<&'static str>) {
        use crate::{
            adapters::telegram::runtime::bind,
            service::runtime::{CheckedArchiveRuntime, StartupCancellation},
        };

        let fixture = Fixture::new();
        let settings = fixture.archive_settings_with_routes(false, "3001");
        let (menu_seen, menu_requests) = mpsc::channel();
        let (poll_seen, polls) = mpsc::sync_channel(1);
        let (reply_seen, replies) = mpsc::channel();
        let (cancelled, lookup_dropped) = mpsc::channel::<()>();
        let cancelled = Arc::new(Mutex::new(Some(cancelled)));
        let menu_entered = Arc::new(tokio::sync::Notify::new());
        let polled = Arc::new(AtomicBool::new(false));
        let client = lookup_client(&settings);
        let (mut client, _) = with_mock_send(client, move |request| {
            let menu_seen = menu_seen.clone();
            let poll_seen = poll_seen.clone();
            let reply_seen = reply_seen.clone();
            let menu_entered = menu_entered.clone();
            let cancelled = cancelled.clone();
            let polled = polled.clone();
            async move {
                let method = request.url().path().rsplit('/').next().unwrap().to_owned();
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                match method.as_str() {
                    "getChat" if body["chat_id"] == 3001 => Ok(async_response(
                        200,
                        r#"{"ok":true,"result":{"id":3001,"type":"private"}}"#,
                    )),
                    "getUpdates" if !polled.swap(true, Ordering::Relaxed) => {
                        menu_entered.notified().await;
                        let updates = if limited_method.is_none() {
                            vec![update_body(1, ALICE, "start", false)]
                        } else {
                            Vec::new()
                        };
                        Ok(async_response(
                            200,
                            json!({ "ok": true, "result": updates }).to_string(),
                        ))
                    }
                    "getUpdates" => {
                        let offset = if limited_method.is_none() { 2 } else { 0 };
                        assert_eq!(body["offset"], offset);
                        poll_seen.try_send(()).unwrap();
                        std::future::pending().await
                    }
                    "sendMessage" => {
                        if body["chat_id"] == 2001 {
                            assert_eq!(body["text"], "<b>Surveillance controls</b>");
                            assert_eq!(body["parse_mode"], "HTML");
                            assert!(body["reply_markup"]["inline_keyboard"].is_array());
                            reply_seen.send(()).unwrap();
                        } else {
                            assert_eq!(body["chat_id"], 3001);
                        }
                        Ok(async_response(
                            200,
                            json!({"ok": true, "result": {
                                "message_id": 46, "chat": {"id": body["chat_id"]}
                            }})
                            .to_string(),
                        ))
                    }
                    "getChat" | "setMyCommands" => {
                        menu_seen.send(method.clone()).unwrap();
                        if limited_method == Some(method.as_str()) {
                            menu_entered.notify_one();
                            Ok(async_response(
                                429,
                                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":60}}"#,
                            ))
                        } else if limited_method.is_none() {
                            let _lookup_guard = cancelled.lock().unwrap().take().unwrap();
                            menu_entered.notify_one();
                            std::future::pending().await
                        } else {
                            assert_eq!(body, json!({ "chat_id": 2001 }));
                            Ok(async_response(
                                200,
                                r#"{"ok":true,"result":{"id":2001,"type":"private"}}"#,
                            ))
                        }
                    }
                    _ => panic!("unexpected Telegram request"),
                }
            }
        });
        let checked = super::runtime::checked(&settings);
        // The lookup's five-second deadline starts after runtime launch begins.
        let earliest_lookup_deadline = Instant::now() + Duration::from_secs(5);
        let runtime = CheckedArchiveRuntime::start_composed(
            settings,
            checked,
            StartupCancellation::default(),
            (),
            |_, _, _| panic!("the disarmed runtime must not open capture"),
            move |_, control, store| {
                use_storage_policy(&mut client, store);
                bind(control, client, store)
            },
        )
        .unwrap();

        assert_eq!(menu_requests.recv_timeout(WAIT).unwrap(), "getChat");
        if limited_method == Some("setMyCommands") {
            assert_eq!(menu_requests.recv_timeout(WAIT).unwrap(), "setMyCommands");
        }
        polls.recv_timeout(WAIT).unwrap();
        assert!(!runtime.control().is_shutting_down());
        if limited_method.is_none() {
            replies.recv_timeout(WAIT).unwrap();
            assert_eq!(lookup_dropped.try_recv(), Err(mpsc::TryRecvError::Empty));
            let started = Instant::now();
            runtime.shutdown().unwrap();
            assert!(started.elapsed() < WAIT);
            assert!(Instant::now() < earliest_lookup_deadline);
            assert_eq!(
                lookup_dropped.try_recv(),
                Err(mpsc::TryRecvError::Disconnected),
            );
        } else {
            runtime.shutdown().unwrap();
        }
        assert!(menu_requests.try_recv().is_err());
    }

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
                    "message": {"message_id": 40 + id, "date": 100, "chat": chat, "from": {"id": 99}}
                }
            })
        } else {
            json!({
                "update_id": id,
                "message": {
                    "message_id": 40 + id, "date": 100, "chat": chat, "from": sender,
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
        assert!(!help.text.is_empty() && help.text.encode_utf16().count() <= 4096);
        let commands: Vec<_> = help
            .text
            .lines()
            .filter_map(|line| line.strip_prefix("<code>/"))
            .map(|line| line.split_once("</code> — ").unwrap())
            .map(|(command, description)| {
                assert!(!description.is_empty());
                command
            })
            .collect();
        assert_eq!(
            commands,
            [
                "start", "arm", "disarm", "status", "snapshot", "clip", "events", "help"
            ]
        );
        for policy in [
            "Telegram user ID and private chat ID pair",
            "separate list of verified private chats",
            "Disarming cancels active manual work",
            "Status and new manual captures remain available while disarmed",
        ] {
            assert!(help.text.contains(policy));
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
    fn camera_notices_distinguish_rejection_interruption_and_recovery() {
        let fixture = Fixture::new();
        let settings = fixture.settings_with_routes("2001");
        let (client, lookups) = scripted_lookup(&settings);
        let source = TestSource::new(Effects::default(), None);
        let fake = source.clone();
        let service = Service::start_with(
            settings,
            TestRecorder::default(),
            TestPublication::default(),
            move |_, _, _| Ok(Box::new(fake.clone())),
            |storage, write| storage.commit_intent(write.desired()),
        )
        .unwrap();
        let control = service.control();
        let transport = Transport(control.clone());
        let client = Arc::new(client);
        let verifier = start_test_verifier(&client);
        let mut adapter = Adapter::new(control, client, 1, None).unwrap();
        lookups.recv_timeout(WAIT).unwrap().accept();
        wait_for_proof(&verifier, RouteId(2001));
        assert!(
            next_text(&mut adapter)
                .text
                .contains("Surveillance service started")
        );

        transport.intent(Command::Arm, DesiredState::Armed);
        let running = track(TrackState::Running, 1);
        source.event(Source::Camera, running, EventKind::Started);
        source.gray(100, 1, 0, true);
        transport.actual(ActualState::Armed);
        assert!(adapter.take_outbound().is_none());

        // A recovery event on its own does not establish a prior loss.
        source.event(Source::Camera, running, EventKind::Recovered);
        source.event(
            Source::Camera,
            running,
            EventKind::Discontinuity(Gap::TimestampReset),
        );
        assert_eq!(
            next_text(&mut adapter).text,
            "⚠️ <b>Camera timestamp rejected</b>"
        );

        source.state.lock().unwrap().time = Duration::from_millis(200);
        let reopening = track(TrackState::Reopening, 1);
        source.event(
            Source::Camera,
            reopening,
            EventKind::Lost(SourceFailure::TimestampReset),
        );
        // Receive the loss before giving the coordinator its companion.
        assert_eq!(
            next_text(&mut adapter).text,
            "⚠️ <b>Camera unavailable</b>\nA video timestamp was rejected."
        );
        {
            let mut state = source.state.lock().unwrap();
            let companion = CaptureEvent {
                source: Source::Camera,
                generation: 1,
                at: Duration::from_millis(200),
                kind: EventKind::Discontinuity(Gap::TimestampReset),
                occurrences: 1,
                accompanies_camera_loss: true,
            };
            state.events.push_back(companion);
            state.camera_notices.observe(companion, false);
        }
        source.event(
            Source::Camera,
            track(TrackState::Running, 2),
            EventKind::Recovered,
        );
        assert_eq!(
            next_text(&mut adapter).text,
            "✅ <b>Camera back online</b>\nVideo capture is available again."
        );
        assert!(adapter.take_outbound().is_none());

        // Queue each batch atomically so the production coalescer sees all events.
        for (start, pairs, standalone) in [(3, 2, false), (6, 1, true)] {
            {
                let mut state = source.state.lock().unwrap();
                for generation in start..start + pairs {
                    for (kind, accompanies_camera_loss) in [
                        (EventKind::Lost(SourceFailure::TimestampReset), false),
                        (EventKind::Discontinuity(Gap::TimestampReset), true),
                    ] {
                        let event = CaptureEvent {
                            source: Source::Camera,
                            generation,
                            at: Duration::from_millis(generation * 100),
                            kind,
                            occurrences: 1,
                            accompanies_camera_loss,
                        };
                        event.enqueue(&mut state.events);
                        state.camera_notices.observe(event, false);
                    }
                }
                if standalone {
                    let event = CaptureEvent {
                        source: Source::Camera,
                        generation: start,
                        at: Duration::from_millis(start * 100 + 1),
                        kind: EventKind::Discontinuity(Gap::TimestampReset),
                        occurrences: 1,
                        accompanies_camera_loss: false,
                    };
                    event.enqueue(&mut state.events);
                    state.camera_notices.observe(event, false);
                }
                let generation = start + pairs;
                state.tracks.camera = track(TrackState::Running, generation);
                let event = CaptureEvent {
                    source: Source::Camera,
                    generation,
                    at: Duration::from_millis(generation * 100),
                    kind: EventKind::Recovered,
                    occurrences: 1,
                    accompanies_camera_loss: false,
                };
                event.enqueue(&mut state.events);
                state.camera_notices.observe(event, false);
            }
            assert_eq!(
                next_text(&mut adapter).text,
                if pairs > 1 {
                    "⚠️ <b>Camera unavailable</b> (2 occurrences)\nA video timestamp was rejected."
                } else {
                    "⚠️ <b>Camera unavailable</b>\nA video timestamp was rejected."
                }
            );
            if standalone {
                assert_eq!(
                    next_text(&mut adapter).text,
                    "⚠️ <b>Camera timestamp rejected</b>"
                );
            }
            assert_eq!(
                next_text(&mut adapter).text,
                "✅ <b>Camera back online</b>\nVideo capture is available again."
            );
            assert!(adapter.take_outbound().is_none());
        }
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
        let unavailable = events[events.len() - 2];
        let mut publication = EventPublication::new(&fixture);
        publication.withhold_automatic_recording = true;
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
            state.availability.insert(
                unavailable.id,
                EventAvailability {
                    preview_revision: None,
                    recording: Some(FinalizedRecording {
                        total_duration: Duration::from_secs(3),
                        revision: None,
                    }),
                },
            );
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
        let (wire, sent) = mpsc::channel();
        let (client, calls) = with_mock_send(client, move |request| {
            let wire = wire.clone();
            async move {
                assert_eq!(request.url().path(), "/botsynthetic/sendMessage");
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                assert_eq!(body["chat_id"], 2001);
                assert_eq!(body["parse_mode"], "HTML");
                wire.send(body["text"].as_str().unwrap().to_owned())
                    .unwrap();
                Ok(async_response(
                    200,
                    r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2001}}}"#,
                ))
            }
        });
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
            .notify(Notice::Pressure(Pressure::RecorderHandoff), 2);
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
        assert_eq!(found[0], "ℹ️ <b>Surveillance service started</b>");
        assert!(found.iter().any(|entry| entry
            == "⚠️ <b>Recorder handoff is full. Retrying retained media</b> (2 occurrences)"));
        assert!(
            found
                .iter()
                .any(|entry| entry == "⚠️ <b>Microphone became unavailable</b>")
        );
        assert!(found.contains(&format!(
            "✅ <b>Event recording finalized</b>\nEvent {} at 2023-11-14 22:13:20.104 UTC | duration 8.500 s",
            latest.id.get()
        )));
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
        let mut page = Some(next_text(&mut adapter));
        let mut pages = Vec::new();
        while let Some(reply) = page {
            let expected = reply.text.clone();
            adapter.send_text(reply).unwrap();
            let rendered = sent.recv_timeout(WAIT).unwrap();
            assert_eq!(rendered, expected);
            pages.push(rendered);
            page = adapter.take_outbound().map(text);
        }
        assert_eq!(calls.load(Ordering::Relaxed), pages.len());
        assert!(pages.len() > 1);
        let mut rows = Vec::new();
        for page in &pages {
            assert!(page.is_ascii() && page.len() <= 4096);
            let mut lines = page.lines();
            assert_eq!(lines.next(), Some("<b>Recent events</b>"));
            rows.extend(lines);
        }
        assert_eq!(rows.len(), 100);
        for (row, (millis, event)) in rows.iter().zip(events.iter().enumerate().rev()) {
            assert!(row.starts_with(&format!(
                "<b>Event {} at 2023-11-14 22:13:20.{millis:03} UTC</b> | ",
                event.id.get()
            )));
            assert_eq!(row.matches("</b>").count(), 1);
            assert!(row.contains(if event.id == latest.id {
                "preview available | original available | duration 8.500 s"
            } else if event.id == unavailable.id {
                "preview unavailable | original unavailable | duration 3.000 s"
            } else {
                "preview unavailable | original unavailable | duration unknown"
            }));
        }
        assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
        let mut source = Poller::batch([update(4, ALICE, "events", true)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(
            next_text(&mut adapter)
                .text
                .starts_with("<b>Recent events</b>")
        );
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
                "<b>Surveillance controls</b>" => {
                    assert_eq!(body["parse_mode"], "HTML");
                    assert_eq!(
                        body["reply_markup"]["inline_keyboard"][0]
                            .as_array()
                            .unwrap()
                            .len(),
                        8
                    );
                }
                "ℹ️ <b>Surveillance service started</b> (3 occurrences)" => {
                    assert_eq!(body["parse_mode"], "HTML");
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
        assert!(
            automatic
                .text
                .starts_with("ℹ️ <b>Surveillance service started</b>")
        );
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
        assert_eq!(
            retried.text,
            "ℹ️ <b>Surveillance service started</b> (3 occurrences)"
        );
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
                        .starts_with("🎬 <b>Event preview ready</b>")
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
                .starts_with("ℹ️ <b>Surveillance service started</b>")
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
                .starts_with("ℹ️ <b>Surveillance service started</b>")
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
            "✅ <b>Recording writes recovered</b>"
        );
        assert_eq!(
            next_text(&mut adapter).text,
            "⚠️ <b>Recording write failed</b> (3 occurrences)"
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
            .notify(Notice::Pressure(Pressure::RecorderHandoff), 2);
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
            "⚠️ <b>Recorder handoff is full. Retrying retained media</b> (2 occurrences)"
        );
        assert!(
            texts
                .recv_timeout(WAIT)
                .unwrap()
                .starts_with("🎬 <b>Event preview ready</b>")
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
            Err(Error::Terminal(Failure::BotBlocked))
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
        let (client, calls) = mock_send(|request| async move {
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(body["chat_id"], 2001);
            // The original status message is absent in this fake chat.
            assert_eq!(
                body["reply_parameters"],
                json!({"message_id": 42, "allow_sending_without_reply": true})
            );
            Ok(async_response(200, RECEIPT))
        });
        let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None).unwrap();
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
        let wrong_pair = ControlOrigin {
            actor: BOB.actor,
            route: ALICE.route,
        };
        let mut source = Poller::batch([
            update(2, ALICE, "status", false),
            update(3, wrong_pair, "help", true),
        ]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        let status = next_text(&mut adapter);
        assert_eq!(status.destination, ALICE.route.unwrap());
        assert!(status.text.contains("Desired state: disarmed"));
        assert!(
            status.text.contains("Free space: 5000000000 bytes"),
            "{}",
            status.text
        );
        assert!(status.text.contains("Pending deliveries: 4"));
        assert_eq!(adapter.send_text(status).unwrap().message_id, 46);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(adapter.take_outbound().is_none());

        let end = 3 + i64::try_from(REQUESTER_CAPACITY).unwrap();
        let mut source = Poller::batch((4..=end).map(|id| update(id, BOB, "help", false)));
        assert_eq!(source.step(&mut adapter), Step::Backpressure);
        assert_eq!(adapter.offset(), end);
        unblock.send(()).unwrap();
        let mut helps = 0;
        let (requester, media) = loop {
            match eventually(|| adapter.take_outbound()) {
                Outbound::Manual { requester, media } => break (requester, media),
                Outbound::Text(reply) => {
                    assert_eq!(reply.destination, BOB.route.unwrap());
                    assert!(reply.text.starts_with("<b>Available commands</b>"));
                    helps += 1;
                }
            }
        };
        assert_eq!(requester, ALICE);
        assert_eq!(media.kind, ManualKind::Clip);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert_eq!(source.offsets, [4]);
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
        assert!(next_text(&mut adapter).text.contains("set to <b>armed</b>"));
        let _camera = sessions.recv_timeout(WAIT).unwrap();
        let mut source = Poller::batch([update(end + 2, ALICE, "disarm", false)]);
        assert_eq!(source.step(&mut adapter), Step::Ready);
        assert!(
            next_text(&mut adapter)
                .text
                .contains("set to <b>disarmed</b>")
        );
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

    fn assert_media_reply(wire: &str, message_id: i64) {
        let (_, field) = wire
            .split_once("name=\"reply_parameters\"\r\n\r\n")
            .unwrap();
        let (parameters, _) = field.split_once("\r\n").unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(parameters).unwrap(),
            json!({"message_id": message_id, "allow_sending_without_reply": true})
        );
    }

    fn observe_manual_jobs(client: &mut BotClient) -> Receiver<()> {
        use crate::adapters::telegram::ManualDeliveryEvent;

        let (finished, jobs) = mpsc::channel();
        client.manual_delivery_probe = Some(Box::new(move |event| {
            if matches!(event, ManualDeliveryEvent::JobFinished) {
                finished.send(()).unwrap();
            }
        }));
        jobs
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
        let (mut client, calls) = with_mock_send(client, move |request| {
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
                let body =
                    assert_multipart(request, "sendPhoto", "photo.jpg", "image/jpeg", PHOTO).await;
                let wire = String::from_utf8_lossy(&body);
                assert!(wire.contains("name=\"caption\"\r\n\r\n📸 <b>Snapshot</b>\r\n"));
                assert!(wire.contains("name=\"parse_mode\"\r\n\r\nHTML\r\n"));
                assert_media_reply(&wire, 41);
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
                        // The original message is gone by this attempt. The
                        // wire fallback above permits delivery in the same chat.
                        retried.send(()).unwrap();
                        Ok(async_response(200, receipt.unwrap().await.unwrap()))
                    }
                    _ => panic!("unexpected media redispatch"),
                }
            }
        });
        let jobs = observe_manual_jobs(&mut client);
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
        jobs.recv_timeout(WAIT).unwrap();
        assert!(original.is_cancelled());
        assert!(adapter.take_outbound().is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 3);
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
            (Some((200, RECEIPT)), None),
            (
                Some((403, r#"{"ok":false,"error_code":403}"#)),
                Some("Manual delivery failed."),
            ),
            (
                Some((
                    200,
                    r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2002}}}"#,
                )),
                Some("Manual delivery could not be confirmed."),
            ),
            (None, Some("Manual delivery could not be confirmed.")),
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
            let (mut client, calls) = mock_send(move |request| async move {
                if request.url().path().ends_with("/sendMessage") {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    assert_eq!(body["chat_id"], 2001);
                    assert_eq!(body["parse_mode"], "HTML");
                    assert_eq!(body["text"], "⚠️ <i>Manual delivery failed.</i>");
                    assert_eq!(
                        body["reply_parameters"],
                        json!({"message_id": 41, "allow_sending_without_reply": true})
                    );
                    return Ok(async_response(200, RECEIPT));
                }
                let body =
                    assert_multipart(request, "sendVideo", "video.mp4", "video/mp4", CLIP).await;
                let wire = String::from_utf8_lossy(&body);
                assert!(wire.contains(
                    "name=\"caption\"\r\n\r\n🎥 <b>Video clip</b>\n⚠️ <i>Audio is degraded.</i>\r\n"
                ));
                assert!(wire.contains("name=\"parse_mode\"\r\n\r\nHTML\r\n"));
                assert_media_reply(&wire, 41);
                assert!(!wire.contains("name=\"supports_streaming\""));
                // The complete upload was consumed. Losing the response
                // leaves remote acceptance possible.
                response
                    .map(|(status, body)| async_response(status, body))
                    .ok_or(Failure::Exchange)
            });
            let jobs = observe_manual_jobs(&mut client);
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
            if expected.is_none() {
                assert!(adapter.take_outbound().is_none());
            }
            let reply = expected.map(|message| {
                let reply = next_text(&mut adapter);
                assert_eq!(reply.destination, ALICE.route.unwrap());
                assert_eq!(reply.text, format!("⚠️ <i>{message}</i>"));
                reply
            });
            jobs.recv_timeout(WAIT).unwrap();
            assert!(adapter.take_outbound().is_none());
            assert!(matches!(
                manual_call(
                    &transport,
                    ALICE,
                    ManualCommand::BeginDelivery(media.handle)
                ),
                Err(ManualError::StaleHandle)
            ));
            assert_released(&reader);
            let terminal = response.is_some_and(|(status, _)| status == 403);
            if terminal {
                assert_eq!(adapter.send_text(reply.unwrap()).unwrap().message_id, 46);
            } else {
                assert!(adapter.revoke_requester(ALICE));
                if let Some(reply) = reply {
                    assert!(matches!(adapter.send_text(reply), Err(Error::NotStarted)));
                }
            }
            drop(adapter);
            assert_eq!(calls.load(Ordering::Relaxed), 1 + usize::from(terminal));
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
                    "⚠️ <i>Manual capture expired or was cancelled.</i>"
                } else {
                    "⚠️ <i>Manual delivery failed.</i>"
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
            "⚠️ <i>Manual delivery retry is outside the retention window.</i>"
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
        use crate::adapters::telegram::ManualDeliveryEvent;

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
            assert!(replies[0].starts_with("<b>Available commands</b>"));
            assert!(replies[1].contains("Desired state: disarmed"));
            assert_eq!(replies[2], "⚠️ <i>Manual capture is busy. Try again.</i>");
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
                    if reply.text == "⚠️ <i>Manual capture is busy. Try again.</i>" {
                        busy += 1;
                    } else {
                        assert!(reply.text.starts_with("<b>Available commands</b>"));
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
                    assert!(reply.text.contains("set to <b>disarmed</b>"));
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

// Keep real-time capture and writeback deadlines independent of other
// FFmpeg archive fixtures running in this test process.
fn real_time_archive_fixture() -> std::sync::MutexGuard<'static, ()> {
    static CAPTURE: Mutex<()> = Mutex::new(());
    CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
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
    archived_fixture_with_input(settings, store, detector, SyntheticInput::default())
}

fn archived_fixture_with_input(
    settings: Settings,
    store: Arc<Mutex<MediaStorage>>,
    detector: TestSource,
    input: SyntheticInput,
) -> Service {
    Service::with_archive_source(settings, store, move |capture, mode, cancelled| {
        assert!(matches!(mode, SourceMode::Surveillance));
        let capture = capture.start_synthetic_surveillance(input, Arc::clone(cancelled))?;
        detector.effects.add("archive-open");
        Ok(Box::new(GeneratedSource {
            capture,
            detector: detector.clone(),
            use_capture_clock: false,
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

#[track_caller]
fn archive_query<T>(mut query: impl FnMut() -> rusqlite::Result<T>) -> T {
    eventually_within(ARCHIVE_WAIT, || match query() {
        Ok(value) => Some(value),
        Err(rusqlite::Error::SqliteFailure(error, _))
            if error.code == rusqlite::ErrorCode::DatabaseBusy =>
        {
            None
        }
        Err(error) => panic!("archive fixture query failed: {error}"),
    })
}

fn archive_activity(detector: &TestSource, effects: &Effects, second: usize) -> u64 {
    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= second).then_some(())
    });
    let start = second as u64 * 1000;
    detector.gray(start, 1, 200, true);
    detector.gray(start + 400, 1, 40, true);
    start + 400
}

fn archive_rollover_state(db: &Connection) -> Vec<String> {
    archive_query(|| {
        db.prepare(
            "SELECT printf('part %d %s, checkpoint %d, stop %s, cut %s, successor %s, pinned %d, coverage %s',
                           m.part, m.phase, m.replay_source_bytes, m.recording_stop_ns, r.cut_ns,
                           r.successor, r.pinned, CAST(o.capture_coverage AS TEXT))
             FROM media m LEFT JOIN recording_rollovers r ON r.parent = m.id
             LEFT JOIN recording_outcomes o ON o.media = m.id ORDER BY m.id",
        )?
        .query_map([], |r| r.get(0))?
        .collect()
    })
}

fn archive_checkpoint_journal(fixture: &Fixture, db: &Connection, part: i64) -> Option<String> {
    use std::io::Read;

    let (id, bytes): (i64, u64) = db
        .query_row(
            "SELECT id, replay_journal_bytes FROM media WHERE part = ? AND replay_journal_bytes > 0",
            [part],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .ok()?;
    let mut journal = String::new();
    let size = fs::File::open(fixture.0.join(format!("recordings/media-{id}.journal")))
        .ok()?
        .take(bytes)
        .read_to_string(&mut journal)
        .ok()?;
    (size as u64 == bytes).then_some(journal)
}

fn archive_packets(fixture: &Fixture, part: i64, stream: &str) -> Vec<std::ops::Range<i64>> {
    let path = fixture
        .0
        .join("recordings")
        .join(format!("part-{part}.mp4"));
    let probe = std::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            stream,
            "-show_entries",
            "packet=pts_time,duration_time",
            "-of",
            "csv=p=0",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert!(probe.status.success());
    let text = std::str::from_utf8(&probe.stdout).unwrap();
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split(',');
            let nanos = |value: &str| {
                value
                    .parse::<f64>()
                    .ok()
                    .map(|t| (t * 1.0e9).round() as i64)
            };
            let start = nanos(fields.next()?)?;
            let duration = nanos(fields.next()?)?;
            Some(start..start + duration)
        })
        .collect()
}

fn archive_packet_span(fixture: &Fixture, part: i64, stream: &str) -> (i64, i64) {
    let packets = archive_packets(fixture, part, stream);
    (
        packets
            .iter()
            .map(|packet| packet.start)
            .min()
            .expect("decoded track packets"),
        packets
            .iter()
            .map(|packet| packet.end)
            .max()
            .expect("decoded track packets"),
    )
}

fn check_archive_markers(
    fixture: &Fixture,
    part: i64,
    origin: i64,
    captured_aac: &[(i64, String)],
    owned: &mut std::collections::HashSet<i64>,
) {
    let path = fixture
        .0
        .join("recordings")
        .join(format!("part-{part}.mp4"));
    let output = std::process::Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "a:0",
            "-show_packets",
            "-show_data_hash",
            "sha256",
            "-show_entries",
            "packet=pts_time,data_hash",
            "-of",
            "csv=p=0",
        ])
        .arg(&path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let mut count = 0;
    for line in std::str::from_utf8(&output.stdout).unwrap().lines() {
        let (pts, hash) = line.split_once(',').unwrap();
        let at = origin + (pts.parse::<f64>().unwrap() * 1.0e9).round() as i64;
        let (source, _) = captured_aac
            .iter()
            .find(|(source, digest)| {
                source.abs_diff(at) <= 25_000 && hash.strip_prefix("SHA256:") == Some(digest)
            })
            .unwrap_or_else(|| panic!("no captured AAC packet matches part {part} at {at}"));
        assert!(owned.insert(*source), "AAC packet owned twice at {source}");
        count += 1;
    }
    assert!(count > 0);
    let output = std::process::Command::new("ffmpeg")
        .args(["-nostdin", "-v", "error", "-xerror", "-i"])
        .arg(path)
        .args([
            "-map",
            "0:v:0",
            "-vf",
            "scale=1:1,format=gray",
            "-fps_mode",
            "passthrough",
            "-f",
            "rawvideo",
            "pipe:1",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let packets = archive_packets(fixture, part, "v:0");
    assert_eq!(output.stdout.len(), packets.len());
    let marks: Vec<_> = packets
        .iter()
        .zip(output.stdout)
        .filter_map(|(pkt, shade)| {
            (shade > 200).then_some((origin + pkt.start).rem_euclid(1_000_000_000))
        })
        .collect();
    assert!(!marks.is_empty());
    assert!(
        marks
            .iter()
            .all(|phase| *phase < 350_000_000 || *phase > 900_000_000),
        "{marks:?}"
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_keeps_capture_and_manual_requests_live_during_seal() {
    let _capture = real_time_archive_fixture();
    for slots in [1, 2] {
        let fixture = Fixture::new();
        let cap_seconds = 5;
        let settings = fixture.archive_settings_with_bounds(true, cap_seconds, slots);
        let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
        let effects = Effects::default();
        let detector = TestSource::new(effects.clone(), None);
        detector.state.lock().unwrap().captured_aac = Some(Vec::new());
        let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
        let transport = Transport(service.control());
        transport.intent(Command::Arm, DesiredState::Armed);
        effects.wait("archive-open");
        detector.gray(0, 1, 0, true);
        transport.actual(ActualState::Armed);
        detector.trigger(400, 1, 160);
        transport.actual(ActualState::Recording);

        let (entered, waiting) = mpsc::channel();
        let (proceed, release) = mpsc::channel();
        store.lock().unwrap().stall_next_seal(move || {
            entered.send(()).unwrap();
            let _ = release.recv_timeout(ARCHIVE_WAIT);
        });

        let db = fixture.connect();
        let parts = || {
            archive_query(|| {
                db.query_row("SELECT count(*) FROM event_parts", [], |row| {
                    row.get::<_, i64>(0)
                })
            })
        };
        let latest_commit = || {
            archive_query(|| {
                db.query_row(
                    "SELECT coalesce(max(replay_source_bytes), 0) FROM media WHERE part > 1",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
        };
        // The one-slot case must outlast the capture lookahead and history
        // window even when the real-time fixture runs without contention.
        let stalled_through = if slots == 1 { 20 } else { 7 };
        for second in 1..=stalled_through {
            archive_activity(&detector, &effects, second);
        }
        let mut last_sample = stalled_through as u64 * 1000 + 400;
        waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
        let ticket = manual_ticket(
            &transport,
            ALICE,
            ManualCommand::Capture(ManualKind::Snapshot),
        );
        assert!(matches!(
            manual_result(ticket, ALICE),
            Ok(ManualReply::Captured(_))
        ));
        if slots == 1 {
            assert_eq!(parts(), 1);
            store.lock().unwrap().force_next_archive_probe_cut();
        } else {
            assert_eq!(parts(), 2);
            eventually_within(ARCHIVE_WAIT, || (latest_commit() > 0).then_some(()));
        }
        proceed.send(()).unwrap();

        // An audio-only checkpoint can precede the first post-eviction GOP.
        // Keep the detector moving until a camera GOP well past the initial
        // cap and the earlier probe cut is durable too.
        let late_video_ns = i64::from(cap_seconds) * 2_000_000_000;
        let successor_has_live_video = || {
            [2, 3].into_iter().any(|part| {
                archive_checkpoint_journal(&fixture, &db, part).is_some_and(|journal| {
                    journal.lines().any(|line| {
                        line.contains(" h264-idr ")
                            && line
                                .split_ascii_whitespace()
                                .nth(4)
                                .and_then(|start| start.parse::<i64>().ok())
                                .is_some_and(|start| start >= late_video_ns)
                    })
                })
            }) || archive_query(|| {
                db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM media WHERE part > 2 AND phase = 'ready')",
                    [],
                    |r| r.get(0),
                )
            })
        };
        let successor_has_expected_media = || {
            if slots == 1 {
                successor_has_live_video()
            } else {
                latest_commit() > 0
            }
        };
        let mut successor_committed = false;
        for second in stalled_through + 1..=stalled_through + 20 {
            last_sample = archive_activity(&detector, &effects, second);
            if second >= stalled_through + 3 && successor_has_expected_media() {
                successor_committed = true;
                break;
            }
        }
        let deadline = Instant::now() + ARCHIVE_WAIT;
        while !successor_committed && Instant::now() < deadline {
            thread::sleep(POLL);
            // A successor can open after the count-based stimulus is done.
            // Advance selection through newly observed GOPs while it drains.
            let through = detector.state.lock().unwrap().latest_video_end_ns;
            if let Some(through) = through
                && let Ok(ms) = u64::try_from(through / 1_000_000)
                && ms > last_sample
            {
                detector.gray(ms, 1, 200, true);
                last_sample = ms + 400;
                detector.gray(last_sample, 1, 40, true);
            }
            successor_committed = successor_has_expected_media();
        }
        assert!(
            successor_committed,
            "slots {slots}, parts {}, committed {}, state {:?}, notices {:?}, media {:?}",
            parts(),
            latest_commit(),
            transport.state(),
            transport.notices(),
            db.prepare(
                "SELECT phase, replay_source_bytes, handoff_pending, handoff_failed, seal_bytes,
                        handoff_closed_ms, m.output_generation, r.floor_ns, r.successor
                 FROM media m LEFT JOIN recording_rollovers r ON r.parent = m.id"
            )
            .unwrap()
            .query_map([], |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<i64>>(8)?,
            )))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
        );
        detector.gray(last_sample + 400, 1, 40, true);
        detector.gray(last_sample + 1100, 1, 40, true);
        eventually_within(ARCHIVE_WAIT, || {
            (transport.state().lifecycle.actual == ActualState::Armed).then_some(())
        });
        let mut ready = db
            .prepare(
                "SELECT p.id, p.incident_id, o.start_ns, o.end_ns
             FROM event_parts p JOIN media m ON m.part = p.id
             JOIN recording_outcomes o ON o.media = m.id WHERE m.phase = 'ready'
             ORDER BY p.id LIMIT 2",
            )
            .unwrap();
        let publication_deadline = Instant::now() + ARCHIVE_WAIT;
        let adjacent = eventually_within(ARCHIVE_WAIT + Duration::from_secs(1), || {
            let rows = archive_query(|| {
                ready
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, i64>(3)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()
            });
            assert!(
                rows.len() == 2 || Instant::now() < publication_deadline,
                "slots {slots}, ready {rows:?}, media {:?}, state {:?}, notices {:?}",
                db.prepare(
                    "SELECT m.id, m.phase, m.replay_source_bytes, m.recording_stop_ns,
                                   r.cut_ns, r.floor_ns, r.successor, r.pinned, r.transferred
                            FROM media m LEFT JOIN recording_rollovers r ON r.parent = m.id"
                )
                .unwrap()
                .query_map([], |r| Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, Option<i64>>(4)?,
                    r.get::<_, Option<i64>>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<i64>>(7)?,
                    r.get::<_, Option<i64>>(8)?,
                )))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap(),
                transport.state(),
                transport.notices(),
            );
            (rows.len() == 2).then_some(rows)
        });
        let (first, next) = (adjacent[0], adjacent[1]);
        assert_eq!(first.1, next.1);
        for (part, _, start, end) in adjacent {
            assert!(end - start <= 5_000_000_000);
            archived_file(&fixture, part, true);
        }
        let mut owned = std::collections::HashSet::new();
        let captured = detector.state.lock().unwrap().captured_aac.clone().unwrap();
        check_archive_markers(&fixture, first.0, first.2, &captured, &mut owned);
        check_archive_markers(&fixture, next.0, next.2, &captured, &mut owned);
        for stream in ["v:0", "a:0"] {
            let previous_end = first.2 + archive_packet_span(&fixture, first.0, stream).1;
            let successor_start = next.2 + archive_packet_span(&fixture, next.0, stream).0;
            assert!(previous_end <= successor_start + 25_000);
            if slots == 2 {
                assert!(successor_start - previous_end <= 25_000);
            }
        }
        let (floor, tentative, report) = archive_query(|| {
            db.query_row(
                "SELECT r.floor_ns, r.cut_ns, o.capture_coverage FROM recording_rollovers r
             JOIN media m ON m.id = r.successor JOIN recording_outcomes o ON o.media = m.id
             WHERE m.part = ?",
                [next.0],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, Vec<u8>>(2)?,
                    ))
                },
            )
        });
        let coverage: crate::recording::ArchiveCoverage = serde_json::from_slice(&report).unwrap();
        assert_eq!(coverage.selected_ns.start, floor);
        if slots == 1 {
            assert!(tentative - floor >= 500_000_000);
            let video_start = next.2 + archive_packet_span(&fixture, next.0, "v:0").0;
            assert!(
                video_start.abs_diff(floor) <= 25_000,
                "retained GOP must fill the resume floor"
            );
            // The recovered GOP can move the cap ahead of all remaining live
            // footage. In that case the measured gap belongs to the final drain.
            let (part, origin, report) = if coverage
                .missing_video_ns
                .iter()
                .any(|range| range.end - range.start >= 500_000_000)
            {
                (next.0, next.2, coverage)
            } else {
                let deadline = Instant::now() + ARCHIVE_WAIT;
                let (part, origin, bytes) =
                    eventually_within(ARCHIVE_WAIT + Duration::from_secs(1), || {
                        let row = db
                            .query_row(
                                "SELECT m.part, o.start_ns, o.capture_coverage FROM media m
                         JOIN event_parts p ON p.id = m.part
                         JOIN recording_outcomes o ON o.media = m.id
                         WHERE m.phase = 'ready' AND m.part > ?1 AND p.incident_id = ?2
                         ORDER BY m.part LIMIT 1",
                                (next.0, next.1),
                                |r| {
                                    Ok((
                                        r.get::<_, i64>(0)?,
                                        r.get::<_, i64>(1)?,
                                        r.get::<_, Vec<u8>>(2)?,
                                    ))
                                },
                            )
                            .ok();
                        assert!(
                            row.is_some() || Instant::now() < deadline,
                            "gap state: {:?}, coverage: {coverage:?}, status: {:?}, notices: {:?}",
                            archive_rollover_state(&db),
                            transport.state(),
                            transport.notices()
                        );
                        row
                    });
                (part, origin, serde_json::from_slice(&bytes).unwrap())
            };
            let mut expected_from = report.selected_ns.start;
            let mut expected = None;
            let mut packets = archive_packets(&fixture, part, "v:0");
            packets.sort_by_key(|packet| packet.start);
            for packet in packets {
                let start = origin + packet.start;
                if start - expected_from >= 500_000_000 {
                    expected = Some(expected_from..start);
                    break;
                }
                expected_from = expected_from.max(origin + packet.end);
            }
            let expected = expected
                .or_else(|| {
                    (report.selected_ns.end - expected_from >= 500_000_000)
                        .then_some(expected_from..report.selected_ns.end)
                })
                .expect("evicted capture-clock coverage");
            let lost = report
                .missing_video_ns
                .iter()
                .find(|range| range.end - range.start >= 500_000_000)
                .expect("evicted GOP range");
            assert!(lost.start.abs_diff(expected.start) <= 25_000);
            assert!(lost.end.abs_diff(expected.end) <= 25_000);
        }
        service.shutdown().unwrap();
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_retries_accepted_install_on_the_open_store() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(false, 5, 1);
    let mut store = MediaStorage::open(&settings).unwrap();
    let (failed, install_failure) = mpsc::channel();
    let failure_db = fixture.connect();
    store.force_next_archive_probe_cut();
    store.fail_next_rollover_install = Some(Box::new(move || {
        let accepted = archive_query(|| {
            failure_db.query_row(
                "SELECT m.id, m.part, r.floor_ns FROM media m
                 JOIN recording_rollovers r ON r.parent = m.id WHERE m.phase = 'publishing'",
                [],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                },
            )
        });
        failed.send(accepted).unwrap();
    }));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, Arc::new(Mutex::new(store)), detector.clone());
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=7 {
        archive_activity(&detector, &effects, second);
    }
    let (media, part, floor) = install_failure.recv_timeout(ARCHIVE_WAIT).unwrap();
    let db = fixture.connect();
    let successor_ready = || {
        db.query_row(
            "SELECT r.floor_ns FROM recording_rollovers r JOIN media m ON m.id = r.parent
             JOIN media n ON n.id = r.successor JOIN event_parts p ON p.id = m.part
             JOIN event_parts q ON q.id = n.part AND q.incident_id = p.incident_id
             WHERE m.id = ?1 AND m.part = ?2 AND m.phase = 'ready' AND n.replay_source_bytes > 0",
            (media, part),
            |r| r.get::<_, i64>(0),
        )
    };
    for second in 8..=15 {
        archive_activity(&detector, &effects, second);
        if successor_ready().is_ok() {
            break;
        }
    }
    assert_eq!(
        eventually_within(ARCHIVE_WAIT, || successor_ready().ok()),
        floor
    );
    archived_file(&fixture, part, false);
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_reopens_after_final_name_conflict_or_loss() {
    let _capture = real_time_archive_fixture();
    for foreign_install in [true, false] {
        let fixture = Fixture::new();
        let settings = || fixture.archive_settings_with_bounds(false, 5, 2);
        let mut store = MediaStorage::open(&settings()).unwrap();
        store.force_next_archive_probe_cut();
        let original = fixture.0.join("recordings/part-1.mp4");
        let (entered, wait) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        let stall = Box::new({
            let original = original.clone();
            move || {
                if foreign_install {
                    fs::write(&original, b"foreign").unwrap();
                }
                entered.send(()).unwrap();
                let _ = stalled.recv_timeout(ARCHIVE_WAIT);
            }
        });
        if foreign_install {
            store.fail_next_rollover_install = Some(stall);
        } else {
            store.stall_rollover_install_check = Some(stall);
        }
        let effects = Effects::default();
        let detector = TestSource::new(effects.clone(), None);
        let service =
            archived_fixture_service(settings(), Arc::new(Mutex::new(store)), detector.clone());
        let transport = Transport(service.control());
        transport.intent(Command::Arm, DesiredState::Armed);
        effects.wait("archive-open");
        detector.gray(0, 1, 0, true);
        transport.actual(ActualState::Armed);
        detector.trigger(400, 1, 160);
        for second in 1..=8 {
            archive_activity(&detector, &effects, second);
        }
        wait.recv_timeout(ARCHIVE_WAIT).unwrap();
        let db = fixture.connect();
        let (floor, cut, successor, incident, phase): (i64, i64, i64, i64, String) =
            archive_query(|| {
                db.query_row(
                    "SELECT r.floor_ns, r.cut_ns, n.part, p.incident_id, m.phase
                 FROM recording_rollovers r JOIN media m ON m.id = r.parent
                 JOIN media n ON n.id = r.successor JOIN event_parts p ON p.id = n.part
                 WHERE r.parent = 1",
                    [],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )
            });
        assert_eq!(
            phase,
            if foreign_install {
                "publishing"
            } else {
                "ready"
            }
        );
        assert!(floor < cut, "{floor} should precede {cut}");
        let journal = eventually_within(ARCHIVE_WAIT, || {
            archive_checkpoint_journal(&fixture, &db, successor)
                .filter(|journal| journal.contains(" h264-idr "))
        });
        let jobs = || {
            archive_query(|| {
                db.prepare(
                "SELECT id FROM media_jobs WHERE media_key = 1 AND attempt_count = 0 ORDER BY id",
            )?
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()
            })
        };
        let accepted_jobs = jobs();
        assert_eq!(accepted_jobs.len(), 2);
        service.control().request_shutdown();
        release.send(()).unwrap();
        service.shutdown().unwrap();
        if !foreign_install {
            fs::remove_file(&original).unwrap();
        }

        let store = Arc::new(Mutex::new(MediaStorage::open(&settings()).unwrap()));
        let (_, mut publisher) = recording::ports(Arc::new(settings()), store, false);
        let shutdown = AtomicBool::new(false);
        let coverage = eventually_within(ARCHIVE_WAIT, || {
            publisher.publish_next(&shutdown);
            let coverage = publisher.take_coverage();
            let ready = publisher.take_ready_event(&shutdown)?;
            assert_eq!(ready.incident.id.get(), incident);
            db.query_row(
                "SELECT 1 FROM media WHERE part = ? AND phase = 'ready'",
                [successor],
                |row| row.get::<_, i64>(0),
            )
            .ok()?;
            Some(coverage.unwrap())
        });
        archived_file(&fixture, successor, false);
        assert_eq!(jobs(), accepted_jobs);
        if foreign_install {
            assert_eq!(fs::read(&original).unwrap(), b"foreign");
            let (remaining, retired): (i64, i64) = db.query_row(
                "SELECT (SELECT count(*) FROM event_parts WHERE incident_id = ?1),
                        (SELECT count(*) FROM media_jobs WHERE media_key = 1 AND expiry = 'retired')",
                [incident], |row| Ok((row.get(0)?, row.get(1)?)),
            ).unwrap();
            assert_eq!((remaining, retired), (1, 2));
            assert!(archive_packet_span(&fixture, successor, "v:0").1 > 0);
        } else {
            assert_eq!(coverage.selected_ns.start, floor);
            let first_video: i64 = journal
                .lines()
                .find(|line| line.contains(" h264-idr "))
                .unwrap()
                .split_ascii_whitespace()
                .nth(7)
                .unwrap()
                .parse()
                .unwrap();
            assert!(first_video >= cut);
            assert_eq!(
                coverage.missing_video_ns.first(),
                Some(&(floor..first_video))
            );
        }
    }
}

// Use the original capture journal for source coverage and the muxed packets
// to identify which frames and AAC units actually made it into the successor.
fn recovered_track_gaps(
    journal: &str,
    packets: &[std::ops::Range<i64>],
    video: bool,
    origin: i64,
    window: std::ops::Range<i64>,
) -> Vec<std::ops::Range<i64>> {
    let second = 1_000_000_000;
    let rate = if video { 10 } else { 16_000 };
    let rounded_tick = |at| (at * rate + second / 2) / second;
    let ticks: std::collections::BTreeSet<_> = packets
        .iter()
        .map(|packet| {
            if video {
                rounded_tick(origin + packet.start)
            } else {
                // AAC packet PTS is already relative to the rounded sample origin.
                rounded_tick(origin) + rounded_tick(packet.start)
            }
        })
        .collect();
    let mut spans = Vec::new();
    for line in journal.lines() {
        let fields: Vec<_> = line.split_ascii_whitespace().collect();
        if fields.first() != Some(&"intent") {
            continue;
        }
        let number = |index: usize| fields[index].parse::<i64>().unwrap();
        let kind = fields[9];
        if video && kind != "h264-idr"
            || !video && (kind != "aac-lc" || number(12) != 0 || number(13) != 0)
        {
            continue;
        }
        let first = rounded_tick(number(4));
        let end = if video {
            let count = number(13);
            let mut retained = ticks.range(first..first + count).copied();
            let Some(first_frame) = retained.next() else {
                continue;
            };
            assert_eq!(first_frame, first);
            let mut end = first + 1;
            for frame in retained {
                assert_eq!(frame, end);
                end += 1;
            }
            end
        } else if ticks.contains(&first) {
            first + 1024
        } else {
            continue;
        };
        let start = number(7).max(window.start);
        let end = number(8)
            .min((end * second + rate / 2) / rate)
            .min(window.end);
        if start < end {
            spans.push(start..end);
        }
    }
    spans.sort_unstable_by_key(|span| span.start);
    let mut cursor = window.start;
    let mut gaps = Vec::new();
    for span in spans {
        if cursor < span.start {
            gaps.push(cursor..span.start);
        }
        cursor = cursor.max(span.end);
    }
    if cursor < window.end {
        gaps.push(cursor..window.end);
    }
    gaps
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_reopens_after_real_drain_growth_refusal() {
    let _capture = real_time_archive_fixture();
    use crate::storage::{MediaError, MediaProducer, RecordingLimits};

    for (playable, reject_successor) in [(true, false), (true, true), (false, false)] {
        let fixture = Fixture::new();
        let settings = || fixture.archive_settings_with_bounds(true, 12, 1);
        let store = Arc::new(Mutex::new(MediaStorage::open(&settings()).unwrap()));
        let effects = Effects::default();
        let detector = TestSource::new(effects.clone(), None);
        detector.state.lock().unwrap().captured_aac = Some(Vec::new());
        let service = archived_fixture_service(settings(), Arc::clone(&store), detector.clone());
        let transport = Transport(service.control());
        let (entered, waiting) = mpsc::channel();
        let (proceed, release) = mpsc::channel();
        let (binding_entered, binding_waiting) = mpsc::channel();
        let (bind, binding_release) = mpsc::channel();
        {
            let mut store = store.lock().unwrap();
            store.stall_next_seal(move || {
                entered.send(()).unwrap();
                let _ = release.recv_timeout(ARCHIVE_WAIT);
            });
            store.stall_next_rollover_binding(move || {
                binding_entered.send(()).unwrap();
                let _ = binding_release.recv_timeout(ARCHIVE_WAIT);
            });
            store.limit_next_rollover(RecordingLimits {
                source: 16,
                output: 1_048_576,
                journal_fragments: 512,
                journal_terminal: 256,
            });
        }
        transport.intent(Command::Arm, DesiredState::Armed);
        effects.wait("archive-open");
        detector.gray(0, 1, 0, true);
        transport.actual(ActualState::Armed);
        detector.trigger(400, 1, 160);
        for second in 1..=4 {
            archive_activity(&detector, &effects, second);
        }
        detector.gray(4800, 1, 40, true);
        detector.gray(5500, 1, 40, true);
        waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
        let media = store.lock().unwrap().writers_after(None).unwrap()[0];
        let producer = MediaProducer::new(&store);
        let allocation = producer.rollover_allocation(media).unwrap();
        if playable {
            store.lock().unwrap().force_next_archive_probe_cut();
        } else {
            store.lock().unwrap().reject_archive_probe(media);
        }
        proceed.send(()).unwrap();
        binding_waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
        let original = fixture.0.join("recordings/part-1.mp4");
        let before = if playable {
            Some(fs::read(&original).unwrap())
        } else {
            assert!(!original.exists());
            None
        };
        store.lock().unwrap().withhold_archive_headroom();
        bind.send(()).unwrap();

        let db = fixture.connect();
        eventually_within(ARCHIVE_WAIT, || {
            db.query_row(
                "SELECT r.successor_end_ns IS NOT NULL AND m.source_bytes = 16
                      AND m.replay_source_bytes = 0 AND r.pinned = 1
                 FROM recording_rollovers r JOIN media m ON m.id = r.successor WHERE r.parent = 1",
                [],
                |r| r.get::<_, bool>(0),
            )
            .ok()
            .filter(|&refused| refused)
        });
        if playable && !reject_successor {
            eventually_within(ARCHIVE_WAIT, || {
                match producer.retire_at(media, clock_ms() + 31 * 86_400_000) {
                    Err(MediaError::Unavailable | MediaError::State(StorageError::Busy)) => {}
                    result => panic!("unexpected pinned retirement {result:?}"),
                }
                db.query_row(
                    "SELECT count(*) FROM media_jobs WHERE media_key = 1
                     AND expiry = 'retention' AND notice_pending = 1",
                    [],
                    |r| r.get::<_, i64>(0),
                )
                .ok()
                .filter(|&notices| notices == 2)
            });
        }
        let successor = producer
            .rollover(media)
            .unwrap()
            .unwrap()
            .successor
            .unwrap();
        let next = producer.rollover_allocation(successor).unwrap();
        let floor = producer.resume_floor(media).unwrap().unwrap();
        let journal = archive_checkpoint_journal(&fixture, &db, 1).unwrap();
        if playable {
            let (end, cut): (i64, i64) = db
                .query_row(
                    "SELECT end_ns, selection_limit FROM recording_outcomes WHERE media = 1",
                    [],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(floor, end.min(cut));
        } else {
            let selected_start = journal
                .split_ascii_whitespace()
                .nth(4)
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert_eq!(floor, selected_start);
        }
        service.shutdown().unwrap();
        drop(store);

        let store = Arc::new(Mutex::new(MediaStorage::open(&settings()).unwrap()));
        if reject_successor {
            store.lock().unwrap().reject_archive_probe(next.media);
        }
        let ready_part = if reject_successor { 3 } else { 2 };
        let (_, mut publisher) = recording::ports(Arc::new(settings()), Arc::clone(&store), false);
        let shutdown = AtomicBool::new(false);
        let coverage = eventually_within(ARCHIVE_WAIT, || {
            publisher.publish_next(&shutdown);
            let coverage = publisher.take_coverage();
            let ready = publisher.take_ready_event(&shutdown)?;
            let part = db
                .query_row(
                    "SELECT part FROM media WHERE part = ? AND phase = 'ready'",
                    [ready_part],
                    |r| r.get::<_, i64>(0),
                )
                .ok()?;
            assert_eq!(part, ready_part);
            assert_eq!(ready.incident.id, allocation.part.incident);
            Some(coverage.expect("publication reports recovered coverage"))
        });
        let producer = MediaProducer::new(&store);
        assert_eq!(next.part.incident, allocation.part.incident);
        if reject_successor {
            assert_eq!(
                db.query_row("SELECT count(*) FROM event_parts WHERE id = 2", [], |r| r
                    .get::<_, i64>(
                    0
                ))
                .unwrap(),
                0
            );
        } else {
            assert_eq!(producer.rollover_allocation(next.media).unwrap(), next);
        }
        let incident = archive_query(|| {
            db.query_row(
                "SELECT incident_id FROM event_parts WHERE id = ?",
                [ready_part],
                |r| r.get::<_, i64>(0),
            )
        });
        assert_eq!(incident, allocation.part.incident.get());
        assert!(!fixture.0.join("recordings/media-1.journal").exists());
        archived_file(&fixture, ready_part, true);
        let (start, stop, end): (i64, i64, i64) = db
            .query_row(
                "SELECT start_ns, selection_limit, end_ns FROM recording_outcomes WHERE media = ?",
                [ready_part],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert!(stop <= 5_500_000_000 && end <= 5_500_020_000);
        if !reject_successor {
            let window = floor..5_500_000_000;
            assert_eq!(coverage.selected_ns, window);
            for (video, stream, gaps) in [
                (true, "v:0", &coverage.missing_video_ns),
                (false, "a:0", &coverage.missing_audio_ns),
            ] {
                let packets = archive_packets(&fixture, ready_part, stream);
                let expected =
                    recovered_track_gaps(&journal, &packets, video, start, window.clone());
                if expected.is_empty() {
                    assert!(gaps.is_empty(), "{stream} is fully covered");
                } else {
                    assert_eq!(
                        *gaps, expected,
                        "{stream}, playable predecessor: {playable}"
                    );
                }
            }
        }
        assert!(!fixture.0.join("recordings/media-1.stage").exists());
        let captured = detector.state.lock().unwrap().captured_aac.clone().unwrap();
        let mut owned = std::collections::HashSet::new();
        if let Some(before) = before {
            assert_eq!(fs::read(&original).unwrap(), before);
            let origin = db
                .query_row(
                    "SELECT start_ns FROM recording_outcomes WHERE media = 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            check_archive_markers(&fixture, 1, origin, &captured, &mut owned);
            let expired: i64 = db
                .query_row(
                    "SELECT count(*) FROM media_jobs WHERE media_key = 1 AND expiry = 'retention'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(expired, if reject_successor { 0 } else { 2 });
            let held: i64 = db
                .query_row(
                    "SELECT count(*) FROM pending_preview_intents WHERE incident = 1",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(held, 2);
        }
        check_archive_markers(&fixture, ready_part, start, &captured, &mut owned);
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_stabilization_cancels_the_old_incident_retry() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(true, 5, 1);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
    let transport = Transport(service.control());
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    store.lock().unwrap().stall_next_seal(move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    });
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=7 {
        archive_activity(&detector, &effects, second);
    }
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    transport.actual(ActualState::Armed);
    detector.gray(8000, 1, 40, true);
    let mut blocker = fixture.connect();
    let write_lock = blocker
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    detector.gray(8500, 1, 40, true);
    eventually_within(ARCHIVE_WAIT, || {
        transport
            .notices()
            .iter()
            .any(|notice| {
                notice.notice == Notice::RecordingWriteFailed(RecordingWriteError::ArchiveWrite)
            })
            .then_some(())
    });
    assert_eq!(
        write_lock
            .query_row(
                "SELECT m.recording_stop_ns, r.pinned, r.transferred
                 FROM media m JOIN recording_rollovers r ON r.parent = m.id WHERE m.id = 1",
                [],
                |row| Ok((
                    row.get::<_, Option<i64>>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, bool>(2)?
                )),
            )
            .unwrap(),
        (None, true, false)
    );
    detector.gray(9000, 1, 40, true);
    write_lock.commit().unwrap();
    let db = fixture.connect();
    let stop = 8_500_000_000;
    eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT recording_stop_ns FROM media WHERE id = 1",
            [],
            |r| r.get::<_, Option<i64>>(0),
        )
        .ok()
        .flatten()
        .filter(|&saved| saved == stop)
    });
    proceed.send(()).unwrap();
    let (part, origin, coverage) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT m.part, o.start_ns, o.capture_coverage FROM media m
             JOIN event_parts p ON p.id = m.part
             JOIN recording_outcomes o ON o.media = m.id
             WHERE p.incident_id = 1 AND m.phase = 'ready'
               AND NOT EXISTS (SELECT 1 FROM recording_rollovers WHERE parent = 1 AND pinned)
               AND NOT EXISTS (
                   SELECT 1 FROM media pending JOIN event_parts part ON part.id = pending.part
                   WHERE part.incident_id = 1 AND pending.phase != 'ready'
               )
             ORDER BY m.part DESC LIMIT 1",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            },
        )
        .ok()
        .map(|(part, origin, bytes)| {
            let coverage: crate::recording::ArchiveCoverage =
                serde_json::from_slice(&bytes).unwrap();
            (part, origin, coverage)
        })
    });
    assert_eq!(coverage.selected_ns.end, stop);
    for (stream, missing) in [
        ("v:0", coverage.missing_video_ns),
        ("a:0", coverage.missing_audio_ns),
    ] {
        let playable_end = origin + archive_packet_span(&fixture, part, stream).1;
        let gap = missing.last().expect("uncovered tail at the fixed stop");
        assert!(
            gap.start.abs_diff(playable_end) <= 25_000,
            "{stream}: {gap:?}"
        );
        assert_eq!(gap.end, stop);
    }
    let second = effects.count("capture-video").max(9) + 1;
    detector.trigger(second as u64 * 1000, 1, 200);
    for second in second + 1..=second + 3 {
        archive_activity(&detector, &effects, second);
    }
    eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT count(DISTINCT incident_id) FROM event_parts",
            [],
            |r| r.get::<_, i64>(0),
        )
        .ok()
        .filter(|&count| count == 2)
    });
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_keeps_aac_refused_inside_a_gop() {
    rollover_keeps_boundary_aac(2);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_keeps_boundary_aac_while_waiting_for_one_slot() {
    rollover_keeps_boundary_aac(1);
}

fn rollover_keeps_boundary_aac(slots: u32) {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let cap = if slots == 1 { 20 } else { 12 };
    let settings = fixture.archive_settings_with_bounds(true, cap, slots);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    store.lock().unwrap().initial_archive_journal_limit = Some(4_300);
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    detector.state.lock().unwrap().captured_aac = Some(Vec::new());
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    store.lock().unwrap().stall_next_seal(move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    });
    let service = archived_fixture_service(settings, store, detector.clone());
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=5 {
        archive_activity(&detector, &effects, second);
    }
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    let db = fixture.connect();
    let last_second = if slots == 1 {
        // Keep capture active past the history cutoff while the stalled
        // predecessor still holds the only writer slot.
        for second in 6..=15 {
            archive_activity(&detector, &effects, second);
        }
        assert_eq!(
            archive_query(|| db.query_row(
                "SELECT m.phase, r.successor FROM media m
                 JOIN recording_rollovers r ON r.parent = m.id WHERE m.part = 1",
                [],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?)),
            )),
            ("writing".into(), None),
        );
        proceed.send(()).unwrap();
        15
    } else {
        5
    };
    eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT replay_source_bytes FROM media WHERE part = 2 AND replay_source_bytes > 0",
            [],
            |r| r.get::<_, i64>(0),
        )
        .ok()
    });
    if slots != 1 {
        proceed.send(()).unwrap();
    }
    detector.gray(last_second * 1000 + 800, 1, 40, true);
    detector.gray(last_second * 1000 + 1500, 1, 40, true);
    let (cut, floor, first, second) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT r.cut_ns, r.floor_ns, first.start_ns, second.start_ns
             FROM recording_rollovers r JOIN recording_outcomes first ON first.media = r.parent
             JOIN recording_outcomes second ON second.media = r.successor
             JOIN media m ON m.id = r.successor WHERE r.parent = 1 AND m.phase = 'ready'",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            },
        )
        .ok()
    });
    assert!(
        cut < 3_000_000_000,
        "pressure cut {cut}, resume floor {floor}"
    );
    let captured = detector.state.lock().unwrap().captured_aac.clone().unwrap();
    let mut owned = std::collections::HashSet::new();
    check_archive_markers(&fixture, 1, first, &captured, &mut owned);
    check_archive_markers(&fixture, 2, second, &captured, &mut owned);
    assert!(
        captured
            .iter()
            .any(|(at, _)| (floor + 400_000_000..floor + 800_000_000).contains(at))
    );
    let near_cut = captured
        .iter()
        .filter(|(at, _)| (floor - 100_000_000..floor + 800_000_000).contains(at));
    for (at, _) in near_cut {
        assert!(
            owned.contains(at),
            "captured AAC at {at} lost near the pressure floor {floor}, origins {first} {second}, neighboring packets {:?}",
            captured
                .iter()
                .filter(|(at, _)| (floor - 100_000_000..floor + 800_000_000).contains(at))
                .map(|(at, _)| (*at, owned.contains(at)))
                .collect::<Vec<_>>()
        );
    }
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_reports_asynchronous_seal_failure() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(false, 12, 1);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
    let transport = Transport(service.control());
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    store.lock().unwrap().stall_next_seal(move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    });
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=3 {
        archive_activity(&detector, &effects, second);
    }
    detector.gray(3800, 1, 40, true);
    detector.gray(4500, 1, 40, true);
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    transport.actual(ActualState::Armed);
    store
        .lock()
        .unwrap()
        .fail_next_handoff_journal_sync(libc::EIO);
    proceed.send(()).unwrap();
    transport
        .wait_state(|state| state.lifecycle.last_media_failure == Some(MediaFailure::Finalization));
    assert!(
        transport
            .notices()
            .iter()
            .any(|entry| { entry.notice == Notice::MediaFailed(MediaFailure::Finalization) })
    );
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_requalifies_after_a_terminal_parent() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(false, 5, 1);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    store.lock().unwrap().stall_rollover_install_check = Some(Box::new(move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    }));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, store, detector.clone());
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=7 {
        archive_activity(&detector, &effects, second);
    }
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    fs::remove_file(fixture.0.join("recordings/part-1.mp4")).unwrap();
    proceed.send(()).unwrap();
    let db = fixture.connect();
    for second in 8..=11 {
        archive_activity(&detector, &effects, second);
    }
    eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT r.successor IS NULL AND r.pinned = 0 AND EXISTS (
                 SELECT 1 FROM event_parts p JOIN media m ON m.part = p.id
                 WHERE p.incident_id = 2 AND m.replay_source_bytes > 0
             ) FROM recording_rollovers r WHERE r.parent = 1",
            [],
            |r| r.get::<_, bool>(0),
        )
        .ok()
        .filter(|&progress| progress)
    });
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_requalifies_active_capture_after_camera_reopen() {
    let _capture = real_time_archive_fixture();
    for initializing in [false, true] {
        requalify_archive_after_camera_reopen(initializing);
    }
}

fn requalify_archive_after_camera_reopen(initializing: bool) {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(false, 5, 3);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    let stall = move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    };
    if initializing {
        store.lock().unwrap().stall_next_successor_init(stall);
    } else {
        store.lock().unwrap().stall_next_rollover_binding(stall);
    }
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, store, detector.clone());
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=7 {
        archive_activity(&detector, &effects, second);
    }
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    detector.event(
        Source::Camera,
        track(TrackState::Reopening, 1),
        EventKind::Reopening { attempt: 1 },
    );
    transport.wait_state(|state| state.camera == TrackState::Reopening);
    detector.event(
        Source::Camera,
        track(TrackState::Running, 2),
        EventKind::Recovered,
    );
    detector.gray(7700, 2, 200, true);
    if initializing {
        proceed.send(()).unwrap();
    }
    let db = fixture.connect();
    eventually(|| {
        db.query_row(
            "SELECT count(*) FROM event_parts WHERE incident_id = 2",
            [],
            |r| r.get::<_, i64>(0),
        )
        .ok()
        .filter(|&count| count > 0)
    });
    if !initializing {
        proceed.send(()).unwrap();
    }
    for second in 8..=11 {
        eventually_within(ARCHIVE_WAIT, || {
            (effects.count("capture-video") >= second).then_some(())
        });
        detector.gray(second as u64 * 1000, 2, 200, true);
        detector.gray(second as u64 * 1000 + 400, 2, 40, true);
    }
    eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT count(*) FROM event_parts p JOIN media m ON m.part = p.id
             WHERE p.incident_id = 2 AND m.replay_source_bytes > 0",
            [],
            |r| r.get::<_, i64>(0),
        )
        .ok()
        .filter(|&count| count > 0)
    });
    service.shutdown().unwrap();
}

fn sealed_rollover_with_pending_stop(
    settings: &Settings,
    stop: i64,
) -> (Arc<Mutex<MediaStorage>>, crate::storage::MediaId) {
    use crate::storage::{ArchiveParent, MediaProducer, RecordingLimits, RecordingStart};
    use std::io::Write;

    let store = Arc::new(Mutex::new(MediaStorage::open(settings).unwrap()));
    let producer = MediaProducer::new(&store);
    let allocation = producer
        .reserve_handoff(
            RecordingStart::Incident { triggered_at_ms: 1 },
            RecordingLimits {
                source: 16,
                output: 16,
                journal_fragments: 512,
                journal_terminal: 256,
            },
            1,
        )
        .unwrap();
    let id = allocation.media;
    let mut grant = producer.open_handoff_writer(id).unwrap();
    let (source, _, journal) = grant.files();
    source.write_all(b"checkpoint").unwrap();
    source.sync_all().unwrap();
    journal.write_all(b"journal").unwrap();
    journal.sync_all().unwrap();
    grant.commit_prefixes().unwrap();
    grant.seal_handoff(b"end 900000000\n").unwrap();
    drop(grant);
    producer
        .prepare_rollover(ArchiveParent {
            allocation,
            cut: 900_000_000,
        })
        .unwrap();
    store.lock().unwrap().queue_rollover_stop(id, stop);
    (store, id)
}

#[test]
fn quiet_preview_tail_keeps_the_original_stop_when_capture_is_released() {
    check_quiet_preview_tail(false, false);
}

#[test]
fn quiet_preview_tail_closes_during_same_generation_camera_reopening() {
    check_quiet_preview_tail(true, false);
}

#[test]
fn quiet_preview_tail_seals_after_permanent_mark_failure() {
    check_quiet_preview_tail(false, true);
}

fn check_quiet_preview_tail(reopening: bool, refuse_mark: bool) {
    use crate::config::PREVIEW_SECONDS;

    let fixture = Fixture::new();
    let settings = Arc::new(fixture.archive_settings_with_bounds(false, 5, 1));
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let (mut recorder, publisher) =
        recording::ports(Arc::clone(&settings), Arc::clone(&store), true);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("expected acquisition");
    };
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(id)) = core.start_recording() else {
        panic!("expected recording");
    };

    let trigger = Duration::from_secs(1);
    let quiet = Duration::from_secs(2);
    let end = trigger + Duration::from_secs(PREVIEW_SECONDS.into());
    let epoch = CaptureEpoch::sample(if reopening {
        end + Duration::from_secs(1)
    } else {
        quiet
    });
    let selection = Arc::new(SelectionClock::default());
    selection.generation.store(1, Ordering::Release);
    selection.advance(quiet);
    recorder.begin_session(session, epoch, Duration::ZERO, Arc::clone(&selection));
    let shutdown = AtomicBool::new(false);
    assert_eq!(
        recorder.start(id, trigger, &shutdown),
        RecorderStart::Started
    );

    recorder.prepare_seal(quiet, false);
    assert_eq!(recorder.finalize(id), EffectOutcome::Succeeded);
    let db = fixture.connect();
    if refuse_mark {
        db.execute_batch(
            "CREATE TRIGGER reject_tail BEFORE UPDATE OF live_preview_tail ON media
             BEGIN SELECT RAISE(FAIL, 'refuse detached mark'); END;",
        )
        .unwrap();
    }
    let lost_at = quiet + Duration::from_millis(100);
    if reopening {
        selection.observe_camera(
            Some(track(TrackState::Running, 1)),
            track(TrackState::Reopening, 1),
            || lost_at,
        );
        assert_eq!(selection.generation.load(Ordering::Acquire), 1);
    }
    recorder.poll().unwrap();
    let archived = || -> (bool, i64, Option<i64>) {
        db.query_row(
            "SELECT live_preview_tail, recording_stop_ns, seal_bytes FROM media",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
    };
    let shutdown_at = recording::capture_ns(epoch.elapsed());
    // Preview storage work runs on the archive owner and applies on polls.
    if !reopening && !refuse_mark {
        eventually(|| {
            recorder.poll().unwrap();
            archived().0.then_some(())
        });
        assert_eq!(archived(), (true, recording::capture_ns(quiet), Some(0)));
        recorder.release(session);
    }
    let (sealed_id, _, outcome) = eventually(|| {
        recorder.poll().unwrap();
        recorder.take_seal_settlement()
    });
    assert_eq!(sealed_id, id);
    if refuse_mark {
        assert_eq!(outcome, EffectOutcome::Failed);
    } else {
        assert_eq!(outcome, EffectOutcome::Succeeded);
    }
    flush_preview_closures(&store).unwrap();
    let (closed, interrupted, audio_at_close): (i64, bool, bool) = db
        .query_row(
            "SELECT closed_ns, interrupted, audio_at_close FROM owned_preview_requests",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    if reopening {
        assert_eq!(closed, recording::capture_ns(lost_at));
    } else if refuse_mark {
        assert_eq!(closed, recording::capture_ns(quiet));
    } else {
        assert!(closed >= shutdown_at && closed < recording::capture_ns(end));
    }
    assert!(interrupted);
    assert!(!audio_at_close);
    let (detached, stop, seal) = archived();
    assert_eq!(detached, !reopening && !refuse_mark);
    assert!(seal.is_some_and(|bytes| bytes > 0));
    assert_eq!(stop, recording::capture_ns(quiet));

    if refuse_mark {
        db.execute_batch("DROP TRIGGER reject_tail").unwrap();
    }
    drop(db);
    drop(recorder);
    drop(publisher);
    drop(store);
    let _reopened = MediaStorage::open(&settings).unwrap();
    let saved: i64 = fixture
        .connect()
        .query_row("SELECT closed_ns FROM owned_preview_requests", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(saved, closed);
}

#[test]
fn shutdown_retries_busy_rollover_stop_and_preserves_endpoint_on_reopen() {
    use crate::storage::MediaProducer;

    static BUSY: Mutex<Option<mpsc::Sender<()>>> = Mutex::new(None);

    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(false, 5, 1);
    let stop = 1_500_000_000;
    let (store, id) = sealed_rollover_with_pending_stop(&settings, stop);
    let mut db = fixture.connect();
    let lock = db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let (busy, first_write) = mpsc::channel();
    *BUSY.lock().unwrap() = Some(busy);
    store.lock().unwrap().set_test_busy_handler(|_| {
        if let Some(busy) = BUSY.lock().unwrap().take() {
            busy.send(()).unwrap();
        }
        false
    });
    thread::scope(|scope| {
        let shutdown = scope.spawn(|| flush_rollover_stops(&store));
        let busy = first_write.recv_timeout(WAIT);
        lock.commit().unwrap();
        busy.unwrap();
        shutdown.join().unwrap().unwrap();
    });

    drop(store);
    let reopened = Mutex::new(MediaStorage::open(&settings).unwrap());
    let producer = MediaProducer::new(&reopened);
    assert_eq!(producer.requested_recording_stop(id).unwrap(), Some(stop));
}

#[test]
fn shutdown_reports_unwritable_rollover_stop_and_preserves_checkpoint() {
    use crate::storage::MediaProducer;

    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(false, 5, 1);
    let (store, id) = sealed_rollover_with_pending_stop(&settings, 1_500_000_000);
    let producer = MediaProducer::new(&store);
    let before = store.lock().unwrap().recording_state(id).unwrap();
    let db = fixture.connect();
    db.execute_batch(
        "CREATE TRIGGER reject_stop BEFORE UPDATE OF recording_stop_ns ON media
         BEGIN SELECT RAISE(ABORT, 'fixture stop failure'); END;",
    )
    .unwrap();

    let service = Service::with_archive(settings, Arc::clone(&store)).unwrap();
    let transport = Transport(service.control());
    eventually(|| {
        transport
            .notices()
            .iter()
            .any(|notice| {
                notice.notice == Notice::RecordingWriteFailed(RecordingWriteError::ArchiveWrite)
            })
            .then_some(())
    });
    let (finished, result) = mpsc::channel();
    let shutdown = thread::spawn(move || finished.send(service.shutdown()).unwrap());
    let failed = result.recv_timeout(WAIT);
    db.execute_batch("DROP TRIGGER reject_stop").unwrap();
    shutdown.join().unwrap();
    let error = failed
        .unwrap()
        .unwrap_err()
        .downcast::<io::Error>()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("could not save the recording stop")
    );
    let status = store.lock().unwrap().recording_state(id).unwrap();
    assert_eq!(status, before);
    assert_eq!(
        producer.requested_recording_stop(id),
        Err(MediaError::State(StorageError::Busy))
    );
    let stage = producer.begin_retained_handoff(id).unwrap();
    let inputs = stage.inputs().unwrap().unwrap();
    assert_eq!(inputs.source_end, b"checkpoint".len() as u64);
    assert_eq!(inputs.journal_end, b"journal".len() as u64);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn active_rollover_retries_stop_when_the_writer_cannot_seal() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(true, 5, 3);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
    let transport = Transport(service.control());
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    store.lock().unwrap().stall_next_rollover_binding(move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    });
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    // Keep selection advancing through closed GOPs until the writer actually
    // reaches the link stall. Capture and checkpoint progress can lag.
    let mut last_sample = 600;
    eventually_within(ARCHIVE_WAIT, || {
        match waiting.try_recv() {
            Ok(()) => return Some(()),
            Err(mpsc::TryRecvError::Empty) => {}
            Err(mpsc::TryRecvError::Disconnected) => panic!("rollover link stall disconnected"),
        }
        let through = detector.state.lock().unwrap().latest_video_end_ns;
        if let Some(through) = through
            && let Ok(ms) = u64::try_from(through / 1_000_000)
            && ms > last_sample
        {
            detector.gray(ms, 1, 200, true);
            last_sample = ms + 400;
            detector.gray(last_sample, 1, 40, true);
        }
        None
    });
    let id = store.lock().unwrap().writers_after(None).unwrap()[0];
    let producer = crate::storage::MediaProducer::new(&store);
    detector.gray(last_sample + 400, 1, 40, true);
    let mut blocker = fixture.connect();
    let write_lock = blocker
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    let stop = last_sample + 1100;
    detector.gray(stop, 1, 40, true);
    eventually(|| (transport.state().recording == RecordingStatus::Idle).then_some(()));
    proceed.send(()).unwrap();
    eventually_within(ARCHIVE_WAIT, || producer.begin_handoff(id).ok().map(drop));
    assert_eq!(
        write_lock
            .query_row(
                "SELECT recording_stop_ns, handoff_closed_ms, seal_bytes FROM media WHERE id = 1",
                [],
                |r| Ok((
                    r.get::<_, Option<i64>>(0)?,
                    r.get::<_, Option<i64>>(1)?,
                    r.get::<_, i64>(2)?
                )),
            )
            .unwrap(),
        (None, None, 0)
    );
    write_lock.commit().unwrap();
    let db = fixture.connect();
    let (saved, bytes) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT m.recording_stop_ns, o.capture_coverage FROM media m
             JOIN recording_outcomes o ON o.media = m.id
             WHERE m.phase = 'ready'
               AND NOT EXISTS (SELECT 1 FROM recording_rollovers WHERE pinned)
               AND NOT EXISTS (SELECT 1 FROM media WHERE phase != 'ready')
             ORDER BY m.id DESC LIMIT 1",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)),
        )
        .ok()
    });
    assert_eq!(saved, recording::capture_ns(Duration::from_millis(stop)));
    let coverage: crate::recording::ArchiveCoverage = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(coverage.selected_ns.end, saved);
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_stabilizes_while_link_binding_is_stalled() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(true, 5, 3);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
    let transport = Transport(service.control());
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    store.lock().unwrap().stall_next_rollover_binding(move || {
        entered.send(()).unwrap();
        let _ = release.recv_timeout(ARCHIVE_WAIT);
    });
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=7 {
        archive_activity(&detector, &effects, second);
    }
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    detector.gray(8000, 1, 40, true);
    detector.gray(8500, 1, 40, true);
    eventually(|| (transport.state().recording == RecordingStatus::Idle).then_some(()));
    detector.trigger(8800, 1, 200);
    let db = fixture.connect();
    eventually(|| {
        db.query_row(
            "SELECT count(*) FROM event_parts WHERE incident_id = 2",
            [],
            |r| r.get::<_, i64>(0),
        )
        .ok()
        .filter(|&count| count == 1)
    });
    let ticket = manual_ticket(
        &transport,
        ALICE,
        ManualCommand::Capture(ManualKind::Snapshot),
    );
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    eventually(|| match transport.reply(ALICE, Command::Disarm) {
        Reply::Acknowledged(DesiredState::Disarmed) => Some(()),
        Reply::WriteFailed(StorageError::Busy) | Reply::Busy => None,
        result => panic!("unexpected disarm result {result:?}"),
    });
    transport.actual(ActualState::Disarmed);
    effects.wait("scratch-released");
    proceed.send(()).unwrap();
    let (part, origin, stop, coverage) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT p.id, o.start_ns, m.recording_stop_ns, o.capture_coverage
             FROM event_parts p JOIN media m ON m.part = p.id
             JOIN recording_outcomes o ON o.media = m.id
             WHERE p.incident_id = 1 AND m.phase = 'ready'
               AND NOT EXISTS (SELECT 1 FROM recording_rollovers r WHERE r.parent = 1 AND r.pinned)
             ORDER BY p.id DESC LIMIT 1",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, Vec<u8>>(3)?,
                ))
            },
        )
        .ok()
        .and_then(|(part, origin, stop, bytes)| {
            let coverage: crate::recording::ArchiveCoverage =
                serde_json::from_slice(&bytes).unwrap();
            (coverage.selected_ns.end == stop).then_some((part, origin, stop, coverage))
        })
    });
    for (stream, missing) in [
        ("v:0", coverage.missing_video_ns),
        ("a:0", coverage.missing_audio_ns),
    ] {
        let playable_end = origin + archive_packet_span(&fixture, part, stream).1;
        if playable_end + 25_000 < stop {
            let last = missing.last().expect("uncovered tail at the fixed stop");
            assert!(
                last.start.abs_diff(playable_end) <= 25_000,
                "{stream}: {last:?}, decoded tail {playable_end}"
            );
            assert_eq!(last.end, stop);
        }
    }
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_exhausted_middle_journal_allows_later_publication() {
    let _capture = real_time_archive_fixture();
    crate::storage::rollover_full_middle_journal_does_not_stop_later_publication();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_cancelled_initialization_preserves_stop_across_reopen() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = || fixture.archive_settings_with_bounds(true, 12, 2);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings()).unwrap()));
    let (entered, waiting) = mpsc::channel();
    let (proceed, release) = mpsc::channel();
    {
        let mut store = store.lock().unwrap();
        store.initial_archive_journal_limit = Some(4_300);
        store.stall_next_successor_init(move || {
            entered.send(()).unwrap();
            let _ = release.recv_timeout(ARCHIVE_WAIT);
        });
    }
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_service(settings(), Arc::clone(&store), detector.clone());
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    for second in 1..=4 {
        archive_activity(&detector, &effects, second);
    }
    waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
    detector.gray(4800, 1, 40, true);
    detector.gray(5500, 1, 40, true);
    transport.actual(ActualState::Armed);
    // Observe the commit from a separate connection while initialization and
    // the queued closure are still blocked.
    let stop: i64 = fixture
        .connect()
        .query_row(
            "SELECT m.recording_stop_ns FROM media m
         JOIN recording_rollovers r ON r.successor = m.id
         WHERE m.part = 2 AND m.replay_journal_bytes = 0 AND r.pinned = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stop, 5_500_000_000);
    transport.0.request_shutdown();
    proceed.send(()).unwrap();
    service.shutdown().unwrap();
    drop(store);
    let db = fixture.connect();
    let stop: i64 = db
        .query_row(
            "SELECT recording_stop_ns FROM media WHERE part = 2 AND replay_journal_bytes = 0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stop, 5_500_000_000);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings()).unwrap()));
    let service =
        archived_fixture_service(settings(), store, TestSource::new(Effects::default(), None));
    let end = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT o.end_ns FROM recording_outcomes o JOIN media m ON m.id = o.media
             WHERE m.part = 2 AND m.phase = 'ready'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .ok()
    });
    assert!(end <= stop + 20_000);
    archived_file(&fixture, 2, true);
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_releases_capture_during_staging_stalls() {
    let _capture = real_time_archive_fixture();
    for initializing in [true, false] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings_with_bounds(false, 5, 2);
        let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
        let effects = Effects::default();
        let detector = TestSource::new(effects.clone(), None);
        let service = archived_fixture_service(settings, Arc::clone(&store), detector.clone());
        let transport = Transport(service.control());
        let (entered, waiting) = mpsc::channel();
        let (proceed, release) = mpsc::channel();
        let stall = move || {
            entered.send(()).unwrap();
            let _ = release.recv_timeout(ARCHIVE_WAIT);
        };
        if initializing {
            store.lock().unwrap().stall_next_successor_init(stall);
        } else {
            store.lock().unwrap().stall_next_seal(stall);
        }
        transport.intent(Command::Arm, DesiredState::Armed);
        effects.wait("archive-open");
        detector.gray(0, 1, 0, true);
        transport.actual(ActualState::Armed);
        detector.trigger(400, 1, 160);
        for second in 1..=7 {
            archive_activity(&detector, &effects, second);
        }
        waiting.recv_timeout(ARCHIVE_WAIT).unwrap();
        if initializing {
            let db = fixture.connect();
            eventually(|| {
                db.query_row("SELECT seal_bytes FROM media WHERE part = 1", [], |r| {
                    r.get::<_, i64>(0)
                })
                .ok()
                .filter(|&bytes| bytes > 0)
            });
        }
        let ticket = manual_ticket(
            &transport,
            ALICE,
            ManualCommand::Capture(ManualKind::Snapshot),
        );
        assert!(matches!(
            manual_result(ticket, ALICE),
            Ok(ManualReply::Captured(_))
        ));
        eventually(|| match transport.reply(ALICE, Command::Disarm) {
            Reply::Acknowledged(DesiredState::Disarmed) => Some(()),
            Reply::WriteFailed(StorageError::Busy) | Reply::Busy => None,
            result => panic!("unexpected disarm result {result:?}"),
        });
        transport.actual(ActualState::Disarmed);
        effects.wait("scratch-released");
        proceed.send(()).unwrap();
        service.shutdown().unwrap();
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_rollover_keeps_video_only_layout_during_microphone_outage() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_bounds(true, 12, 2);
    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let service = archived_fixture_with_input(
        settings,
        store,
        detector.clone(),
        SyntheticInput {
            audio: crate::camera::SyntheticTrack {
                first_run: Some(Duration::from_millis(2100)),
                ..Default::default()
            },
            audio_reopen_delay: Duration::from_secs(3),
            ..Default::default()
        },
    );
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    let db = fixture.connect();
    // Keep supplying the detector clock while capture reopens and the
    // successor start and journal writes run on their own workers.
    let resumed_av = || {
        archive_checkpoint_journal(&fixture, &db, 3).is_some_and(|journal| {
            journal.lines().any(|line| line.contains(" h264-idr "))
                && journal.lines().any(|line| {
                    line.contains(" aac-lc ")
                        && line.split_ascii_whitespace().nth(3) == Some("2")
                        && line.ends_with(" 0 0")
                })
        }) || archive_query(|| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM media WHERE part = 3 AND phase = 'ready')",
                [],
                |r| r.get(0),
            )
        })
    };
    let mut last_sample = 0;
    let deadline = Instant::now() + ARCHIVE_WAIT;
    eventually_within(ARCHIVE_WAIT + Duration::from_secs(1), || {
        let through = detector.state.lock().unwrap().latest_video_end_ns;
        if let Some(through) = through
            && let Ok(ms) = u64::try_from(through / 1_000_000)
            && ms > last_sample
        {
            detector.gray(ms, 1, 200, true);
            last_sample = ms + 400;
            detector.gray(last_sample, 1, 40, true);
        }
        let committed = last_sample >= 9400 && resumed_av();
        assert!(
            committed || Instant::now() < deadline,
            "microphone state: {:?}, status: {:?}, notices: {:?}",
            archive_rollover_state(&db),
            transport.state(),
            transport.notices()
        );
        committed.then_some(())
    });
    detector.gray(last_sample + 600, 1, 40, true);
    detector.gray(last_sample + 1200, 1, 40, true);
    let deadline = Instant::now() + ARCHIVE_WAIT;
    let adjacent = eventually_within(ARCHIVE_WAIT + Duration::from_secs(1), || {
        let rows = archive_query(|| {
            db.prepare(
                "SELECT m.part, p.incident_id, o.capture_coverage FROM media m
             JOIN event_parts p ON p.id = m.part JOIN recording_outcomes o ON o.media = m.id
             WHERE m.phase = 'ready' ORDER BY m.part LIMIT 3",
            )?
            .query_map([], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, Vec<u8>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()
        });
        assert!(
            rows.len() == 3 || Instant::now() < deadline,
            "microphone publication: {:?}, status: {:?}, notices: {:?}",
            archive_rollover_state(&db),
            transport.state(),
            transport.notices()
        );
        (rows.len() == 3).then_some(rows)
    });
    for ((part, incident, report), audio) in adjacent.iter().zip([true, false, true]) {
        assert_eq!(*incident, adjacent[0].1);
        archived_file(&fixture, *part, audio);
        if !audio {
            let coverage: crate::recording::ArchiveCoverage =
                serde_json::from_slice(report).unwrap();
            assert_eq!(coverage.missing_audio_ns, [coverage.selected_ns]);
        }
    }
    service.shutdown().unwrap();
}

#[test]
fn exact_preview_playback_can_retry_after_sqlite_contention() {
    use std::io::{Read, Write};

    let fixture = Fixture::new();
    let settings = fixture.archive_settings(false);
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = clock_ms();
    let part = store.start_incident(now).unwrap();
    let id = store.begin_preview(part.incident).unwrap();
    store
        .grow(id, 4, 0)
        .unwrap()
        .source
        .write_all(b"clip")
        .unwrap();
    store.publish(id, now, &[]).unwrap();
    let revision = EventMedia {
        event: part.incident,
        kind: EventMediaKind::Preview,
        revision: id.revision(),
    };
    let store = Arc::new(Mutex::new(store));
    let service = archived_fixture_service(
        settings,
        Arc::clone(&store),
        TestSource::new(Effects::default(), None),
    );
    let control = service.control();
    let db = fixture.connect();
    let open = || {
        control
            .open_diagnostic_revision(ALICE, revision)
            .unwrap()
            .wait(WAIT)
            .unwrap()
            .result
    };

    db.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let busy = open();
    db.execute_batch("ROLLBACK").unwrap();
    assert!(matches!(busy, Err(EventError::Busy)));
    let Ok(EventReply::Opened(mut source)) = open() else {
        panic!("same revision should open after the lock is released");
    };
    let mut bytes = Vec::new();
    source.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"clip");
    drop(source);
    store.lock().unwrap().mark_snapshot_unreadable(id);
    assert!(matches!(open(), Err(EventError::MediaRead)));
    service.shutdown().unwrap();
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
    let (_, mut publisher) = recording::ports(Arc::clone(&settings), Arc::clone(&store), false);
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
    let _capture = real_time_archive_fixture();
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
    drop(file);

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
    let has_gap = detector.state.lock().unwrap().omit_second_video;
    if has_gap {
        for second in 1..=4 {
            archive_activity(&detector, effects, second);
        }
    }
    let minimum_gops = if has_gap { 2 } else { 1 };
    let db = fixture.connect();
    let (media, part) = eventually_within(ARCHIVE_WAIT, || {
        let (media, part) = db
            .query_row(
                "SELECT id, part FROM media WHERE handoff = 1 AND replay_source_bytes > 0",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )
            .ok()?;
        (archive_checkpoint_journal(fixture, &db, part)?
            .matches(" h264-idr ")
            .count()
            >= minimum_gops)
            .then_some((media, part))
    });
    let incident = eventually(|| {
        store
            .lock()
            .unwrap()
            .storage()
            .recent_incidents()
            .ok()?
            .into_iter()
            .next()
    });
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

/// A synchronous start that holds the recorder worker, as a legacy adapter
/// may, so manual collection meets real recorder backpressure.
struct BlockingStart<R> {
    inner: R,
    gate: Option<(mpsc::Sender<()>, Receiver<()>)>,
}

impl<R: Recorder> Recorder for BlockingStart<R> {
    fn begin_session(
        &mut self,
        session: SessionId,
        epoch: CaptureEpoch,
        video_wait: Duration,
        selection: Arc<SelectionClock>,
    ) {
        self.inner
            .begin_session(session, epoch, video_wait, selection);
    }

    fn poll(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        self.inner.poll()
    }

    fn prepare_seal(&mut self, through: Duration, interrupted: bool) {
        self.inner.prepare_seal(through, interrupted);
    }

    fn seal_ready(&self) -> bool {
        self.inner.seal_ready()
    }

    fn observe(
        &mut self,
        session: SessionId,
        unit: MediaLease,
    ) -> Result<RecorderInput, RecordingWriteError> {
        self.inner.observe(session, unit)
    }

    fn start(
        &mut self,
        recording: RecordingId,
        triggered_at: Duration,
        cancelled: &AtomicBool,
    ) -> RecorderStart {
        if let Some((entered, gate)) = self.gate.take() {
            entered.send(()).unwrap();
            gate.recv_timeout(WAIT).unwrap();
        }
        self.inner.start(recording, triggered_at, cancelled)
    }

    fn begin_successor(
        &mut self,
        recording: RecordingId,
        triggered_at: Duration,
        parent: crate::storage::RecordingAllocation,
        cut: Duration,
        cancelled: &AtomicBool,
    ) -> Option<RecorderStart> {
        self.inner
            .begin_successor(recording, triggered_at, parent, cut, cancelled)
    }

    fn poll_start(&mut self, cancelled: bool) -> StartProgress {
        self.inner.poll_start(cancelled)
    }

    fn confirm_start(&mut self) {
        self.inner.confirm_start();
    }

    fn take_rollover(&mut self) -> Option<RecorderRollover> {
        self.inner.take_rollover()
    }

    fn capacity_available(&mut self, session: SessionId) -> bool {
        self.inner.capacity_available(session)
    }

    fn discard(&mut self, recording: RecordingId) -> EffectOutcome {
        self.inner.discard(recording)
    }

    fn begin_finalize(&mut self, recording: RecordingId) -> Option<EffectOutcome> {
        self.inner.begin_finalize(recording)
    }

    fn poll_finalize(&mut self, stopping: bool) -> Option<EffectOutcome> {
        self.inner.poll_finalize(stopping)
    }

    fn take_final_progress(&mut self) -> Result<RecorderInput, RecordingWriteError> {
        self.inner.take_final_progress()
    }

    fn finalize(&mut self, recording: RecordingId) -> EffectOutcome {
        self.inner.finalize(recording)
    }

    fn take_seal_settlement(&mut self) -> Option<(RecordingId, bool, EffectOutcome)> {
        self.inner.take_seal_settlement()
    }

    fn release(&mut self, session: SessionId) {
        self.inner.release(session);
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn manual_recorder_copy_drop_appears_in_durable_coverage() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = Arc::new(recorder_saturation_settings(&fixture));
    let capture = crate::camera::Capture::new(&settings)
        .start_synthetic_manual(SyntheticInput::default(), false)
        .unwrap();
    let mut units: VecDeque<_> = (0..5)
        .map(|_| eventually_within(ARCHIVE_WAIT, || capture.take_unit()))
        .collect();
    let dropped = units[3].info().timing;
    let midpoint = dropped.presentation_ns + recording::capture_ns(dropped.playable_duration) / 2;
    let last = units.pop_back().unwrap();
    let last_start = last.info().timing.presentation_ns;

    let store = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let (entered, admission) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let (recorder, publication) =
        recording::ports(Arc::clone(&settings), Arc::clone(&store), false);
    let source = TestSource::new(Effects::default(), None);
    let (windows, staged) = mpsc::channel();
    let service = Service::start_coordinator(
        settings,
        BlockingStart {
            inner: recorder,
            gate: Some((entered, gate)),
        },
        publication,
        {
            let source = source.clone();
            move |_, _, _| Ok(Box::new(source.clone()))
        },
        (
            ServiceStorage::Archive(store),
            |storage: &mut Storage, write: IntentWrite| storage.commit_intent(write.desired()),
            false,
        ),
        ManualBuilder {
            windows,
            gate: None,
            payload: b"snapshot".to_vec(),
        },
    )
    .unwrap();
    let transport = Transport(service.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|state| state.camera == TrackState::Running);
    source.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    source.trigger(200, 1, 100);
    admission.recv_timeout(WAIT).unwrap();

    source.state.lock().unwrap().time = Duration::from_nanos(midpoint as u64);
    let ticket = manual_ticket(
        &transport,
        ALICE,
        ManualCommand::Capture(ManualKind::Snapshot),
    );
    transport.state();
    source.state.lock().unwrap().manual_units = units;
    staged.recv_timeout(WAIT).unwrap();
    assert!(matches!(
        manual_result(ticket, ALICE),
        Ok(ManualReply::Captured(_))
    ));
    assert!(transport.notices().iter().any(|entry| {
        entry.notice == Notice::RecorderMediaDropped(Source::Camera) && entry.occurrences == 1
    }));

    resume.send(()).unwrap();
    transport.actual(ActualState::Recording);
    source.state.lock().unwrap().manual_units.push_back(last);
    let through_ms = (last_start / 1_000_000) as u64 + 500;
    source.gray(through_ms, 1, 255, true);
    let db = fixture.connect();
    eventually_within(ARCHIVE_WAIT, || {
        (archive_checkpoint_journal(&fixture, &db, 1)?
            .matches(" h264-idr ")
            .count()
            == 4)
            .then_some(())
    });
    source.gray(through_ms + 1000, 1, 255, true);
    let (part, origin, report): (i64, i64, Vec<u8>) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT m.part, o.start_ns, o.capture_coverage FROM recording_outcomes o
             JOIN media m ON m.id = o.media WHERE m.phase = 'ready'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .ok()
    });
    let coverage: crate::recording::ArchiveCoverage = serde_json::from_slice(&report).unwrap();
    let mut packets = archive_packets(&fixture, part, "v:0");
    packets.sort_unstable_by_key(|packet| packet.start);
    let gap = packets
        .windows(2)
        .map(|pair| origin + pair[0].end..origin + pair[1].start)
        .find(|gap| gap.contains(&midpoint))
        .expect("recorded video on both sides of the dropped copy");
    assert!(coverage.missing_video_ns.iter().any(|missing| {
        missing.start.abs_diff(gap.start) <= 25_000 && missing.end.abs_diff(gap.end) <= 25_000
    }));
    archived_file(&fixture, part, false);
    service.shutdown().unwrap();
    drop(capture);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn automatic_archive_recovers_interrupted_video_after_reopen() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings(true);
    let store = MediaStorage::open(&settings).unwrap();
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    {
        let mut state = detector.state.lock().unwrap();
        state.omit_second_video = true;
        state.captured_aac = Some(Vec::new());
    }
    let (db, incident, media, part) =
        stage_interrupted_archive(&fixture, settings, store, detector.clone());
    Storage::open(&fixture.archive_settings(true))
        .unwrap()
        .commit_intent(DesiredState::Disarmed)
        .unwrap();
    let settings = fixture.archive_settings(true);
    let reopened = Arc::new(Mutex::new(MediaStorage::open(&settings).unwrap()));
    let archive_id = reopened.lock().unwrap().writers_after(None).unwrap()[0];
    assert_eq!(archive_id.revision(), media as u64);
    let service = archived_fixture_service(settings, Arc::clone(&reopened), detector.clone());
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
    archived_file(&fixture, part, true);
    let (origin, coverage): (i64, Vec<u8>) = db
        .query_row(
            "SELECT start_ns, capture_coverage FROM recording_outcomes WHERE media = ?",
            [media],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    let coverage: crate::recording::ArchiveCoverage = serde_json::from_slice(&coverage).unwrap();
    let mut video = archive_packets(&fixture, part, "v:0");
    video.sort_unstable_by_key(|packet| packet.start);
    let omitted = detector
        .state
        .lock()
        .unwrap()
        .omitted_video
        .clone()
        .unwrap();
    let gap = video
        .windows(2)
        .map(|pair| origin + pair[0].end..origin + pair[1].start)
        .find(|gap| gap.contains(&(omitted.start + (omitted.end - omitted.start) / 2)))
        .expect("recorded video on both sides of the omitted GOP");
    // Match source timing to within one 10 fps output frame.
    assert!(gap.start.abs_diff(omitted.start) <= 100_000_000);
    assert!(gap.end.abs_diff(omitted.end) <= 100_000_000);
    assert!(coverage.missing_video_ns.iter().any(|missing| {
        missing.start.abs_diff(gap.start) <= 25_000 && missing.end.abs_diff(gap.end) <= 25_000
    }));
    assert!(
        archive_packets(&fixture, part, "a:0")
            .iter()
            .any(|packet| { gap.contains(&(origin + packet.start)) })
    );
    let captured = detector.state.lock().unwrap().captured_aac.clone().unwrap();
    check_archive_markers(&fixture, part, origin, &captured, &mut Default::default());

    // Send the bounded original as a single part through durable preparation and dispatch.
    use std::io::{Cursor, Read};
    let now = clock_ms();
    let archive = fs::read(fixture.0.join(format!("recordings/part-{part}.mp4"))).unwrap();
    let mut store = reopened.lock().unwrap();
    // This fixture interrupts the writer before a preview can be produced.
    store.fail_preview(incident.id).unwrap();
    let (job, route) = store
        .automatic_jobs_after_at(archive_id, None, now)
        .unwrap()[0];
    let mut preparation = store.begin_delivery(job, now).unwrap();
    let mut payload = Vec::new();
    preparation
        .source()
        .unwrap()
        .read_to_end(&mut payload)
        .unwrap();
    let span = crate::delivery::SourceSpan {
        start: 0,
        end: payload.len() as u64,
    };
    let mut payload = Cursor::new(payload);
    let description = preparation.describe(span, true, &mut payload).unwrap();
    store
        .record_delivery_part(&mut preparation, description, now)
        .unwrap();
    let verified = preparation.verify(span, true, payload).unwrap();
    let mut dispatch = store
        .dispatch_delivery(&mut preparation, verified, now)
        .unwrap();
    assert_eq!(dispatch.route(), route);
    let mut sent = Vec::new();
    dispatch.read_to_end(&mut sent).unwrap();
    assert_eq!(sent, archive);
    let receipt = crate::delivery::Receipt::new("synthetic delivery".into()).unwrap();
    let completion = dispatch.complete(crate::delivery::SendOutcome::Accepted(receipt), clock_ms());
    store.finish_delivery(&completion).unwrap();
    drop(completion);
    drop(store);
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_startup_drains_unlinked_service_writer_around_foreign_final_name() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = || fixture.archive_settings(false);
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&settings().storage().scratch_path)
        .unwrap();
    let store = MediaStorage::open(&settings()).unwrap();
    let detector = TestSource::new(Effects::default(), None);
    let (db, incident, media, part) =
        stage_interrupted_archive(&fixture, settings(), store, detector);
    assert_eq!(
        db.query_row("SELECT count(*) FROM recording_rollovers", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let foreign = fixture.0.join(format!("recordings/part-{part}.mp4"));
    fs::write(&foreign, b"foreign").unwrap();

    let settings = settings();
    let mut startup = MediaStorage::prepare(
        &settings,
        crate::storage::StoragePreflight::check(&settings).unwrap(),
    )
    .unwrap()
    .startup_replay();
    while startup.progress() != crate::storage::StartupProgress::Complete {
        startup.advance_durable(|| false).unwrap();
    }
    let writer: (String, bool) = db
        .query_row(
            "SELECT phase, rollover_layout_bytes IS NOT NULL AND replay_source_bytes > 0
         FROM media WHERE id = ?",
            [media],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(writer, ("writing".into(), true));
    let (_, mut publisher) = recording::ports(Arc::new(settings), startup.shared_storage(), false);
    let shutdown = AtomicBool::new(false);
    let ready = eventually_within(ARCHIVE_WAIT, || {
        publisher.publish_next(&shutdown);
        publisher.take_ready_event(&shutdown)
    });
    assert_eq!(ready.incident.id, incident.id);
    let (successor, successor_incident): (i64, i64) = db.query_row(
        "SELECT p.id, p.incident_id FROM event_parts p JOIN media m ON m.part = p.id WHERE m.phase = 'ready'",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_ne!(successor, part);
    assert_eq!(successor_incident, incident.id.get());
    assert_eq!(
        db.query_row("SELECT count(*) FROM event_parts", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM media WHERE id = ?", [media], |row| {
            row.get::<_, i64>(0)
        })
        .unwrap(),
        0
    );
    assert_eq!(fs::read(foreign).unwrap(), b"foreign");
    archived_file(&fixture, successor, false);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_archive_runtime_serves_ready_work_during_writer_replay() {
    let _capture = real_time_archive_fixture();
    use crate::{
        adapters::telegram::{
            runtime::{ArchiveRuntime, HostedClient},
            service::Adapter,
            tests::{
                async_response, lookup_client, request_bytes, use_storage_policy, with_mock_send,
            },
        },
        service::runtime::{RuntimeError, StartupCancellation},
        storage::{MediaError, StartupProgress, StoragePreflight},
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

        // Recreate a legacy handoff with no service rollover layout.
        db.execute(
            "UPDATE media SET rollover_layout_bytes = NULL WHERE id = ?",
            [media],
        )
        .unwrap();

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
        let _manual_adapter = Adapter::new(control.clone(), client, 0, None)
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

struct CapturedAutomaticSend {
    attempt: i64,
    job: i64,
    part: i64,
    incident: i64,
    media: i64,
    payload: Vec<u8>,
}

async fn match_live_preview_send(
    request: reqwest::Request,
    database: &Path,
) -> Result<Option<CapturedAutomaticSend>, crate::adapters::telegram::Failure> {
    use crate::adapters::telegram::tests::request_bytes;

    let video = request.url().path().ends_with("/sendVideo");
    assert!(video || request.url().path().ends_with("/sendMessage"));
    if !video {
        assert!(!request_bytes(request).await?.is_empty());
        return Ok(None);
    }

    let (send, kind, preview_incident) = match_automatic_video(request, database, 2001).await?;
    if kind == "archive" {
        return Ok(None);
    }
    assert_eq!(kind, "preview");
    assert_eq!(preview_incident, Some(send.incident));
    Ok(Some(send))
}

async fn match_automatic_video(
    request: reqwest::Request,
    database: &Path,
    expected_route: i64,
) -> Result<(CapturedAutomaticSend, String, Option<i64>), crate::adapters::telegram::Failure> {
    use crate::adapters::telegram::tests::request_bytes;
    use sha2::{Digest, Sha256};

    let boundary = request.headers()["content-type"]
        .to_str()
        .unwrap()
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap();
    let video_boundary =
        format!("\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"video\";");
    let end = format!("\r\n--{boundary}--\r\n");
    let body = request_bytes(request).await?;
    let body = body.strip_suffix(end.as_bytes()).unwrap();
    let video_start = body
        .windows(video_boundary.len())
        .position(|bytes| bytes == video_boundary.as_bytes())
        .unwrap();
    let (fields, file) = body.split_at(video_start);
    let field = |name| {
        std::str::from_utf8(fields)
            .unwrap()
            .split_once(&format!("name=\"{name}\"\r\n\r\n"))
            .unwrap()
            .1
            .lines()
            .next()
            .unwrap()
    };
    let route: i64 = field("chat_id").parse().unwrap();
    assert_eq!(route, expected_route);
    assert_eq!(field("parse_mode"), "HTML");
    let (job, part) = field("caption")
        .strip_prefix("🎬 <b>Recording part</b> <code>")
        .unwrap()
        .strip_suffix("</code>")
        .unwrap()
        .split_once(':')
        .unwrap();
    let (job, part): (i64, i64) = (job.parse().unwrap(), part.parse().unwrap());
    let data_start = file
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .unwrap()
        + 4;
    let payload = &file[data_start..];
    let fingerprint: [u8; 32] = Sha256::digest(payload).into();

    // Both lanes can dispatch here. The caption and uploaded bytes identify
    // this request's part even while another job has an active attempt.
    let db =
        Connection::open_with_flags(database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    db.busy_timeout(Duration::ZERO).unwrap();
    let (attempt, kind, media, incident, preview_incident): (i64, String, i64, i64, Option<i64>) = loop {
        let matched = db.query_row(
            "SELECT a.id, j.kind, m.id, j.incident_key, r.incident
             FROM delivery_attempts a
             JOIN delivery_parts p ON p.job = a.job AND p.ordinal = a.part
             JOIN media_jobs j ON j.id = a.job
             JOIN media m ON m.id = j.media AND m.id = j.media_key
             LEFT JOIN preview_intents i ON i.job = j.id AND i.route = j.route
             LEFT JOIN owned_preview_requests r
               ON r.incident = i.incident AND r.incident = m.spool_incident
             WHERE a.job = ?1 AND a.part = ?2 AND j.route = ?3
               AND a.outcome IS NULL AND a.dispatched_ms IS NOT NULL
               AND p.bytes = ?4 AND p.fingerprint = ?5",
            (job, part, route, payload.len(), &fingerprint[..]),
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        );
        match matched {
            Ok(dispatch) => break dispatch,
            Err(rusqlite::Error::SqliteFailure(error, _))
                if error.code == rusqlite::ErrorCode::DatabaseBusy =>
            {
                // Yield so the send operation still owns deadline and cancellation.
                tokio::time::sleep(POLL).await;
            }
            Err(error) => panic!("fake video must match its active dispatch and payload: {error}"),
        }
    };
    Ok((
        CapturedAutomaticSend {
            attempt,
            job,
            part,
            incident,
            media,
            payload: payload.to_vec(),
        },
        kind,
        preview_incident,
    ))
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_sends_while_previous_archive_is_stalled() {
    run_checked_live_preview(LivePreviewCase::StalledArchive);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_assembles_several_short_parts_at_spool_minimum() {
    run_checked_live_preview(LivePreviewCase::ShortParts);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_completes_competing_rollovers_at_spool_minimum() {
    run_checked_live_preview(LivePreviewCase::CompetingParts);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_preserves_the_original_quiet_stop() {
    run_checked_live_preview(LivePreviewCase::QuietTail);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_continues_after_quiet_one_slot_journal_pressure() {
    run_checked_live_preview(LivePreviewCase::QuietPressure);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_defers_before_creating_the_input_pair() {
    run_checked_live_preview(LivePreviewCase::Pressure);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_recovers_a_playable_prefix_on_disarm() {
    run_checked_live_preview(LivePreviewCase::Interrupted);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_recovers_a_zero_grant_rollover_after_restart() {
    run_checked_live_preview(LivePreviewCase::ZeroGrantRestart);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_recovers_a_converted_partial_copy() {
    run_checked_live_preview(LivePreviewCase::CopyRestart);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_keeps_detached_history_during_a_new_incident() {
    run_checked_live_preview(LivePreviewCase::Detached);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_reuses_the_detached_duration_cut() {
    run_checked_live_preview(LivePreviewCase::DetachedDuration);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_waits_for_an_earlier_committed_cut() {
    run_checked_live_preview(LivePreviewCase::LateCut);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_delays_keep_unfinished_work_ineligible() {
    use crate::recording::preview_engine::Checkpoint;

    for point in [Checkpoint::Encode, Checkpoint::Probe, Checkpoint::Ready] {
        run_checked_live_preview(LivePreviewCase::Delayed(point));
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_defers_a_second_rollover_under_playback_lease() {
    run_checked_live_preview(LivePreviewCase::Leased { playback: true });
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_live_preview_defers_a_second_rollover_under_dispatch_lease() {
    run_checked_live_preview(LivePreviewCase::Leased { playback: false });
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum LivePreviewCase {
    Interrupted,
    ZeroGrantRestart,
    CopyRestart,
    Detached,
    DetachedDuration,
    LateCut,
    Delayed(crate::recording::preview_engine::Checkpoint),
    Leased { playback: bool },
    StalledArchive,
    ShortParts,
    CompetingParts,
    QuietTail,
    QuietPressure,
    Pressure,
}

const PREVIEW_MOTION_MS: u64 = 650;
const PREVIEW_CONFIRM_MS: u64 = PREVIEW_MOTION_MS + 200;
const PREVIEW_TRIGGER_NS: i64 = PREVIEW_CONFIRM_MS as i64 * 1_000_000;
const PREVIEW_END_NS: i64 = PREVIEW_TRIGGER_NS + 5_000_000_000;

fn run_checked_live_preview(case: LivePreviewCase) {
    use crate::{
        adapters::telegram::{
            runtime::HostedClient,
            tests::{async_response, lookup_client, use_storage_policy, with_mock_send},
        },
        recording::preview_engine::Checkpoint,
        service::runtime::{CheckedArchiveRuntime as ArchiveRuntime, StartupCancellation},
        storage::{MediaError, MediaId},
    };

    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let retrigger = case == LivePreviewCase::Detached;
    let detached_duration = case == LivePreviewCase::DetachedDuration;
    let detached = retrigger || detached_duration;
    let late_cut = case == LivePreviewCase::LateCut;
    let interrupted = case == LivePreviewCase::Interrupted;
    let restart = case == LivePreviewCase::ZeroGrantRestart;
    let copy_restart = case == LivePreviewCase::CopyRestart;
    let checkpoint = match case {
        LivePreviewCase::CopyRestart => Checkpoint::Copy,
        LivePreviewCase::Delayed(point) => point,
        _ => Checkpoint::Ready,
    };
    let leased = match case {
        LivePreviewCase::Leased { playback } => Some(playback),
        _ => None,
    };
    let quiet_pressure = case == LivePreviewCase::QuietPressure;
    let quiet = case == LivePreviewCase::QuietTail || quiet_pressure || detached;
    let competing = case == LivePreviewCase::CompetingParts;
    let short = case == LivePreviewCase::ShortParts;
    let stalled = case == LivePreviewCase::StalledArchive;
    let pressure = case == LivePreviewCase::Pressure;
    let cap = match case {
        LivePreviewCase::ShortParts => 2,
        LivePreviewCase::DetachedDuration => 4,
        LivePreviewCase::LateCut => 7,
        LivePreviewCase::QuietTail
        | LivePreviewCase::CompetingParts
        | LivePreviewCase::ZeroGrantRestart
        | LivePreviewCase::Leased { .. } => 5,
        _ => 30,
    };
    let settings_for = |spool| {
        let slots = if quiet && !retrigger { 1 } else { 2 };
        let mut text = fixture
            .archive_settings_text(true, "2001", cap, slots)
            .replace("output_fps = 10", "output_fps = 15")
            .replace("spool_bytes = 536870912", &format!("spool_bytes = {spool}"));
        if !quiet {
            text = text.replace("quiet_seconds = 1", "quiet_seconds = 10");
        }
        if retrigger {
            text = text.replace("pre_roll_seconds = 3", "pre_roll_seconds = 1");
        } else if detached_duration {
            text = text.replace("pre_roll_seconds = 3", "pre_roll_seconds = 2");
        }
        if short {
            text = text
                .replace("pre_roll_seconds = 3", "pre_roll_seconds = 0")
                .replace("pre_roll_bytes = 4194304", "pre_roll_bytes = 0");
        }
        Settings::parse(&text).unwrap()
    };
    let (minimum, allowance) = {
        let store = MediaStorage::open(&settings_for(536_870_912)).unwrap();
        let minimum = store.live_preview_spool_minimum();
        (minimum, minimum - store.owned_preview_spool_minimum())
    };
    let settings = settings_for(minimum);
    let checked = runtime::checked(&settings);
    let previous = stalled.then(|| {
        stage_interrupted_archive(
            &fixture,
            settings_for(minimum),
            MediaStorage::open(&settings).unwrap(),
            TestSource::new(Effects::default(), None),
        )
        .2
    });
    let replay = MediaStorage::prepare(&settings, checked)
        .unwrap()
        .startup_replay();
    let store = replay.shared_storage();
    let db = fixture.connect();
    let (mux_entered, mux_wait) = mpsc::channel();
    let (release_mux, mux_gate) = mpsc::channel::<()>();
    let (preview_entered, preview_wait) = mpsc::channel();
    let (release_preview, preview_gate) = mpsc::channel::<()>();
    {
        let mut store = store.lock().unwrap();
        if quiet_pressure {
            store.initial_archive_journal_limit = Some(3_200);
        }
        store.exhaust_journal_on_detach = retrigger;
        store.exhaust_journal_after_detached_cut = detached_duration;
        if late_cut {
            store.force_next_archive_probe_cut();
        }
        if stalled || quiet_pressure || detached || late_cut {
            store.stall_next_mux(move || {
                mux_entered.send(()).unwrap();
                let _ = mux_gate.recv_timeout(ARCHIVE_WAIT);
            });
        }
        let pause = move |stop: &AtomicBool| {
            preview_entered.send(()).unwrap();
            while !stop.load(Ordering::Acquire)
                && preview_gate.recv_timeout(POLL) == Err(mpsc::RecvTimeoutError::Timeout)
            {
            }
        };
        store.stall_next_preview(checkpoint, pause);
    }

    if late_cut {
        // Hold the first range scan until the recorder plans the handoff.
        // The producer then has to wait for the real, shorter floor.
        db.execute_batch(
            "CREATE TRIGGER wait_for_preview_rollover BEFORE INSERT ON live_preview_ranges
             WHEN NOT EXISTS (
                 SELECT 1 FROM recording_rollovers r JOIN media m ON m.id = r.parent
                 JOIN owned_preview_requests p ON p.first_part = m.part
                 WHERE p.incident = NEW.incident
             )
             BEGIN SELECT RAISE(IGNORE); END;",
        )
        .unwrap();
    }

    let max_video = settings.delivery().video_max_bytes;
    let preview_source = settings.recording().preview_source_bytes();
    let detector = TestSource::new(Effects::default(), None);
    let (capture_started, capture_wait) = mpsc::channel();
    let (send_entered, send_wait) = mpsc::channel();
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let database = fixture.0.join("state/surveillance.db");
    let bind = move |settings: &Settings, _: Control, store: &MediaStorage| {
        let mut client = lookup_client(settings);
        use_storage_policy(&mut client, store);
        let (client, _) = with_mock_send(client, move |request| {
            let database = database.clone();
            let send_entered = send_entered.clone();
            async move {
                if let Some(send) = match_live_preview_send(request, &database).await? {
                    let (release_send, gate) = tokio::sync::oneshot::channel();
                    send_entered.send((send, release_send)).unwrap();
                    gate.await
                        .map_err(|_| crate::adapters::telegram::Failure::Exchange)?;
                }
                Ok(async_response(
                    200,
                    r#"{"ok":true,"result":{"message_id":63,"chat":{"id":2001}}}"#,
                ))
            }
        });
        Ok(HostedClient::default().bind(client, store))
    };
    let runtime: ArchiveRuntime = ArchiveRuntime::start_replay(
        settings_for(minimum),
        replay,
        startup,
        (),
        {
            let detector = detector.clone();
            move |capture, mode, cancelled| {
                assert!(matches!(mode, SourceMode::Surveillance));
                let capture = capture.start_synthetic_surveillance(
                    SyntheticInput {
                        staggered_markers: true,
                        ..SyntheticInput::default()
                    },
                    Arc::clone(cancelled),
                )?;
                capture_started
                    .send(Instant::now() - capture.elapsed())
                    .unwrap();
                Ok(Box::new(GeneratedSource {
                    capture,
                    detector: detector.clone(),
                    use_capture_clock: true,
                }))
            }
        },
        bind.clone(),
    )
    .unwrap();
    let (release_mux, release_preview) = (release_mux, release_preview);
    let transport = Transport(runtime.control());
    let control = |command, desired| {
        eventually(|| match transport.reply(ALICE, command) {
            Reply::Acknowledged(state) if state == desired => Some(()),
            Reply::WriteFailed(StorageError::Busy) | Reply::Busy => None,
            result => panic!("unexpected intent result {result:?}"),
        });
    };
    let start_motion = || {
        let start = capture_wait.recv_timeout(ARCHIVE_WAIT).unwrap();
        detector.gray(0, 1, 0, true);
        transport.actual(ActualState::Armed);
        thread::sleep(Duration::from_millis(PREVIEW_MOTION_MS).saturating_sub(start.elapsed()));
        detector.gray(PREVIEW_MOTION_MS, 1, 100, true);
        let triggered = Instant::now();
        detector.gray(PREVIEW_CONFIRM_MS, 1, 100, true);
        transport.actual(ActualState::Recording);
        (start, triggered)
    };
    if stalled {
        mux_wait.recv_timeout(ARCHIVE_WAIT).unwrap();
    } else {
        control(Command::Arm, DesiredState::Armed);
    }
    // Occupy the archive transfer lane and leave enough space for writer
    // allowances but too little for the joint source pair and producer grant.
    let transfer = (pressure || competing || restart || leased.is_some()).then(|| {
        let spool = store.lock().unwrap().checked_transfer_spool();
        eventually(|| {
            match spool.reserve_shared(
                crate::storage::TransferLane::Archive,
                Instant::now() + ARCHIVE_WAIT,
            ) {
                Ok(reservation) => Some(reservation),
                Err(MediaError::Unavailable) => None,
                Err(error) => panic!("fixture could not reserve archive transfer: {error}"),
            }
        })
    });
    let filler = (pressure || competing || restart).then(|| {
        let withheld = if competing {
            2 * allowance
        } else if restart {
            allowance
        } else {
            preview_source
        };
        let mut store = store.lock().unwrap();
        let id = store.begin_spool(None).unwrap();
        drop(
            store
                .grow(id, minimum - max_video * 2 - withheld - 512 * 1024, 0)
                .unwrap(),
        );
        id
    });
    let (mut start, triggered) = start_motion();
    let brightness = std::cell::Cell::new(100);
    let new_motion = std::cell::Cell::new(false);
    let hold_stimulus = std::cell::Cell::new(false);
    let duration_cut = std::cell::Cell::new(None);
    let feed = |start: Instant| {
        if hold_stimulus.get() {
            return;
        }
        let ms = start.elapsed().as_millis() as u64;
        let last = detector.elapsed().as_millis() as u64;
        if ms >= last + 200 {
            if detached_duration && duration_cut.get().is_none() {
                duration_cut.set(
                    db.query_row(
                        "SELECT cut_ns FROM recording_rollovers WHERE successor IS NULL",
                        [],
                        |row| row.get::<_, u64>(0),
                    )
                    .ok(),
                );
            }
            let level = if !quiet && leased.is_none() {
                100
            } else if !new_motion.get()
                && quiet
                && ms
                    >= if quiet_pressure || detached {
                        3_700
                    } else {
                        2_500
                    }
            {
                0
            } else if brightness.get() == 180 {
                60
            } else {
                180
            };
            brightness.set(level);
            detector.gray(ms, 1, level, true);
        }
    };
    let incident_after = |previous| {
        eventually(|| {
            db.query_row(
            "SELECT incident FROM owned_preview_requests WHERE incident > ? ORDER BY incident LIMIT 1",
            [previous],
            |row| row.get::<_, i64>(0),
        ).ok()
        })
    };
    let first = incident_after(0);
    let assert_ineligible = |incident| {
        assert_eq!(
            archive_query(|| {
                db.query_row(
            "SELECT (SELECT count(*) FROM ready_media_jobs r JOIN media_jobs j ON j.id = r.id WHERE j.kind = 'preview' AND j.incident_key = ?1),
                    (SELECT count(*) FROM delivery_attempts a JOIN media_jobs j ON j.id = a.job
                     WHERE j.kind = 'preview' AND j.incident_key = ?1)",
            [incident],
            |row| Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?)),
        )
            }),
            (0, 0)
        );
        assert!(send_wait.try_recv().is_err());
    };
    if interrupted {
        let part = archive_query(|| {
            db.query_row(
                "SELECT first_part FROM owned_preview_requests WHERE incident = ?",
                [first],
                |row| row.get::<_, i64>(0),
            )
        });
        eventually_within(ARCHIVE_WAIT, || {
            feed(start);
            let journal = archive_checkpoint_journal(&fixture, &db, part)?;
            journal
                .lines()
                .filter(|line| line.contains("h264-idr"))
                .any(|line| {
                    let fields: Vec<_> = line.split_ascii_whitespace().collect();
                    fields[4].parse::<i64>().unwrap() + fields[6].parse::<i64>().unwrap()
                        > 3_000_000_000
                })
                .then_some(())
        });
        control(Command::Disarm, DesiredState::Disarmed);
        transport.wait_state(|status| status.camera == TrackState::Stopped);
    }
    if quiet_pressure || detached {
        let mut mux_stalled = false;
        let cut = eventually_within(ARCHIVE_WAIT, || {
            feed(start);
            mux_stalled |= mux_wait.try_recv().is_ok();
            if !mux_stalled {
                return None;
            }
            db.query_row(
                "SELECT r.cut_ns FROM owned_preview_requests p JOIN media m ON m.part = p.first_part
                 JOIN recording_rollovers r ON r.parent = m.id
                 WHERE p.incident = ? AND r.successor IS NULL AND m.recording_stop_ns < p.closed_ns
                   AND p.closed_ns = p.end_ns AND (NOT ?2 OR m.live_preview_tail = 1)
                   AND NOT EXISTS (SELECT 1 FROM live_preview_reservations s WHERE s.incident = p.incident)",
                (first, detached), |row| row.get::<_, u64>(0),
            ).ok()
        });
        assert_ineligible(first);
        if detached_duration {
            assert_eq!(duration_cut.get(), Some(cut));
            assert!(!store.lock().unwrap().exhaust_journal_after_detached_cut);
        }
        if retrigger {
            let at = start.elapsed().as_millis() as u64;
            detector.trigger(at, 1, 100);
            new_motion.set(true);
            let deadline = Instant::now() + Duration::from_secs(8);
            eventually_within(ARCHIVE_WAIT, || {
                feed(start);
                assert!(
                    Instant::now() < deadline,
                    "detached preview did not overlap a new writer: {:?}; {:?}; {:?}",
                    transport.state(),
                    transport.notices(),
                    archive_rollover_state(&db)
                );
                db.query_row(
                    "SELECT 1 FROM owned_preview_requests older JOIN owned_preview_requests newer
                     ON older.epoch = newer.epoch AND older.incident < newer.incident
                     JOIN media m ON m.part = newer.first_part
                     WHERE older.incident = ? AND m.phase = 'writing' AND m.replay_source_bytes > 0",
                    [first], |_| Ok(()),
                ).ok()
            });
            // Keep the new window open while capture advances beyond the old
            // cut's ordinary history lifetime and the older preview recovers.
            hold_stimulus.set(true);
            eventually_within(ARCHIVE_WAIT, || {
                (start.elapsed().as_nanos() >= u128::from(cut) + 8_300_000_000).then_some(())
            });
        }
        release_mux.send(()).unwrap();
    }
    if late_cut {
        let mut mux_stalled = false;
        eventually_within(ARCHIVE_WAIT, || {
            feed(start);
            mux_stalled |= mux_wait.try_recv().is_ok();
            if !mux_stalled {
                return None;
            }
            db.query_row(
                "SELECT 1 FROM owned_preview_requests p JOIN media m ON m.part = p.first_part
                 JOIN recording_rollovers r ON r.parent = m.id
                 WHERE p.incident = ? AND r.floor_ns IS NULL AND r.cut_ns > p.end_ns
                   AND p.closed_ns = p.end_ns AND p.retry_ms > 0
                   AND NOT EXISTS (SELECT 1 FROM live_preview_ranges l WHERE l.incident = p.incident)",
                [first], |_| Ok(()),
            ).ok()
        });
        assert_ineligible(first);
        release_mux.send(()).unwrap();
    }
    let wait_for_refusal = |incident, start| {
        eventually_within(ARCHIVE_WAIT, || {
            feed(start);
            db.query_row(
                "SELECT 1 FROM owned_preview_requests r
                 WHERE r.incident = ?1 AND r.closed_ns = r.end_ns AND r.retry_ms > 0
                   AND r.custody_acquired = 0 AND r.terminal = 0 AND r.pair_attempt = 0
                   AND (SELECT count(*) FROM live_preview_ranges l WHERE l.incident = r.incident) >= ?2
                   AND NOT EXISTS (SELECT 1 FROM live_preview_reservations s WHERE s.incident = r.incident)
                   AND NOT EXISTS (SELECT 1 FROM media m WHERE m.spool_incident = r.incident AND m.owned_preview = 1)",
                (incident, if competing || restart || leased.is_some() { 2 } else { 1 }), |_| Ok(()),
            ).ok()
        });
        assert_ineligible(incident);
        let prefix = format!("live-preview-{incident}-");
        assert!(
            !fs::read_dir(fixture.0.join("spool")).unwrap().any(|entry| {
                entry
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .starts_with(&prefix)
            })
        );
    };
    if filler.is_some() {
        wait_for_refusal(first, start);
    }
    let mut expected = vec![first];
    if competing {
        assert!(archive_query(|| db.query_row(
            "SELECT funded FROM live_preview_handoffs WHERE incident = ?",
            [first],
            |row| row.get::<_, bool>(0),
        )));
        control(Command::Disarm, DesiredState::Disarmed);
        transport.wait_state(|status| status.camera == TrackState::Stopped);
        eventually_within(ARCHIVE_WAIT, || {
            db.query_row(
                "SELECT 1 WHERE NOT EXISTS (
                    SELECT 1 FROM media m JOIN event_parts p ON p.id = m.part
                    WHERE p.incident_id = ? AND m.phase IN ('writing', 'publishing')
                )",
                [first],
                |_| Ok(()),
            )
            .ok()
        });
        control(Command::Arm, DesiredState::Armed);
        (start, _) = start_motion();
        let second = incident_after(first);
        wait_for_refusal(second, start);
        assert!(archive_query(|| {
            db.query_row(
            "SELECT count(*) = 2 AND sum(funded) <= 1 FROM live_preview_handoffs WHERE incident IN (?1, ?2)",
            (first, second), |row| row.get::<_, bool>(0),
        )
        }));
        expected.push(second);
    }
    let release_capacity = |store: &Mutex<MediaStorage>, filler: MediaId| {
        let producer = crate::storage::MediaProducer::new(store);
        eventually(|| match producer.retire_at(filler, clock_ms()) {
            Ok(()) => Some(()),
            Err(MediaError::Unavailable) => db
                .query_row(
                    "SELECT NOT EXISTS (SELECT 1 FROM media WHERE id = ?)",
                    [filler.revision()],
                    |row| row.get::<_, bool>(0),
                )
                .ok()?
                .then_some(()),
            Err(MediaError::State(StorageError::Busy)) => None,
            Err(error) => panic!("fixture could not return spool capacity: {error}"),
        });
    };
    if let Some(filler) = filler.filter(|_| !restart) {
        release_capacity(&store, filler);
    }
    let reopen = |filler| {
        let settings = settings_for(minimum);
        let replay = MediaStorage::prepare(
            &settings,
            crate::storage::StoragePreflight::check(&settings).unwrap(),
        )
        .unwrap()
        .startup_replay();
        let startup = StartupCancellation::default();
        startup.claim().unwrap();
        let owner = replay.shared_storage();
        let runtime = ArchiveRuntime::start_replay(
            settings,
            replay,
            startup,
            (),
            |_, _, _| panic!("the disarmed runtime must only recover durable files"),
            bind.clone(),
        )
        .unwrap();
        if let Some(filler) = filler {
            release_capacity(&owner, filler);
        }
        runtime
    };
    let saved_ranges = |incident| -> Vec<(i64, u64, u64, Vec<u8>)> {
        archive_query(|| {
            let mut query = db.prepare(
                "SELECT l.media, l.checkpoint_source_end, l.checkpoint_journal_end, l.digest
                 FROM live_preview_ranges l JOIN media m ON m.id = l.media
                 WHERE l.incident = ? AND m.replay_source_bytes >= l.checkpoint_source_end
                   AND m.replay_journal_bytes >= l.checkpoint_journal_end ORDER BY l.media",
            )?;
            query
                .query_map([incident], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect()
        })
    };
    let mut resumed = None;
    let mut converted = None;
    let mut original_runtime = Some(runtime);
    let mut original_owner = Some(store);
    let mut transfer = transfer;
    if restart {
        let ranges = saved_ranges(first);
        assert!(ranges.len() >= 2);
        control(Command::Disarm, DesiredState::Disarmed);
        drop(transfer.take());
        original_runtime.take().unwrap().shutdown().unwrap();
        drop(original_owner.take());
        assert_eq!(saved_ranges(first), ranges);
        assert_ineligible(first);
        resumed = Some(reopen(filler));
    }
    let mut held_media = None;
    if !restart {
        let readiness_deadline = triggered + Duration::from_secs(7);
        eventually_within(
            if stalled {
                readiness_deadline.saturating_duration_since(Instant::now())
            } else {
                ARCHIVE_WAIT
            },
            || {
                if !interrupted {
                    feed(start);
                }
                preview_wait.try_recv().ok()
            },
        );
        let (paused_incident, paused_media, sources, pair, handoff): (
            i64,
            i64,
            u64,
            u64,
            Option<u64>,
        ) = archive_query(|| {
            db.query_row(
                "SELECT s.incident, m.id,
                    (SELECT count(*) FROM live_preview_ranges l JOIN media a ON a.id = l.media
                     JOIN event_parts p ON p.id = a.part AND p.incident_id = s.incident
                     WHERE l.incident = s.incident),
                    s.pair_bytes, s.handoff_bytes
             FROM live_preview_reservations s JOIN media m ON m.spool_incident = s.incident
             WHERE m.owned_preview = 1 AND s.producer_bytes = 0",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
        });
        assert!(expected.contains(&paused_incident));
        held_media = Some(paused_media);
        assert_ineligible(paused_incident);
        let min_sources = if short {
            3
        } else if quiet_pressure || competing || detached || late_cut || leased.is_some() {
            2
        } else {
            1
        };
        assert!(
            sources >= min_sources && pair > 0,
            "{case:?}: {sources} contributors, {pair} bytes, {:?}",
            archive_rollover_state(&db)
        );
        if competing || short {
            assert_eq!(handoff, Some(allowance));
            assert!(pair <= allowance);
        }
        if late_cut {
            let (planned, floor, saved, parent, successor): (i64, i64, i64, Vec<u8>, Vec<u8>) =
                archive_query(|| {
                    db.query_row(
                        "SELECT r.cut_ns, r.floor_ns, a.cut_ns, a.records, b.records
                     FROM recording_rollovers r JOIN live_preview_ranges a ON a.media = r.parent
                     JOIN live_preview_ranges b ON b.media = r.successor AND b.incident = a.incident
                     WHERE a.incident = ?",
                        [first],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                            ))
                        },
                    )
                });
            assert!(floor < PREVIEW_END_NS && PREVIEW_END_NS < planned);
            assert_eq!(floor, saved);
            let owns_straddling_aac = |records: &[u8]| {
                records.as_chunks::<56>().0.iter().any(|record| {
                    let start = i64::from_le_bytes(record[40..48].try_into().unwrap());
                    let end = i64::from_le_bytes(record[48..56].try_into().unwrap());
                    end - start == 64_000_000 && start < floor && floor < end
                })
            };
            assert!(!owns_straddling_aac(&parent));
            assert!(owns_straddling_aac(&successor));
        }
        if quiet {
            assert!(archive_query(|| {
                db.query_row(
                    "SELECT r.trigger_ns < m.recording_stop_ns
                    AND m.recording_stop_ns < r.closed_ns AND r.closed_ns = r.end_ns
                    AND (m.live_preview_tail = 1 OR ?2)
             FROM owned_preview_requests r JOIN media m ON m.part = r.first_part
             WHERE r.incident = ?1",
                    (first, quiet_pressure || detached),
                    |row| row.get::<_, bool>(0),
                )
            }));
        }
        if let LivePreviewCase::Delayed(point) = case {
            let phase = if point == Checkpoint::Ready {
                "publishing"
            } else {
                "writing"
            };
            let publish_after = Instant::now() + Duration::from_millis(300);
            while Instant::now() < publish_after {
                feed(start);
                assert_ineligible(first);
                assert!(archive_query(|| db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM media WHERE id = ? AND phase = ?)",
                    (paused_media, phase),
                    |row| row.get::<_, bool>(0),
                )));
                thread::sleep(POLL);
            }
        }
        if copy_restart {
            assert!(archive_query(|| db.query_row(
                "SELECT EXISTS (SELECT 1 FROM media WHERE id = ? AND phase = 'writing'
             AND replay_source_bytes IS NULL AND replay_journal_bytes IS NULL)",
                [paused_media],
                |row| row.get::<_, bool>(0),
            )));
            control(Command::Disarm, DesiredState::Disarmed);
            transport.0.request_shutdown();
            original_runtime.take().unwrap().join().unwrap();
            assert_ineligible(first);
            drop(original_owner.take());
            let spool = fixture.0.join("spool");
            fs::remove_file(spool.join(format!("live-preview-{first}-0.journal"))).unwrap();
            fs::write(
                spool.join(format!("media-{paused_media}.stage-0")),
                b"partial copy",
            )
            .unwrap();
            converted = Some(paused_media);
            resumed = Some(reopen(None));
        } else {
            release_preview.send(()).unwrap();
        }
        if let Some(previous) = previous {
            assert_eq!(paused_incident, first);
            eventually_within(
                readiness_deadline.saturating_duration_since(Instant::now()),
                || {
                    feed(start);
                    db.query_row(
                        "SELECT 1 FROM ready_media_jobs r JOIN media_jobs j ON j.id = r.id
                     WHERE j.media = ?1 AND j.incident_key = ?2 AND j.route = 2001
                       AND j.kind = 'preview'
                       AND EXISTS (SELECT 1 FROM media WHERE id = ?3 AND phase != 'ready')",
                        (paused_media, first, previous),
                        |_| Ok(()),
                    )
                    .ok()
                },
            );
            assert!(
                Instant::now() <= readiness_deadline,
                "preview readiness committed after the seven-second deadline"
            );
        }
    }

    let assert_released = |incident| {
        eventually(|| {
            db.query_row(
                "SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM live_preview_ranges WHERE incident = ?1)
                   AND NOT EXISTS (SELECT 1 FROM live_preview_reservations WHERE incident = ?1)
                   AND NOT EXISTS (SELECT 1 FROM live_preview_handoffs WHERE incident = ?1)",
                [incident],
                |_| Ok(()),
            )
            .ok()
        });
    };
    let settle = |sent: &CapturedAutomaticSend, budget| {
        eventually_within(budget, || {
            db.query_row(
            "SELECT 1 FROM delivery_attempts a JOIN delivery_parts p ON p.job = a.job AND p.ordinal = a.part
             JOIN media_jobs j ON j.id = a.job
             WHERE a.id = ?1 AND j.id = ?2 AND j.media_key = ?3 AND j.incident_key = ?4
               AND a.part = ?5 AND j.route = 2001 AND a.outcome = 'accepted'
               AND j.confirmed = 1 AND p.receipt = '63'",
            (sent.attempt, sent.job, sent.media, sent.incident, sent.part),
            |_| Ok(()),
        ).ok()
        });
    };
    let mut competing_payloads = Vec::new();
    while !expected.is_empty() {
        let (sent, release_send) = eventually_within(ARCHIVE_WAIT, || {
            if !interrupted && resumed.is_none() {
                feed(start);
            }
            send_wait.try_recv().ok()
        });
        let index = expected
            .iter()
            .position(|&id| id == sent.incident)
            .expect("one send per expected incident");
        expected.remove(index);
        let (trigger, end, published, dispatched, input_end, input_interrupted) = archive_query(
            || {
                db.query_row(
            "SELECT r.trigger_ns, r.end_ns, m.published_ms, a.dispatched_ms, r.input_end_ns, r.input_interrupted
             FROM owned_preview_requests r JOIN media m ON m.spool_incident = r.incident
             JOIN media_jobs j ON j.media = m.id AND j.incident_key = r.incident
             JOIN delivery_attempts a ON a.job = j.id
             WHERE r.incident = ?1 AND m.id = ?2 AND j.id = ?3 AND a.id = ?4
               AND j.route = 2001 AND m.phase = 'ready' AND r.custody_acquired = 1
               AND r.input_end_ns <= r.closed_ns
               AND a.outcome IS NULL AND a.deadline_ms > ?5",
            (sent.incident, sent.media, sent.job, sent.attempt, clock_ms()),
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?,
                row.get::<_, i64>(3)?, row.get::<_, i64>(4)?, row.get::<_, bool>(5)?)),
        )
            },
        );
        assert_eq!((trigger, end), (PREVIEW_TRIGGER_NS, PREVIEW_END_NS));
        assert!(
            (0..=2_000).contains(&(dispatched - published)),
            "{case:?}: incident {}, attempt {}, published at {published}, dispatched at {dispatched}",
            sent.incident,
            sent.attempt,
        );
        assert_eq!(input_interrupted, interrupted);
        if interrupted {
            assert!((2_500_000_000..PREVIEW_END_NS).contains(&input_end));
        } else {
            assert_eq!(input_end, PREVIEW_END_NS);
        }
        if let Some(media) = converted {
            assert_eq!(sent.media, media);
        }
        if !competing {
            assert_preview_payload(&fixture, &sent.payload, PREVIEW_TRIGGER_NS, input_end);
        }
        if let Some(previous) = previous {
            assert_eq!(Some(sent.media), held_media);
            let checkpoint = || {
                archive_query(|| {
                    db.query_row(
                "SELECT m.replay_source_bytes FROM media m JOIN owned_preview_requests r ON r.first_part = m.part
                 WHERE r.incident = ?1 AND m.phase = 'writing' AND m.seal_bytes = 0
                   AND EXISTS (SELECT 1 FROM media WHERE id = ?2 AND phase != 'ready')",
                (sent.incident, previous), |row| row.get::<_, u64>(0),
            )
                })
            };
            let before = checkpoint();
            eventually(|| {
                feed(start);
                (checkpoint() > before).then_some(())
            });
            assert_eq!(transport.state().lifecycle.actual, ActualState::Recording);
        }
        let mut release_send = Some(release_send);
        let reader = if leased == Some(true) && sent.incident == first {
            let owner = original_owner.as_ref().unwrap();
            let id = eventually(|| owner.lock().unwrap().storage().recent_incidents().ok())
                .into_iter()
                .find(|incident| incident.id.get() == first)
                .unwrap()
                .id;
            let reader = eventually(|| {
                crate::storage::MediaProducer::new(owner)
                    .open_event_playback(id, sent.media as u64, true, &AtomicBool::new(false))
                    .ok()
                    .flatten()
            });
            release_send.take().unwrap().send(()).unwrap();
            settle(&sent, WAIT);
            Some(reader)
        } else {
            None
        };
        if let Some(playback) = leased.filter(|_| sent.incident == first) {
            control(Command::Disarm, DesiredState::Disarmed);
            transport.wait_state(|status| status.camera == TrackState::Stopped);
            eventually_within(ARCHIVE_WAIT, || {
                db.query_row(
                    "SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM media
                     WHERE part IS NOT NULL AND phase IN ('writing', 'publishing'))",
                    [],
                    |_| Ok(()),
                )
                .ok()
            });
            control(Command::Arm, DesiredState::Armed);
            (start, _) = start_motion();
            let second = incident_after(first);
            wait_for_refusal(second, start);
            assert!(
                fixture
                    .0
                    .join("spool")
                    .join(format!("preview-{}.mp4", sent.media))
                    .is_file()
            );
            if !playback {
                assert!(archive_query(|| db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM delivery_attempts WHERE id = ?1 AND job = ?2
                     AND outcome IS NULL AND dispatched_ms IS NOT NULL AND deadline_ms > ?3)",
                    (sent.attempt, sent.job, clock_ms()),
                    |row| row.get::<_, bool>(0),
                )));
            }
            let ranges = saved_ranges(second);
            control(Command::Disarm, DesiredState::Disarmed);
            drop(transfer.take());
            original_runtime.take().unwrap().shutdown().unwrap();
            if let Some(release_send) = release_send.take() {
                assert!(release_send.send(()).is_err());
                assert!(archive_query(|| db.query_row(
                    "SELECT EXISTS (SELECT 1 FROM delivery_attempts a
                     JOIN media_jobs j ON j.id = a.job
                     JOIN delivery_parts p ON p.job = a.job AND p.ordinal = a.part
                     WHERE a.id = ?1 AND j.id = ?2 AND j.incident_key = ?3 AND j.media_key = ?4
                       AND a.outcome = 'ambiguous' AND j.possible_duplicate = 1
                       AND p.receipt IS NULL)",
                    (sent.attempt, sent.job, first, sent.media),
                    |row| row.get::<_, bool>(0),
                )));
            }
            assert_eq!(saved_ranges(second), ranges);
            assert_ineligible(second);
            drop(reader);
            drop(original_owner.take());
            let resumed = reopen(None);
            let mut pending = vec![second];
            if !playback {
                pending.push(first);
            }
            let deadline = Instant::now() + ARCHIVE_WAIT;
            while !pending.is_empty() {
                let (offer, release) = send_wait
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .unwrap_or_else(|error| {
                        panic!("waiting for preview incidents {pending:?}: {error}")
                    });
                let index = pending
                    .iter()
                    .position(|&incident| incident == offer.incident)
                    .expect("one offer per pending incident");
                if offer.incident == second {
                    assert_preview_payload(
                        &fixture,
                        &offer.payload,
                        PREVIEW_TRIGGER_NS,
                        PREVIEW_END_NS,
                    );
                } else {
                    assert_eq!(
                        (offer.job, offer.part, offer.media),
                        (sent.job, sent.part, sent.media)
                    );
                    assert_ne!(offer.attempt, sent.attempt);
                    assert_eq!(offer.payload, sent.payload);
                }
                release.send(()).unwrap();
                settle(
                    &offer,
                    WAIT.min(deadline.saturating_duration_since(Instant::now())),
                );
                assert!(Instant::now() <= deadline);
                pending.remove(index);
            }
            assert_released(second);
            resumed.shutdown().unwrap();
            return;
        }
        release_send.unwrap().send(()).unwrap();
        settle(&sent, WAIT);
        assert!((0..=15_000).contains(&(clock_ms() - published)));
        assert_released(sent.incident);
        if competing {
            competing_payloads.push((sent.payload, input_end));
        }
    }
    // Let both sends settle on the sole preview worker before running the decoders.
    for (payload, input_end) in competing_payloads {
        assert_preview_payload(&fixture, &payload, PREVIEW_TRIGGER_NS, input_end);
    }
    assert!(send_wait.try_recv().is_err());
    drop(release_mux);
    drop(transfer);
    resumed.or(original_runtime).unwrap().shutdown().unwrap();
}

fn assert_preview_payload(fixture: &Fixture, bytes: &[u8], trigger_ns: i64, end_ns: i64) {
    #[derive(serde::Deserialize)]
    struct Probe {
        streams: Vec<Stream>,
        frames: Vec<Frame>,
    }

    #[derive(serde::Deserialize)]
    struct Stream {
        time_base: String,
        start_pts: i64,
        duration_ts: i64,
        sample_rate: Option<String>,
        channels: Option<u32>,
    }

    #[derive(serde::Deserialize)]
    struct Frame {
        pts: i64,
        nb_samples: Option<i64>,
    }

    let path = fixture.0.join("sent-preview.mp4");
    fs::write(&path, bytes).unwrap();
    let probe = |args: &[&str]| {
        let output = std::process::Command::new("ffprobe")
            .args(["-v", "error"])
            .args(args)
            .arg(&path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    };
    let seconds: f64 = probe(&["-show_entries", "format=duration", "-of", "csv=p=0"])
        .parse()
        .unwrap();
    let span = end_ns - trigger_ns;
    assert!(
        (seconds - span as f64 / 1e9).abs() <= 0.140,
        "preview duration {seconds}"
    );

    let cadence = 15;
    let first_tick = (trigger_ns * cadence + 999_999_999) / 1_000_000_000;
    let first_ns = first_tick * 1_000_000_000 / cadence - trigger_ns;
    let end_us = span / 1_000;
    let frames =
        ((trigger_ns + end_us * 1_000) * cadence + 999_999_999) / 1_000_000_000 - first_tick;
    let expected_samples = end_us * 16_000 / 1_000_000;
    let timeline = |track| -> Probe {
        serde_json::from_str(&probe(&[
            "-select_streams",
            track,
            "-show_streams",
            "-show_frames",
            "-show_entries",
            "stream=time_base,start_pts,duration_ts,sample_rate,channels:frame=pts,nb_samples",
            "-of",
            "json",
        ]))
        .unwrap()
    };
    let pictures = timeline("v:0");
    let [picture_stream] = pictures.streams.as_slice() else {
        panic!("expected one video stream");
    };
    assert_eq!(picture_stream.time_base, "1/1000000");
    assert_eq!(picture_stream.start_pts, first_ns / 1_000);
    assert_eq!(
        picture_stream.start_pts + picture_stream.duration_ts,
        end_us
    );
    assert_eq!(pictures.frames.len(), frames as usize);
    for (index, frame) in pictures.frames.iter().enumerate() {
        let expected = (first_ns * cadence + index as i64 * 1_000_000_000) / (cadence * 1_000);
        assert_eq!(frame.pts, expected, "video frame {index}");
    }
    let sound = timeline("a:0");
    let [sound_stream] = sound.streams.as_slice() else {
        panic!("expected one audio stream");
    };
    assert_eq!(sound_stream.time_base, "1/16000");
    assert_eq!(sound_stream.sample_rate.as_deref(), Some("16000"));
    assert_eq!(sound_stream.channels, Some(1));
    assert_eq!(sound_stream.start_pts, 0);
    assert_eq!(sound_stream.duration_ts, expected_samples);
    let mut samples = 0;
    for frame in sound.frames {
        assert_eq!(frame.pts, samples, "native audio sample position");
        let count = frame.nb_samples.unwrap();
        assert!(count > 0);
        samples += count;
    }
    assert_eq!(samples, expected_samples);
    let decode = |args: &[&str]| {
        let output = std::process::Command::new("ffmpeg")
            .args(["-nostdin", "-v", "error", "-xerror", "-i"])
            .arg(&path)
            .args(args)
            .arg("pipe:1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output.stdout
    };
    let audio = decode(&["-map", "0:a:0", "-f", "s16le"]);
    let video = decode(&[
        "-map",
        "0:v:0",
        "-vf",
        "scale=1:1,format=gray",
        "-fps_mode",
        "passthrough",
        "-f",
        "rawvideo",
    ]);
    assert_eq!(audio.len(), expected_samples as usize * 2);
    assert_eq!(video.len(), frames as usize);

    let amplitude = |at: usize| {
        audio[(at - 160) * 2..(at + 160) * 2]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&pair| u64::from(i16::from_le_bytes(pair).unsigned_abs()))
            .sum::<u64>()
            / 320
    };
    for marker_ns in [
        1_500_000_000,
        2_120_000_000,
        3_500_000_000,
        4_120_000_000,
        5_500_000_000,
    ] {
        if marker_ns + 80_000_000 >= end_ns {
            break;
        }
        let picture = ((marker_ns * cadence + 500_000_000) / 1_000_000_000 - first_tick) as usize;
        assert!(
            video[picture] > 200,
            "missing picture marker at {marker_ns}"
        );
        let middle = ((marker_ns - trigger_ns) * 16_000 / 1_000_000_000) as usize;
        assert!(
            amplitude(middle) > 2_000,
            "missing tone marker at {marker_ns}"
        );
        assert!(
            amplitude(middle - 4_800) < 400,
            "tone leads marker at {marker_ns}"
        );
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_preview_waits_for_interrupted_writer_reconciliation() {
    use crate::service::runtime::{BoundInterface, CheckedArchiveRuntime, StartupCancellation};
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = || fixture.archive_settings_with_routes(true, "2001");
    runtime::checked(&settings());
    let (db, incident, media, part) = stage_interrupted_archive(
        &fixture,
        settings(),
        MediaStorage::open(&settings()).unwrap(),
        TestSource::new(Effects::default(), None),
    );
    Storage::open(&settings())
        .unwrap()
        .commit_intent(DesiredState::Disarmed)
        .unwrap();
    let journal = archive_checkpoint_journal(&fixture, &db, part).unwrap();
    let start = journal
        .lines()
        .find(|line| line.contains("h264-idr"))
        .unwrap()
        .split_ascii_whitespace()
        .nth(4)
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let trigger = start + 100_000_000;
    db.execute(
        "INSERT INTO owned_preview_requests(incident, first_part, epoch, trigger_ns, end_ns,
             clock_ns, clock_ms, source_limit, journal_limit, output_limit, custody,
             capture_generation, capture_audio, grace_ms)
         VALUES (?1, ?2, 1, ?3, ?3 + 5000000000, ?3, ?4, 7340032, 327680, 7340032, 1, 1, 1, 86400000)",
        (incident.id.get(), part, trigger, clock_ms() - 10_000),
    ).unwrap();
    let prepare = || {
        MediaStorage::prepare(
            &settings(),
            crate::storage::StoragePreflight::check(&settings()).unwrap(),
        )
        .unwrap()
        .startup_replay()
    };
    let mut before = prepare();
    assert_eq!(
        before.advance_durable(|| true).unwrap(),
        crate::storage::StartupProgress::Cancelled
    );
    drop(before);

    let replay = prepare();
    let owner = replay.shared_storage();
    let (entered, wait) = mpsc::channel();
    let (release, stalled) = mpsc::channel::<()>();
    owner.lock().unwrap().stall_next_mux(move || {
        entered.send(()).unwrap();
        let _ = stalled.recv_timeout(ARCHIVE_WAIT);
    });
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let runtime = CheckedArchiveRuntime::start_replay(
        settings(),
        replay,
        startup,
        (),
        |_, _, _| panic!("the disarmed runtime must only recover durable files"),
        |_, _, _| Ok(BoundInterface::default()),
    )
    .unwrap();
    let release = release;
    wait.recv_timeout(ARCHIVE_WAIT).unwrap();
    eventually(|| {
        db.query_row(
            "SELECT 1 FROM owned_preview_requests WHERE incident = ? AND retry_ms > 0",
            [incident.id.get()],
            |_| Ok(()),
        )
        .ok()
    });
    assert_eq!(
        db.query_row(
            "SELECT (SELECT count(*) FROM live_preview_reservations),
                (SELECT terminal FROM owned_preview_requests WHERE incident = ?1),
                (SELECT phase FROM media WHERE id = ?2)",
            (incident.id.get(), media),
            |row| Ok((
                row.get::<_, u64>(0)?,
                row.get::<_, bool>(1)?,
                row.get::<_, String>(2)?
            )),
        )
        .unwrap(),
        (0, false, "writing".into())
    );
    release.send(()).unwrap();
    let bytes = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
        "SELECT m.source_bytes FROM media m JOIN owned_preview_requests r ON m.spool_incident = r.incident
         WHERE r.incident = ? AND m.phase = 'ready' AND r.custody_acquired = 1",
        [incident.id.get()], |row| row.get::<_, u64>(0),
    ).ok()
    });
    assert!(bytes > 0);
    runtime.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_runtime_closes_preview_after_archive_writer_initialization_fails() {
    use crate::service::runtime::{BoundInterface, CheckedArchiveRuntime, StartupCancellation};
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2001");
    let replay = MediaStorage::prepare(&settings, runtime::checked(&settings))
        .unwrap()
        .startup_replay();
    replay
        .shared_storage()
        .lock()
        .unwrap()
        .fail_next_handoff_journal_sync(libc::EIO);
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let detector = TestSource::new(Effects::default(), None);
    let runtime = CheckedArchiveRuntime::start_replay(
        settings,
        replay,
        startup,
        (),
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
                    use_capture_clock: false,
                }))
            }
        },
        |_, _, _| Ok(BoundInterface::default()),
    )
    .unwrap();
    let transport = Transport(runtime.control());
    transport.intent(Command::Arm, DesiredState::Armed);
    transport.wait_state(|status| status.camera == TrackState::Running);
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(650, 1, 100);
    let db = fixture.connect();
    let endpoint = eventually(|| {
        db.query_row(
            "SELECT trigger_ns, closed_ns, expires_ms - clock_ms - grace_ms
         FROM owned_preview_requests WHERE interrupted = 1 AND terminal = 1",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .ok()
    });
    assert_eq!(endpoint, (850_000_000, 850_000_000, 0));
    runtime.shutdown().unwrap();
}
