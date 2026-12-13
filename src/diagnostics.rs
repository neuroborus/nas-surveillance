//! In-process synthetic diagnostic using the checked archive application.

pub mod output;
pub use crate::diagnostic_media::VerifyError;

mod adapter;
mod timeline;

pub(crate) use timeline::{Crop, PreviewCrop, Trace};

use std::{
    fmt,
    fs::File,
    io::{Read, Write},
    os::{fd::AsFd, unix::fs::FileExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, TryLockError, Weak, mpsc},
    thread,
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};

use crate::{
    cli::{SignalError, Termination},
    config::{ConfigError, Settings},
    diagnostic_media,
    orchestrator::{ActorId, Command, ControlOrigin, DesiredState, RouteId},
    service::{
        Admission, Control, EventCommand, EventMedia, EventReader, EventReply, EventSummary,
        MediaHandle, Reply, RequestTicket,
        runtime::{CheckedArchiveRuntime, RuntimeError, StartupCancellation},
    },
    storage::{
        FileVersion, IncidentId, MediaError, MediaStorage, PreflightError, StorageError,
        StoragePreflight, StorageRole,
    },
};

use self::adapter::{Adapter, Offer};
use self::output::{OutputError, OutputWorkspace};

#[cfg(test)]
static SIGNAL_TEST: Mutex<()> = Mutex::new(());

const EXPORT_LIMIT: u64 = 2_000_000;
const WORK_TIME: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(10);
const ROUTE: RouteId = RouteId(2001);
const ACTOR: ActorId = ActorId(1001);
const ORIGIN: ControlOrigin = ControlOrigin {
    actor: Some(ACTOR),
    route: Some(ROUTE),
};

#[derive(Debug)]
pub enum DiagnosticError {
    Settings(ConfigError),
    Storage(PreflightError),
    Output(OutputError),
    Signal(SignalError),
    Runtime(RuntimeError),
    Phase {
        stage: &'static str,
        cause: &'static str,
    },
    Decode {
        stage: &'static str,
        error: VerifyError,
    },
    Cleanup {
        primary: Box<Self>,
        cleanup: Box<Self>,
    },
}

impl fmt::Display for DiagnosticError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Settings(error) => write!(f, "diagnostic settings: {error}"),
            Self::Storage(error) => error.fmt(f),
            Self::Output(error) => error.fmt(f),
            Self::Signal(error) => error.fmt(f),
            Self::Runtime(error) => error.fmt(f),
            Self::Phase { stage, cause } => write!(f, "diagnostic {stage}: {cause}"),
            Self::Decode { stage, error } => write!(f, "diagnostic {stage}: {error}"),
            Self::Cleanup { primary, cleanup } => write!(f, "{primary}, then {cleanup}"),
        }
    }
}

impl std::error::Error for DiagnosticError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Settings(error) => Some(error),
            Self::Storage(error) => Some(error),
            Self::Output(error) => Some(error),
            Self::Signal(error) => Some(error),
            Self::Runtime(error) => Some(error),
            Self::Decode { error, .. } => Some(error),
            Self::Cleanup { primary, .. } => Some(primary),
            Self::Phase { .. } => None,
        }
    }
}

/// Run the synthetic diagnostic. A clean signal shutdown returns no run path.
pub fn run_synthetic(output_parent: &Path) -> Result<Option<PathBuf>, DiagnosticError> {
    let deadline = Instant::now() + WORK_TIME;
    let bridge = Termination::install().map_err(DiagnosticError::Signal)?;
    run(
        output_parent,
        deadline,
        Some(bridge),
        &Arc::default(),
        || false,
    )
}

fn run(
    output_parent: &Path,
    deadline: Instant,
    bridge: Option<Termination>,
    trace: &Arc<Trace>,
    cancelled: impl Fn() -> bool,
) -> Result<Option<PathBuf>, DiagnosticError> {
    let mut workspace = match settings_path(output_parent)
        .and_then(|_| OutputWorkspace::create(output_parent).map_err(DiagnosticError::Output))
    {
        Ok(workspace) => workspace,
        Err(error) => {
            let signal = bridge
                .map_or(Ok(false), Termination::finish)
                .map(|_| ())
                .map_err(DiagnosticError::Signal);
            return combine(Err(error), signal);
        }
    };
    let startup = bridge
        .as_ref()
        .map_or_else(StartupCancellation::default, Termination::startup);
    let result = run_workspace(
        &mut workspace,
        deadline,
        startup,
        bridge.as_ref(),
        trace,
        &cancelled,
    );
    // Keep signal handling active during disposal and honor any stop
    // caught through the end of the bridge handoff.
    let result = match result {
        Ok(Some((path, files, copies))) => {
            let stop = || cancelled() || bridge.as_ref().is_some_and(Termination::stop_requested);
            let mut custody = Ok(());
            let retained = workspace.finish_diagnostic(files.each_ref().map(AsFd::as_fd), || {
                if stop() {
                    return false;
                }
                custody = workspace.check_copies(&files, &copies);
                custody.is_ok() && !stop()
            });
            let signal = bridge.map_or(Ok(false), Termination::finish);
            let result = finish_exports(&workspace, path, retained, signal);
            return match custody {
                Ok(()) => result,
                Err(error) => combine(Err(error), result.map(|_| ())),
            };
        }
        result => (
            result.map(|_| None),
            workspace.abort().map_err(DiagnosticError::Output),
        ),
    };
    let signal = bridge
        .map_or(Ok(false), Termination::finish)
        .map_err(DiagnosticError::Signal);
    let (result, cleanup) = result;
    let result = match signal {
        Ok(true)
            if matches!(
                result,
                Err(DiagnosticError::Runtime(RuntimeError::Cancelled))
            ) =>
        {
            Ok(None)
        }
        Ok(_) => result,
        Err(error) => return combine(combine(result, cleanup), Err(error)),
    };
    combine(result, cleanup)
}

fn finish_exports(
    workspace: &OutputWorkspace,
    path: PathBuf,
    retained: Result<bool, OutputError>,
    signal: Result<bool, SignalError>,
) -> Result<Option<PathBuf>, DiagnosticError> {
    let signal = signal.map_err(DiagnosticError::Signal);
    match (retained.map_err(DiagnosticError::Output), signal) {
        (Ok(true), Ok(false)) => Ok(Some(path)),
        (Ok(true), signal) => combine(
            signal.map(|_| None),
            workspace
                .discard_retained()
                .map_err(DiagnosticError::Output),
        ),
        (retained, signal) => combine(retained.map(|_| None), signal.map(|_| ())),
    }
}

fn combine<T>(
    result: Result<T, DiagnosticError>,
    cleanup: Result<(), DiagnosticError>,
) -> Result<T, DiagnosticError> {
    match (result, cleanup) {
        (result, Ok(())) => result,
        (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(DiagnosticError::Cleanup {
            primary: Box::new(primary),
            cleanup: Box::new(cleanup),
        }),
    }
}

type CompletedExports = (PathBuf, [File; 2], [ExportCopy; 2]);

fn run_workspace(
    workspace: &mut OutputWorkspace,
    deadline: Instant,
    startup: StartupCancellation,
    bridge: Option<&Termination>,
    trace: &Arc<Trace>,
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<CompletedExports>, DiagnosticError> {
    if cancelled() {
        return Ok(None);
    }
    let path = workspace
        .path()
        .map_err(DiagnosticError::Output)?
        .to_owned();
    let (settings, checked) = preflight(workspace, SETTINGS)?;
    if Instant::now() >= deadline {
        return Err(phase("startup", "work deadline reached"));
    }
    let mut files = workspace
        .create_exports()
        .map_err(DiagnosticError::Output)?;
    let (sender, offers) = mpsc::sync_channel(2);
    let runtime = CheckedArchiveRuntime::start_diagnostic(
        settings,
        checked,
        startup.before(deadline),
        trace.clone(),
        Adapter::new(deadline, sender),
    )
    .map_err(|error| {
        if matches!(error, RuntimeError::Cancelled) && Instant::now() >= deadline {
            phase("startup", "work deadline reached")
        } else {
            DiagnosticError::Runtime(error)
        }
    })?;
    let control = runtime.control();
    if let Some(bridge) = bridge {
        bridge.publish(control.clone());
    }
    let stop = || cancelled() || bridge.is_some_and(Termination::stop_requested);
    let work = Work {
        deadline,
        control: &control,
        storage: &runtime.diagnostic_storage(),
        cancelled: &stop,
        #[cfg(test)]
        trace,
    };
    let completed = match work.exercise(trace, &offers, workspace, &mut files) {
        Ok(copies) if !work.cancelled() => Some(copies),
        Err(WorkError::Failed(error)) => {
            control.record_runtime_failure(RuntimeError::Interface(Box::new(error)));
            None
        }
        Ok(_) | Err(WorkError::Cancelled) => None,
    };
    drop(offers);
    runtime.shutdown().map_err(DiagnosticError::Runtime)?;
    Ok(completed
        .filter(|_| !stop())
        .map(|copies| (path, files, copies)))
}

fn settings_path(path: &Path) -> Result<&str, DiagnosticError> {
    path.to_str()
        .filter(|value| !value.chars().any(char::is_control))
        .ok_or(DiagnosticError::Settings(ConfigError::Invalid(
            "diagnostic storage path",
        )))
}

fn preflight(
    workspace: &OutputWorkspace,
    template: &str,
) -> Result<(Settings, StoragePreflight), DiagnosticError> {
    let roles = [
        StorageRole::Archive,
        StorageRole::State,
        StorageRole::Spool,
        StorageRole::Scratch,
    ];
    let mut input = template.to_owned();
    for (role, key) in roles
        .into_iter()
        .zip(["archive", "state", "spool", "scratch"])
    {
        let path = workspace.role_path(role).map_err(DiagnosticError::Output)?;
        let path = settings_path(&path)?;
        // For control-free UTF-8 paths, JSON and TOML basic strings use
        // compatible escaping for quotes and backslashes.
        let quoted = serde_json::to_string(path).expect("a string serializes");
        input.push_str(&format!("{key}_path = {quoted}\n"));
    }
    let settings = Settings::parse(&input).map_err(DiagnosticError::Settings)?;
    let (camera, detection, audio, recording) = (
        settings.camera(),
        settings.detection(),
        settings.audio(),
        settings.recording(),
    );
    if (
        camera.input_fps,
        camera.output_fps,
        detection.fps,
        detection.confirmation_ms,
    ) != (30, 15, 15, 100)
        || !audio.enabled
        || audio.sample_rate_hz != 16_000
        || !matches!(recording.encoder, crate::config::Encoder::Software)
        || settings.control_origins() != [(ACTOR, ROUTE)]
        || settings.delivery_routes() != [ROUTE]
    {
        return Err(DiagnosticError::Settings(ConfigError::Invalid(
            "synthetic diagnostic",
        )));
    }
    let checked = StoragePreflight::check(&settings).map_err(DiagnosticError::Storage)?;
    for role in roles {
        checked
            .verify_reopened(role, workspace.role_directory(role))
            .map_err(DiagnosticError::Storage)?;
    }
    Ok((settings, checked))
}

fn phase(stage: &'static str, cause: &'static str) -> DiagnosticError {
    DiagnosticError::Phase { stage, cause }
}

enum WorkError {
    Cancelled,
    Failed(DiagnosticError),
}

impl From<DiagnosticError> for WorkError {
    fn from(error: DiagnosticError) -> Self {
        Self::Failed(error)
    }
}

type WorkResult<T> = Result<T, WorkError>;

struct ExportCopy {
    version: FileVersion,
    bytes: u64,
    digest: [u8; 32],
}

impl ExportCopy {
    fn matches(&self, file: &File) -> std::io::Result<bool> {
        if FileVersion::read(file)? != self.version {
            return Ok(false);
        }
        let mut hash = Sha256::new();
        let mut buffer = [0; 32 * 1024];
        let mut offset = 0;
        while offset < self.bytes {
            let count = (self.bytes - offset).min(buffer.len() as u64) as usize;
            file.read_exact_at(&mut buffer[..count], offset)?;
            hash.update(&buffer[..count]);
            offset += count as u64;
        }
        Ok(hash.finalize()[..] == self.digest && FileVersion::read(file)? == self.version)
    }
}

impl OutputWorkspace {
    fn check_copies(
        &self,
        files: &[File; 2],
        copies: &[ExportCopy; 2],
    ) -> Result<(), DiagnosticError> {
        self.verify_exports(files.each_ref().map(AsFd::as_fd))
            .map_err(DiagnosticError::Output)?;
        for (file, copy) in files.iter().zip(copies) {
            if !copy
                .matches(file)
                .map_err(|_| phase("export custody", "export read failed"))?
            {
                return Err(phase("export custody", "export content changed"));
            }
        }
        self.verify_exports(files.each_ref().map(AsFd::as_fd))
            .map_err(DiagnosticError::Output)
    }
}

struct Work<'a> {
    deadline: Instant,
    control: &'a Control,
    storage: &'a Weak<Mutex<MediaStorage>>,
    cancelled: &'a dyn Fn() -> bool,
    #[cfg(test)]
    trace: &'a Trace,
}

impl Work<'_> {
    fn exercise(
        &self,
        trace: &Trace,
        offers: &mpsc::Receiver<Offer>,
        workspace: &OutputWorkspace,
        files: &mut [File; 2],
    ) -> WorkResult<[ExportCopy; 2]> {
        self.command(Command::Arm, DesiredState::Armed, "arm")?;
        let recording = self.wait("detector confirmation", || Ok(trace.recording()?))?;

        let stage = "preview readiness";
        let preview = self.wait(stage, || {
            Ok(self
                .recent(recording.incident, stage)?
                .and_then(|event| event.preview)
                .map(MediaHandle::media))
        })?;
        let pending_preview = self.receive_offer(offers, preview)?;
        let held = Self {
            deadline: self.deadline.min(pending_preview.deadline),
            ..*self
        };
        let mut source = held.open_revision(preview, stage)?;
        let preview_schedule =
            trace.preview_schedule(&recording, preview, source.output_generation())?;
        held.require_open_original(&recording)?;
        let preview_copy = held.copy_export(&mut source, &mut files[1], "preview export")?;
        held.require_open_original(&recording)?;
        drop(source);

        held.wait("committed A/V", || {
            Ok(trace.covered(&recording).then_some(()))
        })?;
        held.command(Command::Disarm, DesiredState::Disarmed, "disarm")?;
        let stage = "original readiness";
        let (original, original_schedule) =
            held.wait(stage, || Ok(trace.original_schedule(&recording)?))?;
        #[cfg(test)]
        trace.original_export_started();
        let mut source = held.open_revision(original, stage)?;
        let original_copy = held.copy_export(&mut source, &mut files[0], "original export")?;
        let copies = [original_copy, preview_copy];
        drop(source);

        held.verify_export(&files[1], &preview_schedule, "preview decode", true)?;
        #[cfg(test)]
        trace.original_decode_started();
        held.verify_export(&files[0], &original_schedule, "original decode", false)?;
        #[cfg(test)]
        trace.decoded_pair(original_schedule.flashes, preview_schedule.flashes);

        held.check("durable receipts")?;
        let verify_copies = || workspace.check_copies(files, &copies);
        let identity = held.accept_offer(preview, pending_preview, verify_copies)?;
        self.settle_receipt(preview, identity)?;
        let pending_original = self.receive_offer(offers, original)?;
        let identity = self.accept_offer(original, pending_original, verify_copies)?;
        self.settle_receipt(original, identity)?;
        self.check("durable receipts")?;
        Ok(copies)
    }

    fn cancelled(&self) -> bool {
        (self.cancelled)() || self.control.is_shutting_down()
    }

    fn check(&self, stage: &'static str) -> WorkResult<()> {
        if self.cancelled() {
            Err(WorkError::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(phase(stage, "work deadline reached").into())
        } else {
            Ok(())
        }
    }

    fn failed<T>(&self, stage: &'static str, cause: &'static str) -> WorkResult<T> {
        self.check(stage)?;
        Err(phase(stage, cause).into())
    }

    fn wait<T>(
        &self,
        stage: &'static str,
        mut get: impl FnMut() -> WorkResult<Option<T>>,
    ) -> WorkResult<T> {
        loop {
            self.check(stage)?;
            if let Some(value) = get()? {
                return Ok(value);
            }
            thread::sleep(POLL.min(self.deadline.saturating_duration_since(Instant::now())));
        }
    }

    fn ticket<T>(&self, mut ticket: RequestTicket<T>, stage: &'static str) -> WorkResult<T> {
        self.wait(stage, || match ticket.try_recv() {
            Ok(reply) if reply.requester == ORIGIN => Ok(Some(reply.result)),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            _ => self.failed(stage, "typed request lost its reply"),
        })
    }

    fn command(
        &self,
        command: Command,
        desired: DesiredState,
        stage: &'static str,
    ) -> WorkResult<()> {
        self.wait(stage, || {
            let ticket = match self.control.submit(ORIGIN, command) {
                Ok(ticket) => ticket,
                Err(Admission::Busy) => return Ok(None),
                Err(Admission::Stopped) => {
                    return self.failed(stage, "typed control admission stopped");
                }
            };
            match self.ticket(ticket, stage)? {
                Reply::Acknowledged(actual) if actual == desired => Ok(Some(())),
                Reply::Busy | Reply::WriteFailed(StorageError::Busy) => Ok(None),
                _ => self.failed(stage, "typed control was rejected"),
            }
        })
    }

    fn recent(
        &self,
        incident: IncidentId,
        stage: &'static str,
    ) -> WorkResult<Option<EventSummary>> {
        let ticket = match self.control.submit_event(ORIGIN, EventCommand::Recent) {
            Ok(ticket) => ticket,
            Err(Admission::Busy) => return Ok(None),
            Err(Admission::Stopped) => return self.failed(stage, "event lookup admission stopped"),
        };
        match self.ticket(ticket, stage)? {
            Ok(EventReply::Recent(events)) => Ok(events
                .into_iter()
                .find(|event| event.incident.id == incident)),
            Err(
                crate::service::EventError::Busy
                | crate::service::EventError::Storage(StorageError::Busy),
            ) => Ok(None),
            _ => self.failed(stage, "event lookup failed"),
        }
    }

    fn open_revision(&self, media: EventMedia, stage: &'static str) -> WorkResult<EventReader> {
        self.wait(stage, || {
            let ticket = match self.control.open_diagnostic_revision(ORIGIN, media) {
                Ok(ticket) => ticket,
                Err(Admission::Busy) => return Ok(None),
                Err(Admission::Stopped) => {
                    return self.failed(stage, "playback admission stopped");
                }
            };
            match self.ticket(ticket, stage)? {
                Ok(EventReply::Opened(source)) => Ok(Some(source)),
                Err(
                    crate::service::EventError::Busy
                    | crate::service::EventError::Storage(StorageError::Busy)
                    | crate::service::EventError::Unavailable,
                ) => Ok(None),
                _ => self.failed(stage, "authorized playback failed"),
            }
        })
    }

    fn copy_export(
        &self,
        source: &mut EventReader,
        file: &mut File,
        stage: &'static str,
    ) -> WorkResult<ExportCopy> {
        let mut hash = Sha256::new();
        let mut bytes = 0;
        let mut buffer = [0; 32 * 1024];
        loop {
            self.check(stage)?;
            let count = source
                .read(&mut buffer)
                .map_err(|_| phase(stage, "playback read failed"))?;
            if count == 0 {
                break;
            }
            bytes += count as u64;
            if bytes > EXPORT_LIMIT {
                return self.failed(stage, "export exceeds byte limit");
            }
            hash.update(&buffer[..count]);
            file.write_all(&buffer[..count])
                .map_err(|_| phase(stage, "export write failed"))?;
        }
        file.sync_all()
            .map_err(|_| phase(stage, "export sync failed"))?;
        let version = FileVersion::read(file).map_err(|_| phase(stage, "export stat failed"))?;
        if file
            .metadata()
            .map_err(|_| phase(stage, "export stat failed"))?
            .len()
            != bytes
        {
            return self.failed(stage, "export length changed");
        }
        Ok(ExportCopy {
            version,
            bytes,
            digest: hash.finalize().into(),
        })
    }

    fn verify_export(
        &self,
        file: &File,
        schedule: &timeline::Schedule,
        stage: &'static str,
        preview: bool,
    ) -> WorkResult<()> {
        let held = file
            .try_clone()
            .map_err(|_| phase(stage, "export descriptor duplication failed"))?;
        let error = match diagnostic_media::verify_export(
            held,
            &schedule.flashes,
            &schedule.crop,
            preview,
            self.deadline,
            || self.cancelled(),
        ) {
            Ok(markers) => {
                if markers.iter().zip(&schedule.tones).all(|(marker, tone)| {
                    marker.tone.abs_diff(*tone) <= diagnostic_media::MARKER_TOLERANCE
                }) {
                    return Ok(());
                }
                VerifyError::Alignment
            }
            Err(VerifyError::Cancelled) if self.cancelled() => return Err(WorkError::Cancelled),
            Err(error) => error,
        };
        Err(DiagnosticError::Decode { stage, error }.into())
    }

    fn receive_offer(
        &self,
        offers: &mpsc::Receiver<Offer>,
        media: EventMedia,
    ) -> WorkResult<Offer> {
        let stage = "durable receipts";
        let offer = self.wait(stage, || match offers.try_recv() {
            Ok(offer) => Ok(Some(offer)),
            Err(mpsc::TryRecvError::Empty) => Ok(None),
            Err(mpsc::TryRecvError::Disconnected) => {
                Err(phase(stage, "delivery adapter stopped").into())
            }
        })?;
        let identity = offer.identity;
        if identity.route != ROUTE
            || identity.part.ordinal != 0
            || !self.dispatch_matches(media, identity, None)?
        {
            return Err(phase(stage, "dispatch identity mismatch").into());
        }
        Ok(offer)
    }

    fn accept_offer(
        &self,
        media: EventMedia,
        offer: Offer,
        verify_copies: impl FnOnce() -> Result<(), DiagnosticError>,
    ) -> WorkResult<adapter::Identity> {
        let stage = "durable receipts";
        let identity = offer.identity;
        if !self.dispatch_matches(media, identity, None)? {
            return self.failed(stage, "dispatch identity mismatch");
        }
        self.check(stage)?;
        verify_copies()?;
        self.check(stage)?;
        if !offer.accept() {
            return self.failed(stage, "delivery attempt expired");
        }
        #[cfg(test)]
        self.trace.acknowledged();
        Ok(identity)
    }

    fn settle_receipt(&self, media: EventMedia, identity: adapter::Identity) -> WorkResult<()> {
        let stage = "durable receipts";
        let receipt = identity.receipt();
        self.wait(stage, || {
            Ok(self
                .dispatch_matches(media, identity, Some(&receipt))?
                .then_some(()))
        })
    }

    fn dispatch_matches(
        &self,
        media: EventMedia,
        identity: adapter::Identity,
        receipt: Option<&str>,
    ) -> WorkResult<bool> {
        self.storage_lookup("durable receipts", |store| {
            store.diagnostic_dispatch(
                media,
                identity.route,
                identity.part,
                identity.attempt,
                receipt,
            )
        })
    }

    fn require_open_original(&self, recording: &timeline::Recording) -> WorkResult<()> {
        let stage = "preview export";
        if !self.storage_lookup(stage, |store| {
            store.diagnostic_archive_open(recording.incident, recording.media)
        })? {
            return self.failed(stage, "matching original is no longer open");
        }
        Ok(())
    }

    fn storage_lookup<T>(
        &self,
        stage: &'static str,
        lookup: impl Fn(&MediaStorage) -> Result<T, MediaError>,
    ) -> WorkResult<T> {
        self.wait(stage, || {
            let storage = self
                .storage
                .upgrade()
                .ok_or_else(|| phase(stage, "storage owner stopped"))?;
            let store = match storage.try_lock() {
                Ok(store) => store,
                Err(TryLockError::WouldBlock) => return Ok(None),
                Err(TryLockError::Poisoned(_)) => {
                    return Err(phase(stage, "storage owner failed").into());
                }
            };
            match lookup(&store) {
                Ok(value) => Ok(Some(value)),
                Err(MediaError::State(StorageError::Busy)) => Ok(None),
                Err(_) => Err(phase(stage, "checked storage lookup failed").into()),
            }
        })
    }
}

// Fixed synthetic settings are parsed through the ordinary configuration
// validator. The one-second pre-roll keeps the stable detector prelude out
// of the original's shared A/V marker interval. The recording cap leaves
// time to open and copy the live preview before a natural rollover.
const SETTINGS: &str = r#"
[camera]
device = "/dev/synthetic-diagnostic"
input_format = "h264"
width = 320
height = 180
input_fps = 30
output_fps = 15
startup_timeout_seconds = 10

[audio]
enabled = true
device = "synthetic"
sample_rate_hz = 16000
bitrate_kbps = 64

[detection]
width = 64
height = 36
fps = 15
pixel_threshold = 20
min_changed_pixels = 64
confirmation_ms = 100
max_sample_gap_ms = 150
background_seconds = 30

[recording]
encoder = "software"
bitrate_kbps = 256
pre_roll_seconds = 1
quiet_seconds = 10
max_recording_seconds = 12
segment_seconds = 1
max_segment_bytes = 262144
pre_roll_bytes = 1048576
capture_queue_segments = 12
pending_parts = 4
finalize_workers = 1

[delivery]
video_max_bytes = 2000000
pending_jobs = 8
archive_workers = 1
max_attempts = 2
retry_initial_seconds = 1
retry_max_seconds = 2
attempt_timeout_seconds = 60

[authorization]
control = [{actor = 1001, route = 2001}]
delivery_routes = [2001]

[storage]
retention_days = 1
min_archive_free_bytes = 1048576
spool_bytes = 33554432
scratch_bytes = 33554432
"#;

#[cfg(test)]
mod tests;
