//! Supervised Linux capture and a transport-neutral media handoff.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    fs::{File, OpenOptions},
    io::{self, BufReader, Write},
    mem::MaybeUninit,
    os::{
        fd::{AsFd, AsRawFd, FromRawFd, RawFd},
        unix::{
            fs::{FileExt, MetadataExt, OpenOptionsExt},
            net::UnixStream,
            process::{CommandExt, ExitStatusExt},
        },
    },
    path::{Path, PathBuf},
    process::{Child, ChildStderr, ChildStdout, Command, Stdio},
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{SyncSender, sync_channel},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::{
    config::{AudioSettings, CameraSettings, Encoder, InputFormat, Settings},
    detection::DetectorConfig,
    encoding::{
        self, AAC_SAMPLES, AnnexB, CLOCK, Framed, PMT_PID, Packet, Pes, STREAM_PID, TS_SIZE,
        adts_length, nanos, optional_read, rounded, ticks, unwrap,
    },
};

pub use crate::encoding::{AudioFormat, VideoEncoder, VideoFormat};

const POLL: Duration = Duration::from_millis(20);
const STOP_TIMEOUT: Duration = Duration::from_secs(2);
const SOURCE_CLOCK_TOLERANCE: Duration = Duration::from_millis(250);
const MAX_READ: usize = 64 * 1024;
const REOPEN_BACKOFF_MS: [u64; 3] = [100, 200, 400];
const DECODE_DIAGNOSTIC_WINDOW: Duration = Duration::from_millis(100);

fn video_gap_limit(input_fps: u32) -> i64 {
    i64::from((3 * CLOCK as u32).div_ceil(input_fps))
}

fn v4l2_decode_options(
    command: &mut Command,
    deadline: Instant,
    cancelled: &AtomicBool,
) -> Result<(), SourceFailure> {
    // Probe the installed CLI switch without opening a device.
    const DROP_CHANGED_ARGS: [&str; 2] = ["-drop_changed", "1"];
    let mut probe = ReapedChild(
        Command::new(command.get_program())
            .args(DROP_CHANGED_ARGS)
            .arg("-version")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| SourceFailure::Unavailable)?,
    );
    loop {
        if cancelled.load(Ordering::Acquire) {
            return Err(SourceFailure::Unavailable);
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(SourceFailure::Timeout);
        }
        if let Some(status) = probe.0.try_wait().map_err(|_| SourceFailure::ProcessExit)? {
            // The newer input option drops changed frames instead of
            // rebuilding the graph. The legacy decoder option drops them
            // before graph input, with automatic reinitialization disabled.
            if status.success() {
                command.args(DROP_CHANGED_ARGS);
            } else {
                command.args(["-reinit_filter", "0", "-flags", "+drop_changed"]);
            }
            return Ok(());
        }
        thread::sleep(remaining.min(POLL));
    }
}

fn v4l2_timing(origin: i64, input_fps: u32, timeout: Duration) -> String {
    let future = CLOCK / 4;
    let past = ticks(timeout, CLOCK) + future;
    let gap = video_gap_limit(input_fps);
    // time(0) is realtime in seconds, just like V4L2's absolute clock.
    // Register 0 latches the first rejection after an anchor. A return of
    // 0 drops the frame, 1 selects the media path, and 2 selects diagnostics.
    format!(
        "[clock]select=n=2:e='if(ld(0),0,\
         st(1,gt(pts,0)*gte(pts,{origin})*between(pts-time(0)*{CLOCK},-{past},{future}));\
         if(isnan(prev_selected_pts),ld(1),\
         if(ld(1)*between(pts-prev_selected_pts,1,{gap}),1,st(0,1)+1)))'\
         [anchored][reset];\
         [reset]showinfo@reset=checksum=0,nullsink;\
         [anchored]setpts=PTS-{origin}[accepted];"
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaptureError {
    AlreadyActive,
    Cancelled,
    ScratchUnavailable,
    ScratchRejected(crate::storage::PreflightError),
    InvalidSyntheticInput,
    WorkerStart,
    WorkerFailed,
    ShutdownTimeout,
}

impl fmt::Display for CaptureError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::AlreadyActive => "capture still owns a session",
            Self::Cancelled => "capture startup was cancelled",
            Self::ScratchRejected(error) => return error.fmt(formatter),
            Self::ScratchUnavailable => "cannot reserve private capture scratch",
            Self::InvalidSyntheticInput => "invalid generated media settings",
            Self::WorkerStart => "cannot start capture worker",
            Self::WorkerFailed => "capture worker failed",
            Self::ShutdownTimeout => "capture has not released its resources",
        })
    }
}

impl std::error::Error for CaptureError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ScratchRejected(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Camera,
    Microphone,
}

impl Source {
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Camera => 0,
            Self::Microphone => 1,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackState {
    Disabled,
    Starting,
    Running,
    Reopening,
    Exhausted,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrackStatus {
    pub state: TrackState,
    pub generation: u64,
    pub discontinuities: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CaptureStatus {
    pub camera: TrackStatus,
    pub microphone: TrackStatus,
    pub encoder: VideoEncoder,
    /// Page-rounded charge for open, queued and leased units.
    pub scratch_used: u64,
}

/// Processing path verified by the running camera generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoPath {
    /// Software decode and encode.
    Software,
    /// Software decode and VA-API encode.
    VaapiEncode,
    /// VA-API decode and encode.
    VaapiDecodeEncode,
}

impl VideoPath {
    fn encoder(self) -> VideoEncoder {
        match self {
            Self::Software => VideoEncoder::Software,
            Self::VaapiEncode | Self::VaapiDecodeEncode => VideoEncoder::Vaapi,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gap {
    SourceInterrupted,
    UnsafeCut,
    TimestampReset,
    UnitLimit,
    QueueFull,
    ScratchLimit,
    ScratchIo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceFailure {
    Unavailable,
    EncoderUnavailable,
    EncoderFailed,
    BoundaryTimeout,
    EndOfInput,
    ProcessExit,
    Timeout,
    TimestampReset,
    InvalidOutput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    Started,
    Lost(SourceFailure),
    AudioDegraded(SourceFailure),
    Reopening { attempt: u8 },
    Recovered,
    RetryExhausted,
    EncoderFallback(SourceFailure),
    Discontinuity(Gap),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CaptureEvent {
    pub source: Source,
    pub generation: u64,
    /// Session-relative host monotonic time of the latest occurrence.
    pub at: Duration,
    pub kind: EventKind,
    pub occurrences: u64,
    /// This timestamp discontinuity was emitted with a camera loss.
    pub accompanies_camera_loss: bool,
}

impl CaptureEvent {
    pub(crate) fn enqueue(mut self, events: &mut VecDeque<Self>) {
        // Keep separate bounded slots for standalone rejections and loss companions.
        if let Some(index) = events.iter().position(|old| {
            old.source == self.source
                && old.kind == self.kind
                && old.accompanies_camera_loss == self.accompanies_camera_loss
        }) && let Some(old) = events.remove(index)
        {
            self.occurrences = self.occurrences.saturating_add(old.occurrences);
        }
        events.push_back(self);
    }
}

/// Ordered camera transitions for service notice selection.
#[derive(Clone, Copy)]
pub(crate) struct CameraNoticeEvent {
    pub(crate) event: CaptureEvent,
    pub(crate) decoder_rejected: bool,
}

#[derive(Default)]
pub(crate) struct CameraNoticeQueue {
    events: VecDeque<CameraNoticeEvent>,
    dropped_recovery: bool,
}

pub(crate) struct MediaObservation {
    pub(crate) events: Vec<CaptureEvent>,
    pub(crate) camera_notices: Vec<CameraNoticeEvent>,
    pub(crate) camera_notices_pending: bool,
    pub(crate) camera_recovery_dropped: bool,
    pub(crate) camera_state: TrackState,
    pub(crate) elapsed: Duration,
}

impl CameraNoticeQueue {
    pub(crate) fn observe(&mut self, mut event: CaptureEvent, mut decoder_rejected: bool) {
        const LIMIT: usize = 64;
        // The loss already reports its companion timestamp rejection.
        if event.source != Source::Camera || event.accompanies_camera_loss {
            return;
        }
        match event.kind {
            EventKind::Lost(_) | EventKind::Discontinuity(Gap::TimestampReset) => {
                // A recovery closes the outage even if the public queue has
                // coalesced it with a later recovery.
                if let Some(index) = self
                    .events
                    .iter()
                    .enumerate()
                    .rev()
                    .take_while(|(_, old)| old.event.kind != EventKind::Recovered)
                    .find_map(|(index, old)| (old.event.kind == event.kind).then_some(index))
                {
                    let old = self.events.remove(index).unwrap();
                    if event.kind == EventKind::Lost(SourceFailure::ProcessExit) {
                        event.at = old.event.at;
                    }
                    event.occurrences = event.occurrences.saturating_add(old.event.occurrences);
                    decoder_rejected |= old.decoder_rejected;
                }
            }
            EventKind::Recovered | EventKind::EncoderFallback(_) => {}
            _ => return,
        }
        if self.events.len() == LIMIT {
            let dropped = self.events.pop_front().unwrap();
            self.dropped_recovery |= dropped.event.kind == EventKind::Recovered;
        }
        self.events.push_back(CameraNoticeEvent {
            event,
            decoder_rejected,
        });
    }

    pub(crate) fn drain(
        &mut self,
        events: &mut VecDeque<CaptureEvent>,
        limit: usize,
        camera_state: TrackState,
        elapsed: Duration,
    ) -> MediaObservation {
        MediaObservation {
            events: events.drain(..limit.min(events.len())).collect(),
            camera_notices: self.events.drain(..limit.min(self.events.len())).collect(),
            camera_notices_pending: self
                .events
                .iter()
                .any(|entry| matches!(entry.event.kind, EventKind::Lost(_) | EventKind::Recovered)),
            camera_recovery_dropped: std::mem::take(&mut self.dropped_recovery),
            camera_state,
            elapsed,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timing {
    pub generation: u64,
    /// Signed nanoseconds from the session epoch. AAC priming can precede it.
    pub presentation_ns: i64,
    pub decode_ns: i64,
    pub playable_duration: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RandomAccess {
    ClosedIdr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// Video-only MPEG-TS containing PAT/PMT and an in-band SPS/PPS at the IDR.
    H264 {
        format: VideoFormat,
        boundary: RandomAccess,
        frames: u32,
    },
    AacLc {
        format: AudioFormat,
        /// Total decoded samples in the access unit, including unusable samples.
        samples: u16,
        priming: u16,
        padding: u16,
    },
}

impl Codec {
    pub(crate) fn source(self) -> Source {
        match self {
            Self::H264 { .. } => Source::Camera,
            Self::AacLc { .. } => Source::Microphone,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnitInfo {
    pub timing: Timing,
    pub codec: Codec,
    pub bytes: u64,
}

pub struct GraySample {
    pub generation: u64,
    pub timestamp: Duration,
    pub width: usize,
    pub height: usize,
    pub pixels: Vec<u8>,
}

/// A read-only, revocable right to one complete encoded unit.
pub struct MediaLease {
    info: UnitInfo,
    scratch_bytes: u64,
    id: u64,
    shared: Weak<Shared>,
}

impl MediaLease {
    #[cfg(test)]
    pub(crate) fn empty_fixture() -> Self {
        Self {
            info: UnitInfo {
                timing: Timing {
                    generation: 1,
                    presentation_ns: 0,
                    decode_ns: 0,
                    playable_duration: Duration::ZERO,
                },
                codec: Codec::AacLc {
                    format: AudioFormat {
                        sample_rate_hz: 16_000,
                    },
                    samples: 0,
                    priming: 0,
                    padding: 0,
                },
                bytes: 0,
            },
            id: 0,
            scratch_bytes: 0,
            shared: Weak::new(),
        }
    }

    /// A distinct unreadable lease covering one second from `at`.
    #[cfg(test)]
    pub(crate) fn history_fixture(at: Duration) -> Self {
        static ORDINAL: AtomicU64 = AtomicU64::new(1);
        let mut lease = Self::empty_fixture();
        lease.id = ORDINAL.fetch_add(1, Ordering::Relaxed);
        let at = i64::try_from(at.as_nanos()).unwrap();
        lease.info.timing.presentation_ns = at;
        lease.info.timing.decode_ns = at;
        lease.info.timing.playable_duration = Duration::from_secs(1);
        lease.info.bytes = 1;
        lease.scratch_bytes = 1;
        lease
    }

    pub fn info(&self) -> UnitInfo {
        self.info
    }

    pub(crate) fn scratch_bytes(&self) -> u64 {
        self.scratch_bytes
    }

    pub(crate) fn session_ordinal(&self) -> u64 {
        self.id
    }

    /// Lend the same anonymous file to a separately budgeted consumer.
    /// The recorder's original lease still controls the capture byte charge.
    pub(crate) fn lend(&self) -> io::Result<Option<LentUnit>> {
        let revoked = || io::Error::from(io::ErrorKind::BrokenPipe);
        let shared = self.shared.upgrade().ok_or_else(revoked)?;
        let draft = {
            let state = shared.lock();
            if shared.leases_revoked() {
                return Err(revoked());
            }
            Arc::clone(&state.units.get(&self.id).ok_or_else(revoked)?.1)
        };
        // Mounted scratch must never be pinned beyond the recorder's lease.
        if !draft.loanable {
            return Ok(None);
        }
        let file = draft
            .file
            .as_ref()
            .expect("published draft has a file")
            .try_clone()?;
        Ok(Some(LentUnit {
            info: self.info,
            charged: draft.charged,
            file,
            shared: self.shared.clone(),
            _scratch: Arc::clone(&draft.scratch),
        }))
    }

    /// Reads at most 64 KiB per call. Returns BrokenPipe after revocation.
    pub fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<usize> {
        let revoked = || io::Error::from(io::ErrorKind::BrokenPipe);
        let shared = self.shared.upgrade().ok_or_else(revoked)?;
        if shared.leases_revoked() {
            return Err(revoked());
        }
        let draft = {
            let state = shared.lock();
            if shared.leases_revoked() {
                return Err(revoked());
            }
            Arc::clone(&state.units.get(&self.id).ok_or_else(revoked)?.1)
        };
        if offset >= self.info.bytes {
            return Ok(0);
        }
        let length = buffer.len().min(MAX_READ);
        #[cfg(test)]
        if let Some(before_read) = &shared.before_read {
            before_read();
        }
        let result = draft
            .file
            .as_ref()
            .expect("published draft has a file")
            .read_at(&mut buffer[..length], offset);
        if shared.leases_revoked() {
            return Err(revoked());
        }
        result
    }
}

impl Drop for MediaLease {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.upgrade() {
            let removed = shared.lock().units.remove(&self.id);
            drop(removed);
        }
    }
}

/// A separately budgeted read of capture scratch. Retain the scratch owner
/// until the duplicate descriptor closes so source release still fences reads.
pub(crate) struct LentUnit {
    pub(crate) info: UnitInfo,
    pub(crate) charged: u64,
    file: File,
    shared: Weak<Shared>,
    _scratch: Arc<Scratch>,
}

impl LentUnit {
    pub(crate) fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<usize> {
        let revoked = || io::Error::from(io::ErrorKind::BrokenPipe);
        let shared = self.shared.upgrade().ok_or_else(revoked)?;
        if shared.leases_revoked() {
            return Err(revoked());
        }
        #[cfg(test)]
        if let Some(before_read) = &shared.before_read {
            before_read();
        }
        let length = buffer.len().min(MAX_READ);
        let read = self.file.read_at(&mut buffer[..length], offset);
        if shared.leases_revoked() {
            return Err(revoked());
        }
        read
    }
}

/// Timing and fault controls for one FFmpeg-generated input.
#[derive(Debug, Default, Clone, Copy)]
pub struct SyntheticTrack {
    pub start_delay: Duration,
    /// End the first generation after this much source time.
    pub first_run: Option<Duration>,
    /// Leave the source unavailable on every reopen attempt.
    pub fail_reopens: bool,
}

#[derive(Debug, Default, Clone, Copy)]
pub enum SyntheticVaapi {
    #[default]
    Unavailable,
    /// Use a software stream while exercising hardware selection and recovery.
    Emulated,
    /// Inject an encoder failure after the given duration of generated media.
    FailsAfter(Duration),
}

#[derive(Debug, Default, Clone, Copy)]
pub enum SyntheticVideoCuts {
    #[default]
    Normal,
    /// Omit the first cut after the opening IDR.
    MissingFirst,
    /// Flag an inter picture as random access at the first cut deadline.
    FalseFirst,
    /// Hide all random-access signals after the opening IDR.
    SuppressAfterFirst,
}

/// Generated, repeating white flashes and 1 kHz tones on common second
/// boundaries. Fault controls never open a camera, microphone or render node.
#[derive(Debug, Default, Clone, Copy)]
pub struct SyntheticInput {
    pub video: SyntheticTrack,
    pub audio: SyntheticTrack,
    /// Extend the first synthetic microphone outage before reopening.
    pub audio_reopen_delay: Duration,
    pub vaapi: SyntheticVaapi,
    pub audio_clock_ppm: i32,
    /// Offset alternate flash and tone onsets for the hosted A/V fixture.
    #[cfg(test)]
    pub(crate) staggered_markers: bool,
    /// Use a sustained flash followed by a static scene for stop tests.
    pub single_video_flash: bool,
    /// Start a second flash 550 ms long in the single-flash fixture.
    pub second_video_flash_at: Option<Duration>,
    /// Perturb cut detection during the initial video generation.
    pub video_cuts: SyntheticVideoCuts,
    /// Use the diagnostic source-clock schedule after an initial stable interval.
    pub diagnostic_markers: bool,
}

// This phase leaves at least one 30 fps input period before the next
// 15 fps output frame. The upward FPS rounding gives a stable flash onset.
pub(crate) const DIAGNOSTIC_FIRST_FLASH_NS: i64 = 2_420_000_000;
pub(crate) const DIAGNOSTIC_FLASH_PERIOD_NS: i64 = 1_000_000_000;
pub(crate) const DIAGNOSTIC_FLASH_WIDTH_NS: i64 = 240_000_000;
pub(crate) const DIAGNOSTIC_FLASH_COUNT: usize = 6;

fn marker_gate(input: SyntheticInput, clock: &str) -> String {
    if input.diagnostic_markers {
        let seconds = |ns| std::time::Duration::from_nanos(ns as u64).as_secs_f64();
        let phase = seconds(DIAGNOSTIC_FIRST_FLASH_NS);
        let period = seconds(DIAGNOSTIC_FLASH_PERIOD_NS);
        let width = seconds(DIAGNOSTIC_FLASH_WIDTH_NS);
        let end = phase + DIAGNOSTIC_FLASH_COUNT as f64 * period;
        return format!(
            "gte({clock},{phase})*lt({clock},{end})*lt(mod({clock}-{phase},{period}),{width})"
        );
    }
    #[cfg(test)]
    if input.staggered_markers {
        return format!(
            "between(mod({clock},1),0.38*mod(floor({clock}),2),0.24+0.38*mod(floor({clock}),2))"
        );
    }
    format!("lt(mod({clock},1),0.24)")
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PhysicalOpen {
    VerifyScratch,
    ScratchLock,
    ScratchFile,
    DeviceStart,
}

#[cfg(test)]
type PhysicalOpenProbe = Box<dyn Fn(PhysicalOpen)>;

#[cfg(test)]
thread_local! {
    static PHYSICAL_OPEN_PROBE: std::cell::RefCell<Option<PhysicalOpenProbe>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(test)]
pub(crate) fn with_physical_open_probe<T>(
    probe: impl Fn(PhysicalOpen) + 'static,
    open: impl FnOnce() -> T,
) -> T {
    PHYSICAL_OPEN_PROBE.with(|slot| {
        let previous = slot.replace(Some(Box::new(probe)));
        let result = open();
        slot.replace(previous);
        result
    })
}

#[cfg(test)]
fn observe_physical_open(stage: PhysicalOpen) {
    PHYSICAL_OPEN_PROBE.with(|slot| {
        if let Some(probe) = slot.borrow().as_ref() {
            probe(stage);
        }
    });
}

pub struct Capture<'a> {
    settings: &'a Settings,
    checked: Option<&'a crate::storage::StoragePreflight>,
    active: Weak<Scratch>,
}

impl<'a> Capture<'a> {
    pub fn new(settings: &'a Settings) -> Self {
        Self::with_checked_storage(settings, None)
    }

    pub(crate) fn with_checked_storage(
        settings: &'a Settings,
        checked: Option<&'a crate::storage::StoragePreflight>,
    ) -> Self {
        Self {
            settings,
            checked,
            active: Weak::new(),
        }
    }

    pub(crate) fn has_active_session(&self) -> bool {
        self.active.upgrade().is_some()
    }

    /// Start supervised V4L2 and optional ALSA acquisition. Device startup is
    /// asynchronous. Use the track states or events to observe readiness.
    pub fn start(&mut self) -> Result<CaptureSession, CaptureError> {
        self.start_surveillance(Arc::default())
    }

    pub(crate) fn start_surveillance(
        &mut self,
        cancelled: Arc<AtomicBool>,
    ) -> Result<CaptureSession, CaptureError> {
        self.start_with(None, true, true, cancelled)
    }

    /// Start temporary video without a microphone or detector stream.
    pub fn start_video_only(&mut self) -> Result<CaptureSession, CaptureError> {
        self.start_temporary(false, Arc::default())
    }

    /// Start temporary video and configured audio without a detector stream.
    pub fn start_manual_clip(&mut self) -> Result<CaptureSession, CaptureError> {
        self.start_temporary(true, Arc::default())
    }

    pub(crate) fn start_temporary(
        &mut self,
        audio: bool,
        cancelled: Arc<AtomicBool>,
    ) -> Result<CaptureSession, CaptureError> {
        self.start_with(None, audio, false, cancelled)
    }

    /// Start the same capture pipeline with generated inputs and anonymous
    /// kernel tmpfs scratch. The configured byte and queue limits still apply.
    pub fn start_synthetic(
        &mut self,
        input: SyntheticInput,
    ) -> Result<CaptureSession, CaptureError> {
        self.start_synthetic_surveillance(input, Arc::default())
    }

    pub(crate) fn start_synthetic_surveillance(
        &mut self,
        input: SyntheticInput,
        cancelled: Arc<AtomicBool>,
    ) -> Result<CaptureSession, CaptureError> {
        self.synthetic(input, true, true, cancelled)
    }

    /// Start temporary capture with generated video and optional generated audio.
    pub fn start_synthetic_manual(
        &mut self,
        input: SyntheticInput,
        audio: bool,
    ) -> Result<CaptureSession, CaptureError> {
        self.synthetic(input, audio, false, Arc::default())
    }

    fn synthetic(
        &mut self,
        input: SyntheticInput,
        audio: bool,
        detection: bool,
        cancelled: Arc<AtomicBool>,
    ) -> Result<CaptureSession, CaptureError> {
        if !(-5_000..=5_000).contains(&input.audio_clock_ppm)
            || input.audio_reopen_delay > Duration::from_secs(3600)
            || input.second_video_flash_at.is_some_and(|start| {
                !input.single_video_flash
                    || start <= Duration::from_millis(1550)
                    || start >= Duration::from_secs(3600)
            })
            || [input.video.first_run, input.audio.first_run]
                .into_iter()
                .flatten()
                .any(|length| length.is_zero() || length > Duration::from_secs(3600))
            || matches!(input.vaapi, SyntheticVaapi::FailsAfter(length)
                if length.is_zero() || length > Duration::from_secs(3600))
        {
            return Err(CaptureError::InvalidSyntheticInput);
        }
        self.start_with(Some(input), audio, detection, cancelled)
    }

    fn start_with(
        &mut self,
        synthetic: Option<SyntheticInput>,
        with_audio: bool,
        detection: bool,
        cancelled: Arc<AtomicBool>,
    ) -> Result<CaptureSession, CaptureError> {
        if cancelled.load(Ordering::Acquire) {
            return Err(CaptureError::Cancelled);
        }
        if self.has_active_session() {
            return Err(CaptureError::AlreadyActive);
        }

        let settings = self.settings;
        let storage = settings.storage();
        let recording = settings.recording();
        let audio = settings.audio();
        let camera = settings.camera();
        let root = synthetic
            .is_none()
            .then_some(storage.scratch_path.as_path());
        let scratch = Arc::new(Scratch::with_checked_storage(
            root,
            storage.scratch_bytes,
            self.checked,
        )?);
        if cancelled.load(Ordering::Acquire) {
            return Err(CaptureError::Cancelled);
        }
        self.active = Arc::downgrade(&scratch);
        let encoder = selected_encoder(&recording.encoder, recording.render_device.is_some());

        let shared = Arc::new(Shared {
            epoch: Instant::now(),
            cancelled,
            revoked: AtomicBool::new(false),
            drain_deadline: OnceLock::new(),
            lend_units: AtomicBool::new(!detection),
            queue_limits: queue_limits(settings),
            inner: Mutex::new(State::new(
                with_audio && audio.enabled,
                encoder,
                Arc::clone(&scratch),
            )),
            #[cfg(test)]
            before_read: None,
        });
        let timeout = Duration::from_secs(u64::from(camera.startup_timeout_seconds));
        let (input_period, output_grace) = video_cadence(camera);
        let mut session = CaptureSession {
            shared: Arc::clone(&shared),
            workers: Vec::with_capacity(2),
            // Allow for source age at ingress and the supervisor's wait for
            // a verified closing IDR, including filter and PES lookahead.
            video_publication_wait: 2 * timeout
                + SOURCE_CLOCK_TOLERANCE
                + Duration::from_secs(recording.segment_seconds.into())
                + output_grace
                + input_period,
        };
        let segment_limit = recording.max_segment_bytes;
        #[cfg(test)]
        if synthetic.is_none() {
            observe_physical_open(PhysicalOpen::DeviceStart);
        }
        if with_audio && audio.enabled {
            session.spawn(Worker {
                shared: Arc::clone(&shared),
                scratch: Arc::clone(&scratch),
                config: TrackConfig::Audio(audio.clone()),
                synthetic,
                timeout,
                segment_limit,
                #[cfg(test)]
                timing_fixture: None,
            })?;
        }
        session.spawn(Worker {
            shared,
            scratch,
            config: TrackConfig::Video(VideoConfig {
                camera: camera.clone(),
                detector: detection.then(|| settings.detector_config()),
                encoder,
                render_device: recording.render_device.clone(),
                fallback: matches!(recording.encoder, Encoder::Auto),
                cpu_decode_only: false,
                gop: recording.segment_seconds * camera.output_fps,
                bitrate: recording.bitrate_kbps,
            }),
            synthetic,
            timeout,
            segment_limit,
            #[cfg(test)]
            timing_fixture: None,
        })?;
        Ok(session)
    }
}

pub struct CaptureSession {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    video_publication_wait: Duration,
}

/// Coordinates source stop and the bounded drain of admitted reads.
pub(crate) struct LeaseDrain {
    deadline: Instant,
    recorder_released: AtomicBool,
    sources_stopped: AtomicBool,
}

impl LeaseDrain {
    pub(crate) fn new(recorder_released: bool) -> Self {
        Self {
            deadline: Instant::now() + STOP_TIMEOUT,
            recorder_released: AtomicBool::new(recorder_released),
            sources_stopped: AtomicBool::new(false),
        }
    }

    pub(crate) fn release_recorder(&self) {
        self.recorder_released.store(true, Ordering::Release);
    }

    pub(crate) fn recorder_released(&self) -> bool {
        self.recorder_released.load(Ordering::Acquire)
    }

    pub(crate) fn mark_sources_stopped(&self) {
        self.sources_stopped.store(true, Ordering::Release);
    }

    pub(crate) fn sources_stopped(&self) -> bool {
        self.sources_stopped.load(Ordering::Acquire)
    }

    fn finished(&self) -> bool {
        self.recorder_released() || Instant::now() >= self.deadline
    }
}

impl CaptureSession {
    #[cfg(test)]
    pub(crate) fn stalled_read_fixture(
        settings: &Settings,
        before_read: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        let scratch = Arc::new(Scratch::new(None, 1_048_576).unwrap());
        let mut state = State::new(false, VideoEncoder::Software, Arc::clone(&scratch));
        state.tracks[0].state = TrackState::Running;
        state.first_video_ready_at = Some(Duration::ZERO);
        state.gray = Some(GraySample {
            generation: 0,
            timestamp: Duration::ZERO,
            width: settings.detection().width,
            height: settings.detection().height,
            pixels: vec![0; settings.detection().width * settings.detection().height],
        });
        let shared = Arc::new(Shared {
            epoch: Instant::now(),
            cancelled: Arc::default(),
            revoked: AtomicBool::new(false),
            drain_deadline: OnceLock::new(),
            lend_units: AtomicBool::new(false),
            queue_limits: queue_limits(settings),
            inner: Mutex::new(state),
            before_read: Some(Box::new(before_read)),
        });
        let info = MediaLease::empty_fixture().info();
        let mut draft = scratch.draft(1024).unwrap();
        draft.append(&[42]).unwrap();
        shared.publish(Source::Microphone, info.timing, info.codec, draft);
        Self {
            shared,
            workers: Vec::new(),
            video_publication_wait: Duration::ZERO,
        }
    }

    #[cfg(test)]
    pub(crate) fn publish_fixture(&self, info: UnitInfo, bytes: &[u8]) -> MediaLease {
        let scratch = Arc::clone(self.shared.lock().scratch.as_ref().unwrap());
        let mut draft = scratch.draft(bytes.len() as u64).unwrap();
        draft.append(bytes).unwrap();
        let source = info.codec.source();
        self.shared.publish(source, info.timing, info.codec, draft);
        self.take_unit().unwrap()
    }

    fn spawn(&mut self, worker: Worker) -> Result<(), CaptureError> {
        if worker.cancelled() {
            return Err(CaptureError::Cancelled);
        }
        let completion = WorkerCompletion {
            shared: Arc::clone(&worker.shared),
            source: worker.config.source(),
        };
        completion.shared.lock().workers += 1;
        let handle = thread::Builder::new()
            .name(
                match worker.config.source() {
                    Source::Camera => "capture-camera",
                    Source::Microphone => "capture-microphone",
                }
                .into(),
            )
            .spawn(move || {
                let _completion = completion;
                worker.supervise();
            })
            .map_err(|_| CaptureError::WorkerStart)?;
        self.workers.push(handle);
        Ok(())
    }

    /// Current host monotonic time on this session's media timeline.
    pub fn elapsed(&self) -> Duration {
        self.shared.epoch.elapsed()
    }

    pub(crate) fn first_video_ready_at(&self) -> Option<Duration> {
        self.shared.lock().first_video_ready_at
    }

    pub fn status(&self) -> CaptureStatus {
        let state = self.shared.lock();
        CaptureStatus {
            camera: state.tracks[0],
            microphone: state.tracks[1],
            encoder: state.encoder,
            scratch_used: state
                .scratch
                .as_ref()
                .map_or(0, |scratch| scratch.used.load(Ordering::Acquire)),
        }
    }

    /// Return the generation and path once camera ingress and video output are
    /// verified, including grayscale when enabled. Synthetic input reports
    /// its actual software path.
    pub fn effective_video_path(&self) -> Option<(u64, VideoPath)> {
        let state = self.shared.lock();
        let camera = state.tracks[Source::Camera.index()];
        if self.shared.cancelled.load(Ordering::Acquire) || camera.state != TrackState::Running {
            return None;
        }
        state.video_path.map(|path| (camera.generation, path))
    }

    /// Take the latest unread detector frame, if available.
    pub fn take_gray(&self) -> Option<GraySample> {
        self.shared.lock().gray.take()
    }

    pub fn take_event(&self) -> Option<CaptureEvent> {
        self.shared.lock().events.pop_front()
    }

    pub(crate) fn observe_media(&self, limit: usize) -> MediaObservation {
        let mut state = self.shared.lock();
        let camera_state = state.tracks[Source::Camera.index()].state;
        let elapsed = self.elapsed();
        let State {
            events,
            camera_notices,
            ..
        } = &mut *state;
        camera_notices.drain(events, limit, camera_state, elapsed)
    }

    pub(crate) fn take_events(&self) -> VecDeque<CaptureEvent> {
        std::mem::take(&mut self.shared.lock().events)
    }

    pub(crate) fn set_manual_consumer(&self, active: bool) {
        self.shared.lend_units.store(active, Ordering::Release);
    }

    pub(crate) fn pending_units(&self) -> usize {
        self.shared.lock().queue.len()
    }

    pub(crate) fn video_publication_wait(&self) -> Duration {
        self.video_publication_wait
    }

    pub(crate) fn leases_revoked(&self) -> bool {
        self.shared.leases_revoked()
    }

    /// Take a complete unit in publication order. Use its timestamps to
    /// order units across independent video and audio delivery.
    pub fn take_unit(&self) -> Option<MediaLease> {
        if self.shared.leases_revoked() {
            return None;
        }
        let mut state = self.shared.lock();
        if self.shared.leases_revoked() {
            return None;
        }
        let (source, id) = state.queue.pop_front()?;
        state.queued[source.index()] -= 1;
        let (info, draft) = state.units.get(&id)?;
        Some(MediaLease {
            info: *info,
            scratch_bytes: draft.charged,
            id,
            shared: Arc::downgrade(&self.shared),
        })
    }

    /// Cancel acquisition, revoke outstanding leases and release scratch.
    /// A timeout keeps the session reserved and can be retried.
    pub fn stop(&mut self) -> Result<(), CaptureError> {
        let deadline = Instant::now() + STOP_TIMEOUT;
        self.shared.cancelled.store(true, Ordering::Release);
        self.shared.revoked.store(true, Ordering::Release);
        self.wait_for_sources(deadline)?;
        self.shared.reclaim(deadline)?;
        self.join_sources()
    }

    /// Stop acquisition without revoking admitted reads before their drain bound.
    pub(crate) fn quiesce(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        self.shared.cancelled.store(true, Ordering::Release);
        self.shared.drain_deadline.get_or_init(|| drain.deadline);
        self.wait_for_sources(Instant::now() + STOP_TIMEOUT)?;
        self.join_sources()?;
        let queued = {
            let mut state = self.shared.lock();
            state.gray = None;
            state.queued = [0; 2];
            std::mem::take(&mut state.queue)
        };
        for (_, id) in queued {
            let unit = self.shared.lock().units.remove(&id);
            drop(unit);
        }
        Ok(())
    }

    pub(crate) fn drain(&mut self, drain: &LeaseDrain) -> Result<(), CaptureError> {
        while !drain.finished() {
            thread::sleep(POLL);
        }
        self.shared.revoked.store(true, Ordering::Release);
        self.shared.reclaim(Instant::now() + STOP_TIMEOUT)
    }

    fn wait_for_sources(&self, deadline: Instant) -> Result<(), CaptureError> {
        while self.workers.iter().any(|worker| !worker.is_finished()) {
            if Instant::now() >= deadline {
                return Err(CaptureError::ShutdownTimeout);
            }
            thread::sleep(POLL);
        }
        Ok(())
    }

    fn join_sources(&mut self) -> Result<(), CaptureError> {
        let mut failed = false;
        for worker in self.workers.drain(..) {
            failed |= worker.join().is_err();
        }
        for track in &mut self.shared.lock().tracks {
            if !matches!(track.state, TrackState::Disabled | TrackState::Exhausted) {
                track.state = TrackState::Stopped;
            }
        }
        if failed {
            Err(CaptureError::WorkerFailed)
        } else {
            Ok(())
        }
    }
}

impl Drop for CaptureSession {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

// Release the failed startup reservation after the last worker has reaped
// its child and dropped its own scratch reference.
struct WorkerCompletion {
    shared: Arc<Shared>,
    source: Source,
}

impl Drop for WorkerCompletion {
    fn drop(&mut self) {
        let reclaim = {
            let mut state = self.shared.lock();
            let track = &mut state.tracks[self.source.index()];
            if track.state != TrackState::Exhausted {
                track.state = TrackState::Stopped;
            }
            state.workers -= 1;
            state.startup_failed && state.workers == 0
        };
        if reclaim {
            let _ = self.shared.reclaim(Instant::now() + STOP_TIMEOUT);
        }
    }
}

pub(crate) fn queue_limits(settings: &Settings) -> [usize; 2] {
    let recording = settings.recording();
    let audio = settings.audio();
    let video = recording.capture_queue_segments as usize;
    let audio_per_segment = (u64::from(audio.sample_rate_hz) * u64::from(recording.segment_seconds))
        .div_ceil(AAC_SAMPLES as u64) as usize;
    [
        video,
        if audio.enabled {
            audio_per_segment * video
        } else {
            0
        },
    ]
}

struct Shared {
    epoch: Instant,
    cancelled: Arc<AtomicBool>,
    revoked: AtomicBool,
    drain_deadline: OnceLock<Instant>,
    lend_units: AtomicBool,
    queue_limits: [usize; 2],
    inner: Mutex<State>,
    #[cfg(test)]
    before_read: Option<Box<dyn Fn() + Send + Sync>>,
}

struct State {
    scratch: Option<Arc<Scratch>>,
    workers: usize,
    startup_failed: bool,
    tracks: [TrackStatus; 2],
    first_video_ready_at: Option<Duration>,
    encoder: VideoEncoder,
    video_path: Option<VideoPath>,
    events: VecDeque<CaptureEvent>,
    camera_notices: CameraNoticeQueue,
    gray: Option<GraySample>,
    last_gray: Option<Duration>,
    queue: VecDeque<(Source, u64)>,
    queued: [usize; 2],
    units: BTreeMap<u64, (UnitInfo, Arc<Draft>)>,
    next_id: u64,
    playable_end: [Option<i64>; 2],
}

impl State {
    fn new(audio: bool, encoder: VideoEncoder, scratch: Arc<Scratch>) -> Self {
        let starting = TrackStatus {
            state: TrackState::Starting,
            generation: 0,
            discontinuities: 0,
        };
        let microphone = TrackStatus {
            state: if audio {
                TrackState::Starting
            } else {
                TrackState::Disabled
            },
            ..starting
        };
        Self {
            scratch: Some(scratch),
            workers: 0,
            startup_failed: false,
            tracks: [starting, microphone],
            first_video_ready_at: None,
            encoder,
            video_path: None,
            events: VecDeque::new(),
            camera_notices: CameraNoticeQueue::default(),
            gray: None,
            last_gray: None,
            queue: VecDeque::new(),
            queued: [0; 2],
            units: BTreeMap::new(),
            next_id: 0,
            playable_end: [None, None],
        }
    }

    fn event(&mut self, source: Source, at: Duration, kind: EventKind) {
        self.queue_event(source, at, kind, false, false);
    }

    fn source_failed(&mut self, source: Source, at: Duration, cause: AttemptFailure) {
        let failure = cause.public_class();
        let kind = match source {
            Source::Camera => EventKind::Lost(failure),
            Source::Microphone => EventKind::AudioDegraded(failure),
        };
        self.queue_event(
            source,
            at,
            kind,
            false,
            cause == AttemptFailure::DecodeRejected,
        );
        let reset = failure == SourceFailure::TimestampReset;
        self.queue_event(
            source,
            at,
            EventKind::Discontinuity(if reset {
                Gap::TimestampReset
            } else {
                Gap::SourceInterrupted
            }),
            reset && source == Source::Camera,
            false,
        );
    }

    fn queue_event(
        &mut self,
        source: Source,
        at: Duration,
        kind: EventKind,
        accompanies_camera_loss: bool,
        decoder_rejected: bool,
    ) {
        let track = &mut self.tracks[source.index()];
        if matches!(kind, EventKind::Discontinuity(_)) {
            track.discontinuities = track.discontinuities.saturating_add(1);
        }
        let event = CaptureEvent {
            source,
            generation: track.generation,
            at,
            kind,
            occurrences: 1,
            accompanies_camera_loss,
        };
        event.enqueue(&mut self.events);
        self.camera_notices.observe(event, decoder_rejected);
    }
}

impl Shared {
    fn leases_revoked(&self) -> bool {
        self.revoked.load(Ordering::Acquire)
            || self
                .drain_deadline
                .get()
                .is_some_and(|&deadline| Instant::now() >= deadline)
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn reclaim(&self, deadline: Instant) -> Result<(), CaptureError> {
        loop {
            let state = match self.inner.try_lock() {
                Ok(state) => Some(state),
                Err(std::sync::TryLockError::Poisoned(error)) => Some(error.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => None,
            };
            if let Some(mut state) = state {
                state.gray = None;
                state.queue.clear();
                state.queued = [0; 2];
                if let Some(unit) = state.units.pop_first() {
                    drop(state);
                    drop(unit);
                    if Instant::now() < deadline {
                        continue;
                    }
                } else if state.workers == 0
                    && state
                        .scratch
                        .as_ref()
                        .is_none_or(|scratch| Arc::strong_count(scratch) == 1)
                {
                    // In-flight reads own their draft and charge until they exit.
                    let scratch = state.scratch.take();
                    drop(state);
                    drop(scratch);
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(CaptureError::ShutdownTimeout);
            }
            thread::sleep(POLL);
        }
    }

    fn publish(&self, source: Source, timing: Timing, codec: Codec, draft: Draft) {
        let mut state = self.lock();
        if self.cancelled.load(Ordering::Acquire) {
            return;
        }
        let index = source.index();
        if state.queued[index] >= self.queue_limits[index] {
            state.event(
                source,
                self.epoch.elapsed(),
                EventKind::Discontinuity(Gap::QueueFull),
            );
            return;
        }
        if !timing.playable_duration.is_zero() {
            if state.playable_end[index].is_some_and(|end| timing.presentation_ns < end) {
                state.event(
                    source,
                    self.epoch.elapsed(),
                    EventKind::Discontinuity(Gap::TimestampReset),
                );
                return;
            }
            state.playable_end[index] =
                Some(timing.presentation_ns + timing.playable_duration.as_nanos() as i64);
        }
        let id = state.next_id;
        state.next_id += 1;
        state.queued[index] += 1;
        state.queue.push_back((source, id));
        let info = UnitInfo {
            timing,
            codec,
            bytes: draft.length,
        };
        state.units.insert(id, (info, Arc::new(draft)));
    }

    fn gap(&self, source: Source, gap: Gap) {
        self.lock()
            .event(source, self.epoch.elapsed(), EventKind::Discontinuity(gap));
    }

    fn sample(&self, config: DetectorConfig, generation: u64, timestamp: Duration, bytes: &[u8]) {
        let mut state = self.lock();
        if self.cancelled.load(Ordering::Acquire)
            || state
                .last_gray
                .is_some_and(|last| timestamp < last + config.min_sample_period)
        {
            return;
        }
        state.last_gray = Some(timestamp);
        let mut pixels = state
            .gray
            .take()
            .map_or_else(Vec::new, |sample| sample.pixels);
        pixels.clear();
        pixels.extend_from_slice(bytes);
        state.gray = Some(GraySample {
            generation,
            timestamp,
            width: config.width,
            height: config.height,
            pixels,
        });
    }
}

struct Scratch {
    root: Option<File>,
    limit: u64,
    used: AtomicU64,
    page: u64,
}

impl Scratch {
    #[cfg(test)]
    fn new(root: Option<&Path>, limit: u64) -> Result<Self, CaptureError> {
        Self::with_checked_storage(root, limit, None)
    }

    fn with_checked_storage(
        root: Option<&Path>,
        limit: u64,
        checked: Option<&crate::storage::StoragePreflight>,
    ) -> Result<Self, CaptureError> {
        let root = root.map(|path| open_scratch(path, checked)).transpose()?;
        // SAFETY: sysconf has no pointer arguments.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page <= 0 {
            return Err(CaptureError::ScratchUnavailable);
        }
        let scratch = Self {
            root,
            limit,
            used: AtomicU64::new(0),
            page: page as u64,
        };
        scratch
            .file(false)
            .map_err(|_| CaptureError::ScratchUnavailable)?;
        Ok(scratch)
    }

    fn file(&self, anonymous: bool) -> io::Result<File> {
        #[cfg(test)]
        if self.root.is_some() && !anonymous {
            observe_physical_open(PhysicalOpen::ScratchFile);
        }
        // SAFETY: the string literals are NUL-terminated. The directory
        // descriptor is live, and a successful call yields a new owned fd.
        let fd = unsafe {
            match self.root.as_ref().filter(|_| !anonymous) {
                Some(root) => libc::openat(
                    root.as_raw_fd(),
                    c".".as_ptr(),
                    libc::O_TMPFILE | libc::O_EXCL | libc::O_CLOEXEC | libc::O_RDWR,
                    0o600 as libc::mode_t,
                ),
                None => libc::memfd_create(c"surveillance-capture".as_ptr(), libc::MFD_CLOEXEC),
            }
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fd is a new owned descriptor.
        let file = unsafe { File::from_raw_fd(fd) };
        // SAFETY: fchmod borrows the newly created live descriptor.
        if (anonymous || self.root.is_none())
            && unsafe { libc::fchmod(file.as_raw_fd(), 0o600) } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(file)
    }

    #[cfg(test)]
    fn draft(self: &Arc<Self>, limit: u64) -> Result<Draft, Gap> {
        self.draft_for(limit, false)
    }

    fn draft_for(self: &Arc<Self>, limit: u64, manual: bool) -> Result<Draft, Gap> {
        let (file, loanable) = match self.file(manual) {
            Ok(file) => (file, manual || self.root.is_none()),
            // Keep recorder capture available if the optional loan backing
            // cannot be opened.
            Err(_) if manual && self.root.is_some() => {
                (self.file(false).map_err(|_| Gap::ScratchIo)?, false)
            }
            Err(_) => return Err(Gap::ScratchIo),
        };
        Ok(Draft {
            file: Some(file),
            loanable,
            scratch: Arc::clone(self),
            length: 0,
            charged: 0,
            limit,
        })
    }
}

fn open_scratch(
    path: &Path,
    checked: Option<&crate::storage::StoragePreflight>,
) -> Result<File, CaptureError> {
    let root = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|error| {
            if checked.is_some() {
                CaptureError::ScratchRejected(crate::storage::PreflightError::Directory {
                    role: crate::storage::StorageRole::Scratch,
                    kind: error.into(),
                })
            } else {
                CaptureError::ScratchUnavailable
            }
        })?;
    if let Some(checked) = checked {
        #[cfg(test)]
        observe_physical_open(PhysicalOpen::VerifyScratch);
        use std::os::fd::AsFd;
        checked
            .verify_reopened(crate::storage::StorageRole::Scratch, root.as_fd())
            .map_err(CaptureError::ScratchRejected)?;
    }
    let metadata = root
        .metadata()
        .map_err(|_| CaptureError::ScratchUnavailable)?;
    // SAFETY: geteuid has no pointer arguments. fstatfs initializes the
    // provided statfs on success. flock borrows the live directory fd.
    unsafe {
        let mut stat = MaybeUninit::<libc::statfs>::uninit();
        if metadata.uid() != libc::geteuid()
            || metadata.mode() & 0o777 != 0o700
            || libc::fstatfs(root.as_raw_fd(), stat.as_mut_ptr()) != 0
            || stat.assume_init().f_type != libc::TMPFS_MAGIC
        {
            return Err(CaptureError::ScratchUnavailable);
        }
        #[cfg(test)]
        observe_physical_open(PhysicalOpen::ScratchLock);
        if libc::flock(root.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) != 0 {
            return Err(CaptureError::ScratchUnavailable);
        }
    }
    Ok(root)
}

struct Draft {
    file: Option<File>,
    loanable: bool,
    scratch: Arc<Scratch>,
    length: u64,
    charged: u64,
    limit: u64,
}

impl Draft {
    fn append(&mut self, bytes: &[u8]) -> Result<(), Gap> {
        let length = self.length + bytes.len() as u64;
        if length > self.limit {
            return Err(Gap::UnitLimit);
        }
        let charge = length.div_ceil(self.scratch.page) * self.scratch.page;
        let additional = charge - self.charged;
        if additional != 0 {
            self.scratch
                .used
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    used.checked_add(additional)
                        .filter(|&total| total <= self.scratch.limit)
                })
                .map_err(|_| Gap::ScratchLimit)?;
            self.charged = charge;
        }
        self.file
            .as_mut()
            .expect("draft has a file")
            .write_all(bytes)
            .map_err(|_| Gap::ScratchIo)?;
        self.length = length;
        Ok(())
    }
}

impl Drop for Draft {
    fn drop(&mut self) {
        // Short concurrent reservations must keep counting this file until
        // its anonymous tmpfs pages have been released.
        drop(self.file.take());
        self.scratch.used.fetch_sub(self.charged, Ordering::AcqRel);
    }
}

fn selected_encoder(mode: &Encoder, has_render_device: bool) -> VideoEncoder {
    match mode {
        Encoder::Software => VideoEncoder::Software,
        Encoder::Vaapi => VideoEncoder::Vaapi,
        Encoder::Auto if has_render_device => VideoEncoder::Vaapi,
        Encoder::Auto => VideoEncoder::Software,
    }
}

struct VideoConfig {
    camera: CameraSettings,
    detector: Option<DetectorConfig>,
    encoder: VideoEncoder,
    render_device: Option<PathBuf>,
    fallback: bool,
    cpu_decode_only: bool,
    gop: u32,
    bitrate: u32,
}

impl VideoConfig {
    fn path(&self, synthetic: bool) -> VideoPath {
        if synthetic || self.encoder == VideoEncoder::Software {
            VideoPath::Software
        } else if matches!(self.camera.input_format, InputFormat::H264)
            && self.render_device.is_some()
            && !self.cpu_decode_only
        {
            VideoPath::VaapiDecodeEncode
        } else {
            VideoPath::VaapiEncode
        }
    }
}

fn video_cadence(camera: &CameraSettings) -> (Duration, Duration) {
    let second = Duration::from_secs(1);
    let input_period = second / camera.input_fps;
    // The fps filter looks ahead to the next input. A PES without a
    // declared length also needs the next output to confirm its end.
    let output_grace = 2 * (second / camera.output_fps) + input_period;
    (input_period, output_grace)
}

enum TrackConfig {
    Video(VideoConfig),
    Audio(AudioSettings),
}

impl TrackConfig {
    fn source(&self) -> Source {
        match self {
            Self::Video(_) => Source::Camera,
            Self::Audio(_) => Source::Microphone,
        }
    }
}

struct Worker {
    shared: Arc<Shared>,
    scratch: Arc<Scratch>,
    config: TrackConfig,
    synthetic: Option<SyntheticInput>,
    timeout: Duration,
    segment_limit: u64,
    #[cfg(test)]
    timing_fixture: Option<tests::TimingFixture>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptFailure {
    Source(SourceFailure),
    ChildExit {
        code: Option<i32>,
        signal: Option<i32>,
    },
    WaitError {
        errno: Option<i32>,
    },
    DecodeRejected,
}

impl AttemptFailure {
    fn public_class(self) -> SourceFailure {
        match self {
            Self::Source(failure) => failure,
            Self::ChildExit { .. } | Self::WaitError { .. } | Self::DecodeRejected => {
                SourceFailure::ProcessExit
            }
        }
    }

    fn wait_error(error: io::Error) -> Self {
        Self::WaitError {
            errno: error.raw_os_error(),
        }
    }
}

impl From<SourceFailure> for AttemptFailure {
    fn from(failure: SourceFailure) -> Self {
        Self::Source(failure)
    }
}

fn log_capture_failure(line: String) {
    static LOG: OnceLock<Option<SyncSender<String>>> = OnceLock::new();
    let sender = LOG.get_or_init(|| {
        let (sender, lines) = sync_channel::<String>(16);
        thread::Builder::new()
            .name("camera-diagnostics".into())
            .spawn(move || {
                for line in lines {
                    // Bypass Rust's stderr lock so a stalled write cannot
                    // hold up other workers that need to log during shutdown.
                    if let Ok(stderr) = io::stderr().as_fd().try_clone_to_owned() {
                        let _ = File::from(stderr).write_all(line.as_bytes());
                    }
                }
            })
            .ok()
            .map(|_| sender)
    });
    if let Some(sender) = sender {
        // A stalled log sink must not hold up child cleanup or capture reopen.
        let _ = sender.try_send(line);
    }
}

impl Worker {
    fn supervise(mut self) {
        let source = self.config.source();
        let mut generation = 0;
        let mut reopen = 0;
        let mut ever_ready = false;
        while !self.cancelled() {
            generation += 1;
            {
                let mut state = self.shared.lock();
                state.tracks[source.index()].generation = generation;
                if reopen > 0 {
                    state.tracks[source.index()].state = TrackState::Reopening;
                    state.event(
                        source,
                        self.shared.epoch.elapsed(),
                        EventKind::Reopening { attempt: reopen },
                    );
                }
            }
            let mut attempt = Attempt::new(&self, generation, reopen);
            let mut child = None;
            let cause = attempt
                .capture(&mut child)
                .err()
                .unwrap_or(SourceFailure::EndOfInput.into());
            let failure = cause.public_class();
            if self.cancelled() {
                return;
            }
            let video_path = attempt.video_path;
            let ready = attempt.ready;
            let attempt_number = reopen + 1;
            if ready {
                ever_ready = true;
                reopen = 0;
            }

            let at = self.shared.epoch.elapsed();
            let exhausted = usize::from(reopen) == REOPEN_BACKOFF_MS.len();
            {
                let mut state = self.shared.lock();
                state.tracks[source.index()].state = if exhausted {
                    TrackState::Exhausted
                } else {
                    TrackState::Reopening
                };
                state.source_failed(source, at, cause);
                if source == Source::Camera {
                    state.gray = None;
                    state.video_path = None;
                }
                if exhausted {
                    if source == Source::Camera {
                        self.shared.cancelled.store(true, Ordering::Release);
                        if !ever_ready {
                            self.shared.revoked.store(true, Ordering::Release);
                            state.startup_failed = true;
                        }
                    }
                    state.event(source, at, EventKind::RetryExhausted);
                } else if let TrackConfig::Video(config) = &mut self.config {
                    if cause == AttemptFailure::DecodeRejected {
                        config.cpu_decode_only = true;
                    } else if config.fallback
                        && config.encoder == VideoEncoder::Vaapi
                        && matches!(
                            failure,
                            SourceFailure::EncoderUnavailable | SourceFailure::EncoderFailed
                        )
                    {
                        config.encoder = VideoEncoder::Software;
                        state.encoder = config.encoder;
                        state.event(source, at, EventKind::EncoderFallback(failure));
                    }
                }
            }
            if source == Source::Camera {
                log_capture_failure(format!(
                    "camera capture failed: cause={cause:?} class={failure:?} \
                     video_path={video_path:?} generation={generation} attempt={attempt_number} \
                     ready={ready}\n"
                ));
            }
            if exhausted {
                return;
            }

            // Report the outage before reaping. If kernel I/O still holds
            // the child, keep ownership and defer reopening the device.
            drop(child);
            let mut delay = Duration::from_millis(REOPEN_BACKOFF_MS[usize::from(reopen)]);
            if source == Source::Microphone
                && generation == 1
                && let Some(input) = self.synthetic
            {
                delay += input.audio_reopen_delay;
            }
            self.wait_until(Instant::now() + delay);
            reopen += 1;
        }
    }

    fn cancelled(&self) -> bool {
        self.shared.cancelled.load(Ordering::Acquire)
    }

    fn wait_until(&self, deadline: Instant) {
        while !self.cancelled() {
            let time = deadline.saturating_duration_since(Instant::now());
            if time.is_zero() {
                break;
            }
            thread::sleep(time.min(POLL));
        }
    }
}

struct Attempt<'a> {
    worker: &'a Worker,
    source: Source,
    generation: u64,
    reopen: u8,
    deadline: Instant,
    ingress: Option<(i64, i64, Instant)>,
    output: Option<Instant>,
    boundary: Option<Instant>,
    injected_encoder_failure: bool,
    video_path: Option<VideoPath>,
    gray: bool,
    ready: bool,
}

impl<'a> Attempt<'a> {
    fn new(worker: &'a Worker, generation: u64, reopen: u8) -> Self {
        Self {
            worker,
            source: worker.config.source(),
            generation,
            reopen,
            deadline: Instant::now() + worker.timeout,
            ingress: None,
            output: None,
            boundary: None,
            injected_encoder_failure: false,
            video_path: None,
            gray: matches!(&worker.config, TrackConfig::Video(config) if config.detector.is_none()),
            ready: false,
        }
    }

    fn capture(&mut self, process: &mut Option<ReapedChild>) -> Result<(), AttemptFailure> {
        let synthetic = self.worker.synthetic;
        if let Some(input) = synthetic {
            let track = match self.source {
                Source::Camera => input.video,
                Source::Microphone => input.audio,
            };
            if self.reopen != 0 && track.fail_reopens {
                return Err(SourceFailure::Unavailable.into());
            }
            if self.generation == 1 {
                self.worker.wait_until(
                    self.deadline
                        .min(Instant::now() + track.start_delay.min(self.worker.timeout)),
                );
                if Instant::now() >= self.deadline {
                    return Err(SourceFailure::Timeout.into());
                }
            }
        }
        if self.worker.cancelled() {
            return Ok(());
        }
        self.check_deadline()?;

        #[cfg(test)]
        if tests::recover_video_only(self) {
            return Ok(());
        }

        let mut command = encoding::ffmpeg();
        #[cfg(test)]
        if matches!(
            self.worker.timing_fixture,
            Some(tests::TimingFixture::Decode { .. })
        ) {
            command = Command::new("false"); // Emulate the legacy capability probe.
        }
        let mut gray = None;
        let mut gray_writer = None;
        let mut processor = match &self.worker.config {
            TrackConfig::Video(config) => {
                if let Some(detector) = config.detector {
                    let (read, write) =
                        UnixStream::pair().map_err(|_| SourceFailure::Unavailable)?;
                    read.set_nonblocking(true)
                        .map_err(|_| SourceFailure::Unavailable)?;
                    gray = Some(GrayPipe::new(read, detector));
                    gray_writer = Some(write);
                }
                let gray_fd = gray_writer.as_ref().map(AsRawFd::as_raw_fd);
                self.video_path = Some(self.video_command(&mut command, config, gray_fd)?);
                #[cfg(test)]
                tests::decode_fixture(self, &mut command, gray_fd);
                if let Some(fd) = gray_fd {
                    // SAFETY: the writer remains open until spawn completes. The
                    // child only invokes fcntl between fork and exec.
                    unsafe {
                        command.pre_exec(move || {
                            if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                                return Err(io::Error::last_os_error());
                            }
                            Ok(())
                        });
                    }
                }
                let cuts = synthetic
                    .filter(|_| self.generation == 1)
                    .map_or(SyntheticVideoCuts::Normal, |input| input.video_cuts);
                Processor::Video(Box::new(VideoOutput::new(config, cuts)))
            }
            TrackConfig::Audio(config) => {
                self.audio_command(&mut command, config)?;
                Processor::Audio(AudioOutput::new(config.sample_rate_hz))
            }
        };
        if self.worker.cancelled() {
            return Ok(());
        }
        let child = process.insert(ReapedChild(
            command
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .map_err(|_| SourceFailure::Unavailable)?,
        ));
        drop(gray_writer);
        let stdout = child.0.stdout.take().ok_or(SourceFailure::Unavailable)?;
        let stderr = child.0.stderr.take().ok_or(SourceFailure::Unavailable)?;
        set_nonblocking(&stdout).map_err(|_| SourceFailure::Unavailable)?;
        set_nonblocking(&stderr).map_err(|_| SourceFailure::Unavailable)?;

        let mut pipes = Pipes::new(stdout, stderr, gray);
        let mut diagnostic_deadline = None;
        loop {
            if self.worker.cancelled() {
                return Ok(());
            }
            if diagnostic_deadline.is_none()
                && let Err(failure) = self.check_deadline()
            {
                if pipes.gray.is_none()
                    && self.video_path == Some(VideoPath::VaapiDecodeEncode)
                    && let Some(diagnostic) = pipes.failure
                {
                    return Err(diagnostic);
                }
                return Err(failure.into());
            }
            let active = pipes.drain(self, &mut processor)?;
            if pipes.gray.as_ref().is_some_and(GrayPipe::invalid) {
                // Give stderr time to explain the failed pipe, even if video
                // keeps flowing. Never extend the existing watchdog.
                let deadline = *diagnostic_deadline
                    .get_or_insert_with(|| Instant::now() + self.worker.timeout);
                if pipes.stderr_eof || Instant::now() >= deadline || self.check_deadline().is_err()
                {
                    return Err(pipes.failure.unwrap_or(SourceFailure::InvalidOutput.into()));
                }
            } else if pipes.gray.is_none()
                && self.video_path == Some(VideoPath::VaapiDecodeEncode)
                && (diagnostic_deadline.is_some()
                    || matches!(
                        pipes.failure,
                        Some(
                            AttemptFailure::DecodeRejected
                                | AttemptFailure::Source(SourceFailure::Unavailable)
                        )
                    ))
            {
                // Give source faults and resets a chance to supersede the
                // rejection without waiting for the manual startup deadline.
                let deadline = *diagnostic_deadline
                    .get_or_insert_with(|| Instant::now() + DECODE_DIAGNOSTIC_WINDOW);
                if pipes.stderr_eof || Instant::now() >= deadline || self.check_deadline().is_err()
                {
                    return Err(pipes.failure.expect("terminal decode diagnostic"));
                }
            } else {
                self.update_ready();
            }
            if pipes.finished()
                && let Some(status) = child.0.try_wait().map_err(AttemptFailure::wait_error)?
            {
                if !status.success()
                    && let Some(failure) = pipes.failure
                {
                    return Err(failure);
                }
                if status.success() && pipes.packets.is_partial() {
                    return Err(SourceFailure::InvalidOutput.into());
                }
                if !status.success() {
                    return Err(AttemptFailure::ChildExit {
                        code: status.code(),
                        signal: status.signal(),
                    });
                }
                if self.injected_encoder_failure {
                    return Err(SourceFailure::EncoderFailed.into());
                }
                return processor.finish(self).map_err(AttemptFailure::from);
            }
            if !active {
                pipes.poll()?;
            }
        }
    }

    fn check_deadline(&self) -> Result<(), SourceFailure> {
        let now = Instant::now();
        let timeout = self.worker.timeout;
        let (input_period, output_grace, gop) = match &self.worker.config {
            TrackConfig::Video(config) => {
                let (input_period, output_grace) = video_cadence(&config.camera);
                (
                    input_period,
                    output_grace,
                    Duration::from_secs(1) * config.gop / config.camera.output_fps,
                )
            }
            TrackConfig::Audio(_) => (Duration::ZERO, Duration::ZERO, Duration::ZERO),
        };
        if self
            .ingress
            .is_some_and(|(_, _, last)| now - last >= timeout + input_period)
        {
            return Err(SourceFailure::Timeout);
        }
        if !self.ready {
            let grace = if self.ingress.is_some() {
                output_grace + input_period
            } else {
                input_period
            };
            if now >= self.deadline + grace {
                return Err(SourceFailure::Timeout);
            }
        } else {
            if self
                .output
                .is_some_and(|last| now - last >= timeout + output_grace)
            {
                return Err(SourceFailure::Timeout);
            }
            if self
                .boundary
                .is_some_and(|last| now - last >= gop + timeout + output_grace)
            {
                return Err(SourceFailure::BoundaryTimeout);
            }
        }
        Ok(())
    }

    fn update_ready(&mut self) {
        if self.ready
            || self.worker.cancelled()
            || self.ingress.is_none()
            || self.output.is_none()
            || (self.source == Source::Camera && (!self.gray || self.boundary.is_none()))
        {
            return;
        }
        self.ready = true;
        let mut state = self.worker.shared.lock();
        let at = self.elapsed();
        state.tracks[self.source.index()].state = TrackState::Running;
        if self.source == Source::Camera {
            state.first_video_ready_at.get_or_insert(at);
            state.video_path = self.video_path;
        }
        let kind = if self.reopen > 0 {
            EventKind::Recovered
        } else {
            EventKind::Started
        };
        state.event(self.source, at, kind);
    }

    fn elapsed(&self) -> Duration {
        self.worker.shared.epoch.elapsed()
    }

    fn check_ingress_time(&self, pts: i64, rate: i64) -> Result<(), SourceFailure> {
        let session_time = ticks(self.elapsed(), rate);
        let tolerance = ticks(SOURCE_CLOCK_TOLERANCE, rate);
        if pts < -tolerance
            || pts > session_time + tolerance
            || session_time - pts > ticks(self.worker.timeout, rate) + tolerance
        {
            return Err(SourceFailure::TimestampReset);
        }
        Ok(())
    }

    fn video_ingress(&mut self, pts: i64, input_fps: u32) -> Result<(), SourceFailure> {
        self.check_ingress_time(pts, CLOCK)?;
        if self.ingress.is_some_and(|(previous, _, _)| {
            pts <= previous || pts - previous > video_gap_limit(input_fps)
        }) {
            return Err(SourceFailure::TimestampReset);
        }
        self.ingress = Some((pts, 0, Instant::now()));
        Ok(())
    }

    fn audio_ingress(
        &mut self,
        pts: i64,
        samples: i64,
        rate: i64,
        slack: i64,
    ) -> Result<(), SourceFailure> {
        self.check_ingress_time(pts, rate)?;
        if self.ingress.is_some_and(|(previous, count, _)| {
            let delta = pts - previous;
            delta <= 0 || (delta - count).abs() > slack
        }) {
            return Err(SourceFailure::TimestampReset);
        }
        self.ingress = Some((pts, samples, Instant::now()));
        Ok(())
    }

    fn clock_origin(&self, rate: i64) -> Result<i64, SourceFailure> {
        // Pair realtime with a monotonic midpoint. Each source open,
        // including recovery, uses the same session Instant as origin.
        let before = self.elapsed();
        let realtime = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| SourceFailure::TimestampReset)?;
        let after = self.elapsed();
        let origin = realtime
            .checked_sub(before + (after - before) / 2)
            .ok_or(SourceFailure::TimestampReset)?;
        Ok(ticks(origin, rate))
    }

    fn video_command(
        &mut self,
        command: &mut Command,
        config: &VideoConfig,
        gray_fd: Option<RawFd>,
    ) -> Result<VideoPath, SourceFailure> {
        #[cfg(test)]
        if matches!(
            self.worker.timing_fixture,
            Some(tests::TimingFixture::Video)
        ) {
            tests::video_fixture(
                self,
                command,
                config,
                gray_fd.expect("timing fixture has detector output"),
            )?;
            return Ok(VideoPath::Software);
        }

        let camera = &config.camera;
        let path = config.path(self.worker.synthetic.is_some());
        let mut miss_first_cut = false;
        let timing = if let Some(input) = self.worker.synthetic {
            let mut length = if self.generation == 1 {
                input.video.first_run
            } else {
                None
            };
            miss_first_cut = self.generation == 1
                && matches!(
                    input.video_cuts,
                    SyntheticVideoCuts::MissingFirst | SyntheticVideoCuts::FalseFirst
                );
            if config.encoder == VideoEncoder::Vaapi {
                match input.vaapi {
                    SyntheticVaapi::Unavailable => return Err(SourceFailure::EncoderUnavailable),
                    SyntheticVaapi::Emulated => {}
                    SyntheticVaapi::FailsAfter(duration) => {
                        if length.is_none_or(|end| duration < end) {
                            length = Some(duration);
                            self.injected_encoder_failure = true;
                        }
                    }
                }
            }
            let start = self.elapsed();
            let flash = if let Some(second) = input.second_video_flash_at {
                let second = second.as_secs_f64();
                format!(
                    "between(t,1,1.55)+between(t,{second:.9},{:.9})",
                    second + 0.55
                )
            } else if input.single_video_flash {
                "between(t,1,1.55)".to_owned()
            } else {
                marker_gate(input, &format!("t+{:.9}", start.as_secs_f64()))
            };
            let mut graph = format!(
                "color=c=black:s={}x{}:r={},drawbox=color=white:t=fill:enable='{flash}'",
                camera.width, camera.height, camera.input_fps,
            );
            if let Some(length) = length {
                graph.push_str(&format!(",trim=duration={:.9}", length.as_secs_f64()));
            }
            command.args([
                "-re",
                "-readrate_initial_burst",
                "0.001",
                "-f",
                "lavfi",
                "-i",
                &graph,
            ]);
            format!(
                "[0:v]settb=1/{CLOCK},setpts=PTS-STARTPTS+{}[accepted];",
                ticks(start, CLOCK)
            )
        } else {
            if path.encoder() == VideoEncoder::Vaapi {
                let device = config
                    .render_device
                    .as_deref()
                    .ok_or(SourceFailure::EncoderUnavailable)?;
                encoding::render_device(command, device);
            }
            if path == VideoPath::VaapiDecodeEncode {
                encoding::vaapi_decode(command);
            }
            let input_format = match camera.input_format {
                InputFormat::H264 => "h264",
                InputFormat::Mjpeg => "mjpeg",
            };
            v4l2_decode_options(command, self.deadline, &self.worker.shared.cancelled)?;
            command
                .args([
                    "-probesize",
                    "1048576",
                    "-analyzeduration",
                    "1000000",
                    "-threads",
                    "2",
                    "-f",
                    "v4l2",
                    "-timestamps",
                    "abs",
                    "-input_format",
                    input_format,
                    "-video_size",
                    &format!("{}x{}", camera.width, camera.height),
                    "-framerate",
                    &camera.input_fps.to_string(),
                    "-i",
                ])
                .arg(&camera.device);
            let gate = v4l2_timing(
                self.clock_origin(CLOCK)?,
                camera.input_fps,
                self.worker.timeout,
            );
            format!("[0:v]settb=1/{CLOCK}[clock];{gate}")
        };
        Self::video_outputs(command, config, gray_fd, path, miss_first_cut, &timing);
        Ok(path)
    }

    fn video_outputs(
        command: &mut Command,
        config: &VideoConfig,
        gray_fd: Option<RawFd>,
        path: VideoPath,
        miss_first_cut: bool,
        timing: &str,
    ) {
        let encode_format = match path {
            VideoPath::Software => ",format=yuv420p",
            VideoPath::VaapiEncode => ",format=nv12,hwupload@capture",
            VideoPath::VaapiDecodeEncode => "",
        };
        let fps = config.camera.output_fps;
        let ingress = format!("{timing}[accepted]showinfo@ingress=checksum=0");
        let filters = if let Some(detector) = config.detector {
            let period =
                (detector.min_sample_period.as_nanos() * CLOCK as u128).div_ceil(1_000_000_000);
            let scale = if path == VideoPath::VaapiDecodeEncode {
                format!(
                    "scale_vaapi=w={}:h={}:format=nv12,hwdownload,format=nv12",
                    detector.width, detector.height
                )
            } else {
                format!("scale={}:{}:flags=area", detector.width, detector.height)
            };
            format!(
                "{ingress},split[encode][sample];\
                 [encode]fps=fps={fps}:round=up{encode_format}[video];\
                 [sample]select='isnan(prev_selected_pts)+gte(pts-prev_selected_pts,{period})',\
                 {scale},format=gray,showinfo@gray=checksum=0[gray]"
            )
        } else {
            format!("{ingress},fps=fps={fps}:round=up{encode_format}[video]")
        };
        command.args(["-filter_complex", &filters, "-map", "[video]"]);
        encoding::video_encoder(
            command,
            path.encoder(),
            config.bitrate,
            config.gop,
            miss_first_cut,
        );
        encoding::transport_output(command);
        if let Some(gray_fd) = gray_fd {
            command.args([
                "-map",
                "[gray]",
                "-c:v",
                "rawvideo",
                "-threads:v",
                "1",
                "-fps_mode",
                "passthrough",
                "-f",
                "rawvideo",
                &format!("pipe:{gray_fd}"),
            ]);
        }
    }

    fn audio_command(
        &self,
        command: &mut Command,
        config: &AudioSettings,
    ) -> Result<(), SourceFailure> {
        let rate = i64::from(config.sample_rate_hz);
        let (start, drift) = if let Some(input) = self.worker.synthetic {
            let start = self.elapsed();
            #[cfg(test)]
            let start = match self.worker.timing_fixture {
                Some(tests::TimingFixture::Audio(start)) => start,
                _ => start,
            };
            let drift = input.audio_clock_ppm;
            let scale = 1.0 + f64::from(drift) / 1_000_000.0;
            let gate = marker_gate(input, &format!("t*{scale:.6}+{:.9}", start.as_secs_f64()));
            let mut graph = format!(
                "aevalsrc='if({gate},0.7*sin(2*PI*1000*t),0)':s={rate}:n={}",
                rate / 50
            );
            if self.generation == 1
                && let Some(length) = input.audio.first_run
            {
                graph.push_str(&format!(",atrim=duration={:.9}", length.as_secs_f64()));
            }
            command.args([
                "-re",
                "-readrate_initial_burst",
                "0.001",
                "-f",
                "lavfi",
                "-i",
                &graph,
            ]);
            (Some(start), drift)
        } else {
            command.args([
                "-f",
                "alsa",
                "-sample_rate",
                &rate.to_string(),
                "-channels",
                "1",
                "-i",
                &config.device,
            ]);
            (None, 0)
        };
        let time = if let Some(start) = start {
            let offset = ticks(start, rate);
            let scale = 1.0 + f64::from(drift) / 1_000_000.0;
            format!("round((PTS-STARTPTS)*{scale:.6})+{offset}")
        } else {
            format!("PTS-{}", self.clock_origin(rate)?)
        };
        let mut filters = format!(
            "asettb=1/{rate},asetpts='{time}',ashowinfo@ingress,\
             aresample={rate}:async={}:min_comp=0.002:min_hard_comp=3600:comp_duration=1:max_soft_comp=0.01,\
             asetnsamples=n={AAC_SAMPLES}:p=0,asettb=1/{rate},asetpts=N+STARTPTS,ashowinfo@pcm",
            rate / 100
        );
        if config.gain_db != 0 {
            filters.push_str(&format!(",volume={}dB", config.gain_db));
        }
        command.args([
            "-map",
            "0:a:0",
            "-af",
            &filters,
            "-c:a",
            "aac",
            "-profile:a",
            "aac_low",
            "-ac",
            "1",
            "-b:a",
            &format!("{}k", config.bitrate_kbps),
        ]);
        encoding::transport_output(command);
        Ok(())
    }
}

pub(crate) struct ReapedChild(pub(crate) Child);

impl Drop for ReapedChild {
    fn drop(&mut self) {
        // A task stuck in kernel I/O can delay wait. The session keeps the
        // scratch reservation while its worker is waiting to reap the child.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(crate) fn set_nonblocking(fd: &impl AsRawFd) -> io::Result<()> {
    let fd = fd.as_raw_fd();
    // SAFETY: fcntl borrows a live descriptor and takes an integer flag.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

struct GrayPipe {
    socket: UnixStream,
    frame: Framed,
    timestamps: VecDeque<Duration>,
    detector: DetectorConfig,
    eof: bool,
    unmatched: bool,
}

impl GrayPipe {
    fn new(socket: UnixStream, detector: DetectorConfig) -> Self {
        Self {
            socket,
            frame: Framed::new(detector.width * detector.height),
            timestamps: VecDeque::new(),
            detector,
            eof: false,
            unmatched: false,
        }
    }

    fn timestamp(&mut self, pts: i64) -> Result<(), SourceFailure> {
        if self.eof {
            self.unmatched = true;
            return Ok(());
        }
        if self.timestamps.len() == 64 {
            return Err(SourceFailure::InvalidOutput);
        }
        let timestamp = Duration::from_nanos(nanos(pts, CLOCK).max(0) as u64);
        self.timestamps.push_back(timestamp);
        Ok(())
    }

    fn invalid(&self) -> bool {
        self.unmatched || (self.eof && (self.frame.is_partial() || !self.timestamps.is_empty()))
    }

    fn drain(
        &mut self,
        attempt: &mut Attempt<'_>,
        stderr_eof: bool,
    ) -> Result<bool, SourceFailure> {
        let mut active = false;
        for _ in 0..8 {
            if self.eof || (self.timestamps.is_empty() && !stderr_eof) {
                break;
            }
            let Some(count) = optional_read(&mut self.socket, self.frame.remaining())
                .map_err(|_| SourceFailure::InvalidOutput)?
            else {
                break;
            };
            active = true;
            if count == 0 {
                // On child failure a partial frame is expected. Let stderr
                // reach EOF before deciding whether framing was the cause.
                self.eof = true;
                break;
            }
            if let Some(frame) = self.frame.accept(count) {
                let Some(timestamp) = self.timestamps.pop_front() else {
                    // This read is only possible after stderr EOF.
                    self.unmatched = true;
                    break;
                };
                attempt
                    .worker
                    .shared
                    .sample(self.detector, attempt.generation, timestamp, frame);
                attempt.gray = true;
            }
        }
        Ok(active)
    }
}

struct Pipes {
    stdout: BufReader<ChildStdout>,
    stderr: ChildStderr,
    gray: Option<GrayPipe>,
    packets: Framed,
    stdout_eof: bool,
    stderr_eof: bool,
    line: Vec<u8>,
    oversized: bool,
    failure: Option<AttemptFailure>,
}

impl Pipes {
    fn new(stdout: ChildStdout, stderr: ChildStderr, gray: Option<GrayPipe>) -> Self {
        Self {
            stdout: BufReader::with_capacity(TS_SIZE * 128, stdout),
            stderr,
            gray,
            packets: Framed::new(TS_SIZE),
            stdout_eof: false,
            stderr_eof: false,
            line: Vec::with_capacity(1024),
            oversized: false,
            failure: None,
        }
    }

    fn finished(&self) -> bool {
        self.stdout_eof && self.stderr_eof && self.gray.as_ref().is_none_or(|gray| gray.eof)
    }

    fn drain(
        &mut self,
        attempt: &mut Attempt<'_>,
        processor: &mut Processor,
    ) -> Result<bool, SourceFailure> {
        let mut active = self.drain_stderr(attempt, processor)?;
        if let Some(gray) = &mut self.gray {
            active |= gray.drain(attempt, self.stderr_eof)?;
            if gray.invalid() {
                // Keep stdout writable so the child can emit its terminal
                // diagnostics. Media after a framing failure is discarded.
                let mut bytes = [0; TS_SIZE * 128];
                if !self.stderr_eof
                    && !self.stdout_eof
                    && let Some(count) = optional_read(&mut self.stdout, &mut bytes)
                        .map_err(|_| SourceFailure::InvalidOutput)?
                {
                    self.stdout_eof = count == 0;
                    active = true;
                }
                return Ok(active);
            }
        }
        for _ in 0..128 {
            if self.stdout_eof {
                break;
            }
            let Some(count) = optional_read(&mut self.stdout, self.packets.remaining())
                .map_err(|_| SourceFailure::InvalidOutput)?
            else {
                break;
            };
            active = true;
            if count == 0 {
                self.stdout_eof = true;
                break;
            }
            if let Some(bytes) = self.packets.accept(count) {
                let bytes: [u8; TS_SIZE] = bytes.try_into().expect("fixed TS packet");
                let packet = Packet::parse(&bytes).ok_or(SourceFailure::InvalidOutput)?;
                // FFmpeg logs PCM metadata before encoding the corresponding
                // packet. Drain again if stdout became readable after stderr.
                if matches!(processor, Processor::Audio(_))
                    && packet.pid == STREAM_PID
                    && packet.start
                {
                    self.drain_stderr(attempt, processor)?;
                }
                processor.packet(attempt, packet)?;
            }
        }
        Ok(active)
    }

    fn drain_stderr(
        &mut self,
        attempt: &mut Attempt<'_>,
        processor: &mut Processor,
    ) -> Result<bool, SourceFailure> {
        if self.stderr_eof {
            return Ok(false);
        }
        let mut bytes = [0; 8192];
        let Some(count) = optional_read(&mut self.stderr, &mut bytes)
            .map_err(|_| SourceFailure::InvalidOutput)?
        else {
            return Ok(false);
        };
        if count == 0 {
            self.stderr_eof = true;
        }
        for byte in bytes[..count]
            .iter()
            .copied()
            .chain((count == 0 && !self.line.is_empty()).then_some(b'\n'))
        {
            match byte {
                b'\n' => {
                    if !self.oversized
                        && let Ok(line) = std::str::from_utf8(&self.line)
                    {
                        if line.starts_with("[showinfo@reset ")
                            && frame_pts(line)
                                .is_some_and(|pts| pts == "NOPTS" || pts.parse::<i64>().is_ok())
                        {
                            return Err(SourceFailure::TimestampReset);
                        } else if line.starts_with("[showinfo@ingress ")
                            && let Some(pts) = frame_pts(line).and_then(|pts| pts.parse().ok())
                        {
                            let TrackConfig::Video(config) = &attempt.worker.config else {
                                return Err(SourceFailure::InvalidOutput);
                            };
                            let dimensions = |line: &str| -> Option<(u32, u32)> {
                                let (width, height) = value(line, " s:")?.split_once('x')?;
                                Some((width.parse().ok()?, height.parse().ok()?))
                            };
                            if dimensions(line) != Some((config.camera.width, config.camera.height))
                            {
                                return Err(SourceFailure::InvalidOutput);
                            }
                            attempt.video_ingress(pts, config.camera.input_fps)?;
                        } else if line.starts_with("[ashowinfo@ingress ")
                            && let (Some(pts), Some(samples)) =
                                (field(line, " pts:"), field(line, " nb_samples:"))
                        {
                            let Processor::Audio(output) = processor else {
                                return Err(SourceFailure::InvalidOutput);
                            };
                            let rate = field(line, " rate:")
                                .filter(|&rate| rate > 0)
                                .ok_or(SourceFailure::InvalidOutput)?;
                            let samples = rounded(samples * output.rate(), rate);
                            attempt.audio_ingress(
                                pts,
                                samples,
                                output.rate(),
                                output.rate() / 25,
                            )?;
                        } else if line.starts_with("[showinfo@gray ")
                            && let Some(pts) = frame_pts(line).and_then(|pts| pts.parse().ok())
                        {
                            self.gray
                                .as_mut()
                                .ok_or(SourceFailure::InvalidOutput)?
                                .timestamp(pts)?;
                        } else if line.starts_with("[ashowinfo@pcm ")
                            && let (Some(pts), Some(samples)) =
                                (field(line, " pts:"), field(line, " nb_samples:"))
                        {
                            let Processor::Audio(output) = processor else {
                                return Err(SourceFailure::InvalidOutput);
                            };
                            output.pcm(pts, samples)?;
                        } else {
                            let path = if attempt.worker.synthetic.is_none() {
                                attempt.video_path
                            } else {
                                None
                            };
                            self.failure = terminal_diagnostic(line, path, self.failure);
                        }
                    }
                    self.oversized = false;
                    self.line.clear();
                }
                _ if self.line.len() == 4096 => self.oversized = true,
                _ => self.line.push(byte),
            }
        }
        Ok(true)
    }

    fn poll(&self) -> Result<(), SourceFailure> {
        let fd = |descriptor, enabled| libc::pollfd {
            fd: if enabled { descriptor } else { -1 },
            events: libc::POLLIN,
            revents: 0,
        };
        let mut fds = [
            fd(self.stdout.get_ref().as_raw_fd(), !self.stdout_eof),
            fd(self.stderr.as_raw_fd(), !self.stderr_eof),
            self.gray.as_ref().map_or_else(
                || fd(-1, false),
                |gray| {
                    fd(
                        gray.socket.as_raw_fd(),
                        !gray.eof && (!gray.timestamps.is_empty() || self.stderr_eof),
                    )
                },
            ),
        ];
        // SAFETY: fds is a live contiguous array for this bounded poll.
        let result = unsafe {
            libc::poll(
                fds.as_mut_ptr(),
                fds.len() as libc::nfds_t,
                POLL.as_millis() as i32,
            )
        };
        if result < 0 && io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return Err(SourceFailure::InvalidOutput);
        }
        Ok(())
    }
}

fn terminal_diagnostic(
    line: &str,
    path: Option<VideoPath>,
    previous: Option<AttemptFailure>,
) -> Option<AttemptFailure> {
    let source_fault = (line.starts_with("[video4linux2,v4l2 ")
        && (line.contains("Input/output error")
            || line.contains("Cannot open")
            || line.contains("] ioctl(VIDIOC_DQBUF):")
            || line.contains("] ioctl(VIDIOC_STREAMON):")))
        || (line.starts_with("[alsa ")
            && (line.contains("Input/output error")
                || line.contains("Cannot open")
                || line.contains("cannot open audio device")));
    if source_fault {
        return Some(SourceFailure::Unavailable.into());
    }
    if previous == Some(SourceFailure::Unavailable.into()) {
        return previous;
    }
    if path == Some(VideoPath::VaapiDecodeEncode) && vaapi_decode_rejected(line) {
        return Some(AttemptFailure::DecodeRejected);
    }
    if previous != Some(AttemptFailure::DecodeRejected)
        && path.is_some_and(|path| path.encoder() == VideoEncoder::Vaapi)
        && let Some(failure) = vaapi_failure(line)
    {
        return Some(failure.into());
    }
    previous
}

fn vaapi_decode_rejected(line: &str) -> bool {
    // Match setup failures specific to H.264 VA-API decode. Slice errors and
    // per-picture failures can also come from damaged camera packets.
    const NO_DEVICE: &str =
        "No device available for decoder: device type vaapi needed for codec h264.";
    let Some((context, message)) = line.split_once("] ") else {
        return line == NO_DEVICE;
    };
    (context.starts_with("[h264 ")
        && message == "Failed setup for format vaapi: hwaccel initialisation returned error.")
        || (context.starts_with("[vist#") && message == NO_DEVICE)
}

fn vaapi_failure(line: &str) -> Option<SourceFailure> {
    let upload = line.starts_with("[hwupload@capture ") || line.starts_with("[hwupload ");
    let output_diagnostic = if line.starts_with("[vost#") {
        line.split_once("] ").map_or(line, |(_, message)| message)
    } else {
        line
    };
    if output_diagnostic == "Unknown encoder 'h264_vaapi'"
        || (line.starts_with("Invalid device specification \"vaapi=")
            && line.ends_with("\": unknown device type"))
        || line.starts_with("Device creation failed:")
        || (line.starts_with("[AVHWDeviceContext ")
            && (line.contains("Failed") || line.contains("No VA display")))
        || (upload
            && (line.contains("Query format failed")
                || line.contains("A hardware device reference is required")))
    {
        return Some(SourceFailure::EncoderUnavailable);
    }

    // Only classify diagnostics tied to the selected hardware path. Generic
    // output errors can also follow input failure or process interruption.
    if (line.starts_with("[h264_vaapi ") || upload)
        && ["Failed", "Error", "Unable", "No usable"]
            .iter()
            .any(|message| line.contains(message))
    {
        return Some(SourceFailure::EncoderFailed);
    }
    None
}

fn value<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split_once(name)?.1.split_whitespace().next()
}

fn field(line: &str, name: &str) -> Option<i64> {
    value(line, name)?.parse().ok()
}

fn frame_pts(line: &str) -> Option<&str> {
    let (_, record) = line.split_once("] ")?;
    let (frame, pts) = record
        .strip_prefix("n:")?
        .trim_start()
        .split_once(char::is_whitespace)?;
    frame.parse::<u64>().ok()?;
    pts.trim_start()
        .strip_prefix("pts:")?
        .split_whitespace()
        .next()
}

enum Processor {
    Video(Box<VideoOutput>),
    Audio(AudioOutput),
}

impl Processor {
    fn packet(
        &mut self,
        attempt: &mut Attempt<'_>,
        packet: Packet<'_>,
    ) -> Result<(), SourceFailure> {
        match self {
            Self::Video(video) => video.packet(attempt, packet),
            Self::Audio(audio) => audio.packet(attempt, packet),
        }
    }

    fn finish(&mut self, attempt: &mut Attempt<'_>) -> Result<(), SourceFailure> {
        match self {
            Self::Video(video) => {
                video.finish_picture(attempt)?;
                video.publish(attempt);
            }
            Self::Audio(audio) if audio.pending.is_some() || !audio.pcm.is_empty() => {
                return Err(SourceFailure::InvalidOutput);
            }
            Self::Audio(_) => {}
        }
        attempt.update_ready();
        Ok(())
    }
}

fn check_counter(last: &mut Option<u8>, packet: &Packet<'_>) -> Result<(), SourceFailure> {
    if last.is_some_and(|counter| (counter + 1) & 15 != packet.counter) {
        return Err(SourceFailure::InvalidOutput);
    }
    *last = Some(packet.counter);
    Ok(())
}

fn append(attempt: &Attempt<'_>, draft: &mut Option<Draft>, bytes: &[u8]) {
    if let Some(open) = draft
        && let Err(gap) = open.append(bytes)
    {
        *draft = None;
        attempt.worker.shared.gap(attempt.source, gap);
    }
}

fn draft(attempt: &Attempt<'_>) -> Option<Draft> {
    let worker = attempt.worker;
    let manual = worker.shared.lend_units.load(Ordering::Acquire);
    match worker.scratch.draft_for(worker.segment_limit, manual) {
        Ok(draft) => Some(draft),
        Err(gap) => {
            attempt.worker.shared.gap(attempt.source, gap);
            None
        }
    }
}

struct Picture {
    length: Option<usize>,
    received: usize,
    annex_b: AnnexB,
    boundary: Option<Fragment>,
}

struct Fragment {
    first_frame: i64,
    frames: u32,
    draft: Option<Draft>,
}

struct VideoOutput {
    format: VideoFormat,
    gop: u32,
    continuity: Option<u8>,
    tables: [Option<[u8; TS_SIZE]>; 2],
    last_frame: Option<i64>,
    first_frame: Option<i64>,
    cuts: SyntheticVideoCuts,
    picture: Option<Picture>,
    fragment: Option<Fragment>,
}

impl VideoOutput {
    fn new(config: &VideoConfig, cuts: SyntheticVideoCuts) -> Self {
        Self {
            format: VideoFormat {
                width: config.camera.width,
                height: config.camera.height,
                frames_per_second: config.camera.output_fps,
            },
            gop: config.gop,
            continuity: None,
            tables: [None, None],
            last_frame: None,
            first_frame: None,
            cuts,
            picture: None,
            fragment: None,
        }
    }

    fn packet(
        &mut self,
        attempt: &mut Attempt<'_>,
        packet: Packet<'_>,
    ) -> Result<(), SourceFailure> {
        if packet.payload.is_empty() {
            return Ok(());
        }
        match packet.pid {
            0 | PMT_PID if packet.start => {
                self.tables[usize::from(packet.pid == PMT_PID)] = Some(*packet.bytes);
                return Ok(());
            }
            STREAM_PID => check_counter(&mut self.continuity, &packet)?,
            _ => return Ok(()),
        }
        let payload = if packet.start {
            self.finish_picture(attempt)?;
            let pes = Pes::parse(packet.payload, 0xe0).ok_or(SourceFailure::InvalidOutput)?;
            let fps = i64::from(self.format.frames_per_second);
            let pts = unwrap(pes.pts, ticks(attempt.elapsed(), CLOCK));
            let frame = rounded(pts * fps, CLOCK);
            if pes.pts != pes.dts || (pts - rounded(frame * CLOCK, fps)).abs() > 1 {
                return Err(SourceFailure::InvalidOutput);
            }
            if let Some(last) = self.last_frame
                && frame != last + 1
            {
                return Err(SourceFailure::TimestampReset);
            }
            let offset = frame - *self.first_frame.get_or_insert(frame);
            let random_access = match self.cuts {
                SyntheticVideoCuts::FalseFirst if offset == i64::from(self.gop) => true,
                SyntheticVideoCuts::SuppressAfterFirst if offset > 0 => false,
                _ => packet.random_access,
            };
            if self.last_frame.is_none() && !random_access {
                self.discard(attempt);
            }
            self.last_frame = Some(frame);
            if let Some(open) = &self.fragment {
                let elapsed = frame - open.first_frame;
                let bound = i64::from(self.gop);
                if elapsed > bound || (elapsed == bound && !random_access) {
                    self.discard(attempt);
                }
            }
            let boundary = if random_access {
                // Both drafts count against the same scratch budget until
                // the new picture proves the preceding fragment can close.
                let mut open = draft(attempt);
                for table in &self.tables {
                    let table = table.as_ref().ok_or(SourceFailure::InvalidOutput)?;
                    append(attempt, &mut open, table);
                }
                Some(Fragment {
                    first_frame: frame,
                    frames: 0,
                    draft: open,
                })
            } else {
                None
            };
            self.picture = Some(Picture {
                length: pes.length,
                received: 0,
                annex_b: AnnexB::default(),
                boundary,
            });
            pes.payload
        } else {
            packet.payload
        };

        let picture = self.picture.as_mut().ok_or(SourceFailure::InvalidOutput)?;
        picture.received += payload.len();
        if picture
            .length
            .is_some_and(|length| picture.received > length)
        {
            return Err(SourceFailure::InvalidOutput);
        }
        picture.annex_b.inspect(payload);
        if let Some(open) = picture.boundary.as_mut().or(self.fragment.as_mut()) {
            append(attempt, &mut open.draft, packet.bytes);
        }
        if picture.length == Some(picture.received) {
            self.finish_picture(attempt)?;
        }
        Ok(())
    }

    fn finish_picture(&mut self, attempt: &mut Attempt<'_>) -> Result<(), SourceFailure> {
        let Some(picture) = self.picture.take() else {
            return Ok(());
        };
        if picture
            .length
            .is_some_and(|length| length != picture.received)
            || !picture.annex_b.has_picture()
        {
            return Err(SourceFailure::InvalidOutput);
        }
        if let Some(boundary) = picture.boundary {
            if !picture.annex_b.is_idr() {
                self.discard(attempt);
                return Ok(());
            }
            self.publish(attempt);
            self.fragment = Some(boundary);
            attempt.boundary = Some(Instant::now());
        } else if !picture.annex_b.is_inter() {
            self.discard(attempt);
            return Ok(());
        }
        attempt.output = Some(Instant::now());
        if let Some(open) = &mut self.fragment {
            open.frames += 1;
        }
        Ok(())
    }

    fn discard(&mut self, attempt: &Attempt<'_>) {
        self.fragment = None;
        attempt.worker.shared.gap(Source::Camera, Gap::UnsafeCut);
    }

    fn publish(&mut self, attempt: &Attempt<'_>) {
        let Some(Fragment {
            first_frame,
            frames,
            draft: Some(draft),
        }) = self.fragment.take()
        else {
            return;
        };
        if !(1..=self.gop).contains(&frames) {
            return;
        }
        let fps = self.format.frames_per_second;
        let time = nanos(first_frame, i64::from(fps));
        attempt.worker.shared.publish(
            Source::Camera,
            Timing {
                generation: attempt.generation,
                presentation_ns: time,
                decode_ns: time,
                playable_duration: Duration::from_secs(u64::from(frames)) / fps,
            },
            Codec::H264 {
                format: self.format,
                boundary: RandomAccess::ClosedIdr,
                frames,
            },
            draft,
        );
    }
}

struct AudioUnit {
    expected: usize,
    received: usize,
    pts: i64,
    samples: u16,
    priming: u16,
    draft: Option<Draft>,
}

struct AudioOutput {
    format: AudioFormat,
    continuity: Option<u8>,
    pcm: VecDeque<(i64, u16)>,
    pending: Option<AudioUnit>,
    primed: bool,
}

impl AudioOutput {
    fn new(sample_rate_hz: u32) -> Self {
        Self {
            format: AudioFormat { sample_rate_hz },
            continuity: None,
            pcm: VecDeque::new(),
            pending: None,
            primed: false,
        }
    }

    fn rate(&self) -> i64 {
        i64::from(self.format.sample_rate_hz)
    }

    fn pcm(&mut self, pts: i64, samples: i64) -> Result<(), SourceFailure> {
        if !(1..=AAC_SAMPLES).contains(&samples) || self.pcm.len() == 128 {
            return Err(SourceFailure::InvalidOutput);
        }
        self.pcm.push_back((pts, samples as u16));
        Ok(())
    }

    fn packet(
        &mut self,
        attempt: &mut Attempt<'_>,
        packet: Packet<'_>,
    ) -> Result<(), SourceFailure> {
        if packet.pid != STREAM_PID || packet.payload.is_empty() {
            return Ok(());
        }
        check_counter(&mut self.continuity, &packet)?;
        let payload = if packet.start {
            if self.pending.is_some() {
                return Err(SourceFailure::InvalidOutput);
            }
            let pes = Pes::parse(packet.payload, 0xc0).ok_or(SourceFailure::InvalidOutput)?;
            let expected = adts_length(pes.payload, self.format.sample_rate_hz)
                .filter(|&length| Some(length) == pes.length)
                .ok_or(SourceFailure::InvalidOutput)?;
            let (mut pts, mut samples) = *self.pcm.front().ok_or(SourceFailure::InvalidOutput)?;
            let mut priming = 0;
            if !self.primed {
                pts -= AAC_SAMPLES;
                priming = AAC_SAMPLES as u16;
                samples = priming;
                self.primed = true;
            } else {
                self.pcm.pop_front();
            }
            let expected_pts = rounded(pts * CLOCK, self.rate());
            if pes.pts != pes.dts || (unwrap(pes.pts, expected_pts) - expected_pts).abs() > 1 {
                return Err(SourceFailure::InvalidOutput);
            }
            self.pending = Some(AudioUnit {
                expected,
                received: 0,
                pts,
                samples,
                priming,
                draft: draft(attempt),
            });
            pes.payload
        } else {
            packet.payload
        };
        let unit = self.pending.as_mut().ok_or(SourceFailure::InvalidOutput)?;
        unit.received += payload.len();
        if unit.received > unit.expected {
            return Err(SourceFailure::InvalidOutput);
        }
        append(attempt, &mut unit.draft, payload);
        if unit.received == unit.expected {
            let unit = self.pending.take().expect("complete audio unit");
            let playable = unit.samples - unit.priming;
            if playable != 0 {
                attempt.output = Some(Instant::now());
            }
            if let Some(draft) = unit.draft {
                let rate = self.rate();
                let time = nanos(unit.pts, rate);
                attempt.worker.shared.publish(
                    Source::Microphone,
                    Timing {
                        generation: attempt.generation,
                        presentation_ns: time,
                        decode_ns: time,
                        playable_duration: Duration::from_nanos(
                            nanos(i64::from(playable), rate) as u64
                        ),
                    },
                    Codec::AacLc {
                        format: self.format,
                        samples: AAC_SAMPLES as u16,
                        priming: unit.priming,
                        padding: AAC_SAMPLES as u16 - unit.samples,
                    },
                    draft,
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{ffi::OsString, sync::mpsc};

    use super::*;

    #[test]
    fn revoked_read_keeps_its_scratch_charge_until_it_exits() {
        let settings = Settings::parse(
            &include_str!("../config.example.toml")
                .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                .replace("delivery_routes = []", "delivery_routes = [2001]"),
        )
        .unwrap();
        let (entered, reading) = mpsc::sync_channel(1);
        let (resume, wait) = mpsc::sync_channel(1);
        let wait = std::sync::Mutex::new(wait);
        let timeout = Duration::from_secs(2);
        let mut session = CaptureSession::stalled_read_fixture(&settings, move || {
            entered.send(()).unwrap();
            wait.lock().unwrap().recv_timeout(timeout).unwrap();
        });
        let lease = session.take_unit().unwrap();
        let read = thread::spawn(move || lease.read_at(0, &mut [0]));
        reading.recv_timeout(timeout).unwrap();
        let charged = session.status().scratch_used;
        session.shared.revoked.store(true, Ordering::Release);
        let reclaim = session
            .shared
            .reclaim(Instant::now() + Duration::from_millis(20));
        let still_charged = session.status().scratch_used;
        resume.send(()).unwrap();
        assert!(reclaim.is_err());
        assert!(charged > 0);
        assert_eq!(charged, still_charged);
        assert_eq!(
            read.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        session.stop().unwrap();
        assert_eq!(session.status().scratch_used, 0);
    }

    pub(super) enum TimingFixture {
        Video,
        Audio(Duration),
        Decode {
            tail: &'static str,
            gray_fault: GrayFault,
            launches: mpsc::Sender<Launch>,
        },
    }

    #[derive(Clone, Copy)]
    pub(super) enum GrayFault {
        Partial,
        Unmatched,
        PartialWhileRunning,
        Absent,
        VideoOnlyRecovery,
    }

    pub(crate) struct Launch {
        generation: u64,
        reopen: u8,
        at: Duration,
        args: Vec<OsString>,
    }

    const DECODE_REJECTION: &str =
        "[h264 @ 0x1234] Failed setup for format vaapi: hwaccel initialisation returned error.";
    const SOURCE_FAULT: &str =
        "[video4linux2,v4l2 @ 0x1234] ioctl(VIDIOC_DQBUF): Input/output error";
    const TIMESTAMP_RESET: &str = "[showinfo@reset @ 0x1234] n: 0 pts: NOPTS";

    pub(super) fn decode_fixture(
        attempt: &Attempt<'_>,
        command: &mut Command,
        gray_fd: Option<RawFd>,
    ) {
        let Some(TimingFixture::Decode {
            tail,
            gray_fault,
            launches,
        }) = &attempt.worker.timing_fixture
        else {
            return;
        };
        launches
            .send(Launch {
                generation: attempt.generation,
                reopen: attempt.reopen,
                at: attempt.elapsed(),
                args: command.get_args().map(OsString::from).collect(),
            })
            .unwrap();
        *command = Command::new("bash");
        let script = match (attempt.generation, gray_fault) {
            (1, GrayFault::Unmatched) => format!(
                "printf '%s\\n' \"$1\" >&2\nprintf '%s' \"$2\" >&2\nexec 2>&-\n\
                 printf '%2304s' x >&{}\nexit 1",
                gray_fd.unwrap()
            ),
            (1, GrayFault::Partial | GrayFault::PartialWhileRunning) => {
                let gray_fd = gray_fd.unwrap();
                let finish = if matches!(gray_fault, GrayFault::PartialWhileRunning) {
                    "exec sleep 3"
                } else {
                    "exit 1"
                };
                // Close grayscale before publishing the diagnostic. A second
                // stderr write can supersede the earlier decode rejection.
                format!(
                    "printf '%s\\n' '[showinfo@gray @ 0x1234] n: 0 pts: 18000' >&2\n\
                     printf x >&{gray_fd}\nexec {gray_fd}>&-\nsleep 0.05\n\
                     printf '%s\\n' \"$1\" >&2\nsleep 0.05\nprintf '%s' \"$2\" >&2\n{finish}"
                )
            }
            (1, GrayFault::Absent | GrayFault::VideoOnlyRecovery) => {
                "printf '%s\\n' \"$1\" >&2\nsleep 0.05\nprintf '%s\\n' \"$2\" >&2\nexec sleep 3"
                    .to_owned()
            }
            (3, _) => "kill -TERM $$".to_owned(),
            _ => "exit 1".to_owned(),
        };
        command.args(["-c", &script, "decode-fixture", DECODE_REJECTION, tail]);
    }

    const FIRST_VIDEO_PTS: [i64; 2] = [10_170, 153_270];
    const AUDIO_START: Duration = Duration::from_millis(87);

    pub(super) fn video_fixture(
        attempt: &Attempt<'_>,
        command: &mut Command,
        config: &VideoConfig,
        gray_fd: RawFd,
    ) -> Result<(), SourceFailure> {
        let origin = attempt.clock_origin(CLOCK)?;
        let (source, pts) = match attempt.generation {
            1 => (
                "testsrc2=s=160x90:r=30",
                format!(
                    "if(eq(N,0),0,if(eq(N,43),NAN,{origin}+{}+(N-1)*3000))",
                    FIRST_VIDEO_PTS[0]
                ),
            ),
            // Pause frame delivery after regular frames while the source stays open.
            2 => (
                "testsrc2=s=160x90:r=30,setpts='PTS+60/TB*gte(N,39)'",
                format!("{origin}+{}+N*3000", FIRST_VIDEO_PTS[1]),
            ),
            _ => return Err(SourceFailure::Unavailable),
        };
        command.args(["-f", "lavfi", "-i", source]);
        let gate = v4l2_timing(origin, config.camera.input_fps, attempt.worker.timeout);
        let timing = format!("[0:v]realtime=limit=90,settb=1/{CLOCK},setpts='{pts}'[clock];{gate}");
        Attempt::video_outputs(
            command,
            config,
            Some(gray_fd),
            VideoPath::Software,
            false,
            &timing,
        );
        Ok(())
    }

    fn gate_probe_graph(pts: &str, gate: &str) -> String {
        format!(
            "[0:v]settb=1/{CLOCK},setpts='{pts}'[clock];{gate}\
             [accepted]split[gray][encode];\
             [gray]showinfo@gray_probe=checksum=0,nullsink;\
             [encode]showinfo@encode_probe=checksum=0[output]"
        )
    }

    fn probe_pts<'a>(stderr: &'a str, tag: &'a str) -> impl Iterator<Item = &'a str> {
        stderr
            .lines()
            .filter(move |line| line.starts_with(tag))
            .filter_map(frame_pts)
    }

    fn assert_branch_pts(stderr: &str, expected: &[i64]) {
        for tag in ["[showinfo@gray_probe ", "[showinfo@encode_probe "] {
            let actual: Vec<i64> = probe_pts(stderr, tag)
                .map(|pts| pts.parse().unwrap())
                .collect();
            assert_eq!(actual, expected, "{stderr}");
        }
    }

    fn gate_records(input_fps: u32, source_pts: &[&str], accepted: &[i64], reset: Option<&str>) {
        let realtime = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let origin = ticks(realtime - Duration::from_secs(10), CLOCK);
        let pts =
            source_pts
                .iter()
                .enumerate()
                .rev()
                .fold("NAN".to_owned(), |rest, (index, time)| {
                    let time = time.replace("origin", &origin.to_string());
                    format!("if(eq(N,{index}),{time},{rest})")
                });
        let gate = v4l2_timing(origin, input_fps, Duration::from_secs(15));
        let graph = gate_probe_graph(&pts, &gate);
        let input = format!(
            "color=s=32x32:r={input_fps},trim=end_frame={}",
            source_pts.len()
        );
        let output = encoding::ffmpeg()
            .args([
                "-f",
                "lavfi",
                "-i",
                &input,
                "-filter_complex",
                &graph,
                "-map",
                "[output]",
                "-fps_mode",
                "passthrough",
                "-f",
                "null",
                "-",
            ])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        assert_branch_pts(&stderr, accepted);
        let expected = reset.map(|pts| {
            pts.strip_prefix("origin+").map_or_else(
                || pts.to_owned(),
                |offset| (origin + offset.parse::<i64>().unwrap()).to_string(),
            )
        });
        assert_eq!(
            probe_pts(&stderr, "[showinfo@reset ").collect::<Vec<_>>(),
            expected.as_deref().into_iter().collect::<Vec<_>>(),
            "{stderr}"
        );
    }

    #[test]
    #[ignore = "requires FFmpeg"]
    fn v4l2_gate_routes_only_anchored_bounded_frames() {
        let accepted = [180_000, 182_517, 186_105, 192_219, 199_064, 208_064];
        let too_far = "origin+217065";
        // The rejected frame's record retains its absolute PTS. Later
        // otherwise-valid frames cannot restart the latched attempt.
        gate_records(
            30,
            &[
                "0",
                "NAN",
                "origin-1",
                "origin+9000000",
                "origin+180000",
                "origin+182517",
                "origin+186105",
                "origin+192219",
                "origin+199064",
                "origin+208064",
                too_far,
                "origin+211064",
            ],
            &accepted,
            Some(too_far),
        );
        gate_records(
            1,
            &[
                "origin+180000",
                "origin+450000",
                "origin+720001",
                "origin+540000",
            ],
            &[180_000, 450_000],
            Some("origin+720001"),
        );
        for rejected in ["NAN", "origin+179999", "origin+9000000"] {
            gate_records(
                30,
                &["0", "origin+180000", rejected, "origin+183000"],
                &[180_000],
                Some(if rejected == "NAN" { "NOPTS" } else { rejected }),
            );
        }
        gate_records(
            1,
            &["origin+900000", "origin+1160000", "origin+903000"],
            &[900_000],
            Some("origin+1160000"),
        );
        gate_records(30, &["0", "NAN", "origin-1", "origin+9000000"], &[], None);
    }

    #[test]
    fn v4l2_frame_change_options_follow_cli_support() {
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        std::fs::create_dir_all(&target).unwrap();
        let probe = target.join(format!("frame-change-probe-{}", std::process::id()));
        let mut script = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o700)
            .open(&probe)
            .unwrap();
        script
            .write_all(
                br#"#!/bin/sh
[ "$#" -eq 3 ] && [ "$1" = "-drop_changed" ] &&
    [ "$2" = "1" ] && [ "$3" = "-version" ]
"#,
            )
            .unwrap();
        drop(script);
        // Children forked by parallel tests while the script was open for
        // writing keep it busy until they exec or exit.
        let deadline = Instant::now() + Duration::from_secs(2);
        while Command::new(&probe)
            .status()
            .is_err_and(|error| error.kind() == io::ErrorKind::ExecutableFileBusy)
        {
            assert!(Instant::now() < deadline, "probe script stayed busy");
            thread::sleep(POLL);
        }

        let mut modern = Command::new(&probe);
        let result = v4l2_decode_options(
            &mut modern,
            Instant::now() + Duration::from_secs(2),
            &AtomicBool::new(false),
        );
        std::fs::remove_file(probe).unwrap();
        result.unwrap();
        assert!(modern.get_args().eq(["-drop_changed", "1"]));

        let mut legacy = Command::new("false");
        v4l2_decode_options(
            &mut legacy,
            Instant::now() + Duration::from_secs(2),
            &AtomicBool::new(false),
        )
        .unwrap();
        let expected = ["-reinit_filter", "0", "-flags", "+drop_changed"];
        assert!(legacy.get_args().eq(expected));
    }

    #[test]
    #[ignore = "requires FFmpeg and libx264"]
    fn v4l2_format_change_cannot_rebuild_the_timing_gate() {
        let mut h264 = Vec::new();
        for format in ["yuv420p", "yuv444p"] {
            let output = encoding::ffmpeg()
                .args([
                    "-f",
                    "lavfi",
                    "-i",
                    "color=s=32x32:r=30",
                    "-frames:v",
                    "5",
                    "-c:v",
                    "libx264",
                    "-threads:v",
                    "1",
                    "-preset",
                    "ultrafast",
                    "-tune",
                    "zerolatency",
                    "-pix_fmt",
                    format,
                    "-f",
                    "h264",
                    "pipe:1",
                ])
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            h264.extend(output.stdout);
        }

        let realtime = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let origin = ticks(realtime - Duration::from_secs(2), CLOCK);
        let gate = v4l2_timing(origin, 30, Duration::from_secs(5));
        let valid_pts = [180_000, 183_000, 186_000, 189_000, 192_000];
        for (pts, expected, reset) in [
            ("PTS", &valid_pts[..], None),
            ("if(eq(PTS,6000),NAN,PTS)", &valid_pts[..2], Some("NOPTS")),
        ] {
            let graph = gate_probe_graph(&format!("{origin}+180000+{pts}"), &gate);
            let mut command = encoding::ffmpeg();
            v4l2_decode_options(
                &mut command,
                Instant::now() + Duration::from_secs(2),
                &AtomicBool::new(false),
            )
            .unwrap();
            let mut child = command
                .args([
                    "-threads",
                    "2",
                    "-f",
                    "h264",
                    "-i",
                    "pipe:0",
                    "-filter_complex",
                    &graph,
                    "-map",
                    "[output]",
                    "-fps_mode",
                    "passthrough",
                    "-f",
                    "null",
                    "-",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child.stdin.take().unwrap().write_all(&h264).unwrap();
            let output = child.wait_with_output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert_branch_pts(&stderr, expected);
            assert_eq!(
                probe_pts(&stderr, "[showinfo@reset ").collect::<Vec<_>>(),
                reset.as_slice(),
                "{stderr}"
            );
            assert_eq!(
                stderr
                    .lines()
                    .filter(|line| {
                        line.starts_with("[showinfo@reset ") && line.contains("] config in ")
                    })
                    .count(),
                1,
                "{stderr}"
            );
        }
    }

    fn fixture_worker() -> Worker {
        let config = VideoConfig {
            camera: CameraSettings {
                device: "/unused".into(),
                input_format: InputFormat::H264,
                width: 160,
                height: 90,
                input_fps: 30,
                output_fps: 15,
                startup_timeout_seconds: 2,
            },
            detector: Some(DetectorConfig {
                width: 64,
                height: 36,
                pixel_threshold: 20,
                min_changed_pixels: 40,
                min_sample_period: Duration::from_millis(200),
                max_sample_interval: Duration::from_secs(1),
                confirmation_time: Duration::from_millis(200),
                stabilization_time: Duration::from_secs(10),
                background_time_constant: Duration::from_secs(30),
            }),
            encoder: VideoEncoder::Software,
            render_device: None,
            fallback: false,
            cpu_decode_only: false,
            gop: 15,
            bitrate: 300,
        };
        let scratch = Arc::new(Scratch::new(None, 8 * 1024 * 1024).unwrap());
        Worker {
            shared: Arc::new(Shared {
                epoch: Instant::now() - Duration::from_millis(225),
                cancelled: Arc::default(),
                revoked: AtomicBool::new(false),
                drain_deadline: OnceLock::new(),
                lend_units: AtomicBool::new(false),
                queue_limits: [8, 256],
                inner: Mutex::new(State::new(true, config.encoder, Arc::clone(&scratch))),
                before_read: None,
            }),
            scratch,
            config: TrackConfig::Video(config),
            synthetic: None,
            timeout: Duration::from_secs(2),
            segment_limit: 1024 * 1024,
            timing_fixture: Some(TimingFixture::Video),
        }
    }

    pub(crate) fn start_video_only_decode_recovery(
        capture: &mut Capture<'_>,
        launches: mpsc::Sender<Launch>,
    ) -> Result<CaptureSession, CaptureError> {
        assert!(!capture.has_active_session());
        let mut worker = fixture_worker();
        let TrackConfig::Video(config) = &mut worker.config else {
            unreachable!();
        };
        config.detector = None;
        config.encoder = VideoEncoder::Vaapi;
        config.render_device = Some("/unused/render".into());
        worker.timeout =
            Duration::from_secs(capture.settings.camera().startup_timeout_seconds.into());
        worker.shared.lend_units.store(true, Ordering::Release);
        {
            let mut state = worker.shared.lock();
            state.encoder = config.encoder;
            state.tracks[Source::Microphone.index()].state = TrackState::Disabled;
        }
        worker.timing_fixture = Some(TimingFixture::Decode {
            tail: "",
            gray_fault: GrayFault::VideoOnlyRecovery,
            launches,
        });
        capture.active = Arc::downgrade(&worker.scratch);
        let mut session = CaptureSession {
            shared: Arc::clone(&worker.shared),
            workers: Vec::new(),
            video_publication_wait: Duration::ZERO,
        };
        session.spawn(worker)?;
        Ok(session)
    }

    pub(super) fn recover_video_only(attempt: &mut Attempt<'_>) -> bool {
        if !matches!(
            attempt.worker.timing_fixture,
            Some(TimingFixture::Decode {
                gray_fault: GrayFault::VideoOnlyRecovery,
                ..
            })
        ) {
            return false;
        }
        let TrackConfig::Video(config) = &attempt.worker.config else {
            unreachable!();
        };
        if !config.cpu_decode_only {
            return false;
        }

        // Model a working CPU-decoded source without a render node or FFmpeg.
        // Only the real supervisor's decode downgrade can reach this branch.
        assert_eq!(attempt.generation, 2);
        attempt.video_path = Some(config.path(false));
        let now = Instant::now();
        attempt.ingress = Some((0, 0, now));
        attempt.output = Some(now);
        attempt.boundary = Some(now);
        attempt.update_ready();
        let start = (attempt.elapsed() + Duration::from_secs(1)).as_nanos() as i64;
        let mut draft = attempt.worker.scratch.draft(1024).unwrap();
        draft.append(&[42]).unwrap();
        attempt.worker.shared.publish(
            Source::Camera,
            Timing {
                generation: attempt.generation,
                presentation_ns: start,
                decode_ns: start,
                playable_duration: Duration::from_secs(1),
            },
            Codec::H264 {
                format: VideoFormat {
                    width: config.camera.width,
                    height: config.camera.height,
                    frames_per_second: config.camera.output_fps,
                },
                boundary: RandomAccess::ClosedIdr,
                frames: config.camera.output_fps,
            },
            draft,
        );
        while !attempt.worker.cancelled() {
            thread::sleep(POLL);
        }
        true
    }

    #[test]
    fn vaapi_decode_selection_follows_input_and_encoder() {
        let mut worker = fixture_worker();
        let TrackConfig::Video(config) = &mut worker.config else {
            unreachable!();
        };
        for (requested, render, input, synthetic, expected) in [
            (
                Encoder::Auto,
                true,
                InputFormat::H264,
                false,
                VideoPath::VaapiDecodeEncode,
            ),
            (
                Encoder::Vaapi,
                true,
                InputFormat::H264,
                false,
                VideoPath::VaapiDecodeEncode,
            ),
            (
                Encoder::Auto,
                true,
                InputFormat::Mjpeg,
                false,
                VideoPath::VaapiEncode,
            ),
            (
                Encoder::Vaapi,
                true,
                InputFormat::Mjpeg,
                false,
                VideoPath::VaapiEncode,
            ),
            (
                Encoder::Software,
                true,
                InputFormat::H264,
                false,
                VideoPath::Software,
            ),
            (
                Encoder::Auto,
                false,
                InputFormat::H264,
                false,
                VideoPath::Software,
            ),
            (
                Encoder::Auto,
                true,
                InputFormat::H264,
                true,
                VideoPath::Software,
            ),
        ] {
            config.encoder = selected_encoder(&requested, render);
            config.render_device = render.then(|| "/unused/render".into());
            config.camera.input_format = input;
            assert_eq!(config.path(synthetic), expected);
        }
    }

    fn arguments(args: &[OsString]) -> Vec<&str> {
        args.iter().map(|arg| arg.to_str().unwrap()).collect()
    }

    #[test]
    fn vaapi_decode_arguments_preserve_timing_and_scale_only_samples() {
        let mut worker = fixture_worker();
        worker.timing_fixture = None;
        let TrackConfig::Video(config) = &mut worker.config else {
            unreachable!();
        };
        config.encoder = VideoEncoder::Vaapi;
        config.render_device = Some("/unused/render".into());
        let TrackConfig::Video(config) = &worker.config else {
            unreachable!();
        };
        let mut attempt = Attempt::new(&worker, 1, 0);
        let mut command = Command::new("true");
        assert_eq!(
            attempt.video_command(&mut command, config, Some(9)),
            Ok(VideoPath::VaapiDecodeEncode)
        );
        let args: Vec<_> = command
            .get_args()
            .map(|arg| arg.to_str().unwrap())
            .collect();
        assert_eq!(
            &args[..args
                .iter()
                .position(|&arg| arg == "-filter_complex")
                .unwrap()],
            [
                "-init_hw_device",
                "vaapi=capture:/unused/render",
                "-filter_hw_device",
                "capture",
                "-hwaccel",
                "vaapi",
                "-hwaccel_device",
                "capture",
                "-hwaccel_output_format",
                "vaapi",
                "-drop_changed",
                "1",
                "-probesize",
                "1048576",
                "-analyzeduration",
                "1000000",
                "-threads",
                "2",
                "-f",
                "v4l2",
                "-timestamps",
                "abs",
                "-input_format",
                "h264",
                "-video_size",
                "160x90",
                "-framerate",
                "30",
                "-i",
                "/unused",
            ]
        );
        let graph = args
            .windows(2)
            .find(|pair| pair[0] == "-filter_complex")
            .unwrap()[1];
        let origin = graph
            .split_once("[anchored]setpts=PTS-")
            .unwrap()
            .1
            .split_once("[accepted]")
            .unwrap()
            .0;
        let expected = format!(
            "[0:v]settb=1/90000[clock];{}\
             [accepted]showinfo@ingress=checksum=0,split[encode][sample];\
             [encode]fps=fps=15:round=up[video];\
             [sample]select='isnan(prev_selected_pts)+gte(pts-prev_selected_pts,18000)',\
             scale_vaapi=w=64:h=36:format=nv12,hwdownload,format=nv12,format=gray,showinfo@gray=checksum=0[gray]",
            v4l2_timing(origin.parse().unwrap(), 30, Duration::from_secs(2))
        );
        assert_eq!(graph, expected);
        for flags in [
            ["-map", "[video]", "-c:v", "h264_vaapi"].as_slice(),
            ["-idr_interval", "0", "-async_depth", "1"].as_slice(),
            ["-aud", "1", "-bf", "0", "-g", "15"].as_slice(),
            ["-fps_mode", "passthrough"].as_slice(),
            ["-mpegts_copyts", "1", "-avoid_negative_ts", "disabled"].as_slice(),
            ["-f", "rawvideo", "pipe:9"].as_slice(),
        ] {
            assert!(
                args.windows(flags.len()).any(|pair| pair == flags),
                "{flags:?}"
            );
        }
    }

    #[test]
    fn vaapi_decode_resolves_terminal_diagnostics_before_reopen() {
        use GrayFault::{Absent, Partial, Unmatched};
        for (gray_fault, tail, expected, downgraded, auto) in [
            (Partial, "", SourceFailure::ProcessExit, true, true),
            (Partial, "", SourceFailure::ProcessExit, true, false),
            (
                Partial,
                SOURCE_FAULT,
                SourceFailure::Unavailable,
                false,
                true,
            ),
            (
                Partial,
                TIMESTAMP_RESET,
                SourceFailure::TimestampReset,
                false,
                true,
            ),
            (Unmatched, "", SourceFailure::ProcessExit, true, true),
            (Absent, "", SourceFailure::ProcessExit, true, true),
            (
                Absent,
                SOURCE_FAULT,
                SourceFailure::Unavailable,
                false,
                true,
            ),
            (
                Absent,
                TIMESTAMP_RESET,
                SourceFailure::TimestampReset,
                false,
                true,
            ),
            (
                Unmatched,
                SOURCE_FAULT,
                SourceFailure::Unavailable,
                false,
                true,
            ),
        ] {
            let mut worker = fixture_worker();
            let TrackConfig::Video(config) = &mut worker.config else {
                unreachable!();
            };
            config.encoder = VideoEncoder::Vaapi;
            config.render_device = Some("/unused/render".into());
            config.fallback = auto;
            let detector = !matches!(gray_fault, Absent);
            if !detector {
                config.detector = None;
                worker.timeout = Duration::from_millis(300);
            }
            worker.shared.lock().encoder = config.encoder;
            let (send, receive) = mpsc::channel();
            worker.timing_fixture = Some(TimingFixture::Decode {
                tail,
                gray_fault,
                launches: send,
            });
            let mut session = CaptureSession {
                shared: Arc::clone(&worker.shared),
                workers: Vec::new(),
                video_publication_wait: Duration::ZERO,
            };
            session.spawn(worker).unwrap();
            let mut events = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(6);
            while session.status().camera.state != TrackState::Exhausted {
                while let Some(event) = session.take_event() {
                    events.push(event);
                }
                assert!(Instant::now() < deadline, "{events:?}");
                thread::sleep(Duration::from_millis(5));
            }
            while let Some(event) = session.take_event() {
                events.push(event);
            }
            // Repeated ProcessExit is coalesced if the observer misses the
            // first notification, so its occurrences still count all losses.
            let losses: u64 = events
                .iter()
                .filter_map(|event| {
                    (event.kind == EventKind::Lost(expected)).then_some(event.occurrences)
                })
                .sum();
            assert_eq!(losses, if downgraded { 4 } else { 1 }, "{events:?}");
            assert!(
                events
                    .iter()
                    .any(|event| event.kind == EventKind::RetryExhausted)
            );
            assert_eq!(session.status().camera.generation, 4);
            assert_eq!(session.status().encoder, VideoEncoder::Vaapi);
            assert_eq!(session.effective_video_path(), None);
            session.stop().unwrap();
            assert_eq!(session.status().scratch_used, 0);
            let launches: Vec<_> = receive.try_iter().collect();
            assert_eq!(launches.len(), 4);
            for (index, launch) in launches.iter().enumerate() {
                assert_eq!(launch.generation, index as u64 + 1);
                assert_eq!(usize::from(launch.reopen), index);
                let args = arguments(&launch.args);
                assert!(args.windows(2).any(|pair| pair == ["-c:v", "h264_vaapi"]));
                assert_eq!(args.contains(&"-hwaccel"), index == 0 || !downgraded);
                let graph = args
                    .windows(2)
                    .find(|pair| pair[0] == "-filter_complex")
                    .unwrap()[1];
                assert_eq!(graph.contains("hwupload@capture"), index != 0 && downgraded);
                assert_eq!(graph.contains("showinfo@gray"), detector);
                assert_eq!(args.contains(&"[gray]"), detector);
                assert!(graph.contains("showinfo@reset"));
                if index > 0 {
                    assert!(
                        launch.at - launches[index - 1].at
                            >= Duration::from_millis(REOPEN_BACKOFF_MS[index - 1])
                    );
                }
            }
        }
    }

    #[test]
    fn vaapi_decode_partial_gray_expires_while_running_with_open_pipes() {
        let mut worker = fixture_worker();
        worker.timeout = Duration::from_millis(300);
        let TrackConfig::Video(config) = &mut worker.config else {
            unreachable!();
        };
        config.encoder = VideoEncoder::Vaapi;
        config.render_device = Some("/unused/render".into());
        let (send, _receive) = mpsc::channel();
        worker.timing_fixture = Some(TimingFixture::Decode {
            tail: "",
            gray_fault: GrayFault::PartialWhileRunning,
            launches: send,
        });
        let mut attempt = Attempt::new(&worker, 1, 0);
        // Begin at the running state. The live child keeps stdout and stderr
        // open long past the watchdog after closing a partial grayscale frame.
        attempt
            .video_ingress(ticks(attempt.elapsed(), CLOCK), 30)
            .unwrap();
        attempt.output = Some(Instant::now());
        attempt.boundary = attempt.output;
        attempt.gray = true;
        attempt.update_ready();
        assert_eq!(worker.shared.lock().tracks[0].state, TrackState::Running);

        let mut child = None;
        let failure = attempt.capture(&mut child).unwrap_err();
        assert_eq!(failure, AttemptFailure::DecodeRejected);
        assert_eq!(failure.public_class(), SourceFailure::ProcessExit);
        assert!(child.as_mut().unwrap().0.try_wait().unwrap().is_none());
    }

    #[test]
    fn terminal_child_status_preserves_exit_code_and_signal() {
        let mut worker = fixture_worker();
        let (send, _receive) = mpsc::channel();
        worker.timing_fixture = Some(TimingFixture::Decode {
            tail: "",
            gray_fault: GrayFault::Absent,
            launches: send,
        });
        for (generation, code, signal) in [(2, Some(1), None), (3, None, Some(libc::SIGTERM))] {
            let mut attempt = Attempt::new(&worker, generation, 0);
            let failure = attempt.capture(&mut None).unwrap_err();
            assert_eq!(failure, AttemptFailure::ChildExit { code, signal });
            assert_eq!(failure.public_class(), SourceFailure::ProcessExit);
        }
    }

    #[test]
    fn child_wait_failure_preserves_optional_errno() {
        for (error, errno) in [
            (
                io::Error::from_raw_os_error(libc::ECHILD),
                Some(libc::ECHILD),
            ),
            (io::Error::other("synthetic wait failure"), None),
        ] {
            let failure = AttemptFailure::wait_error(error);
            assert_eq!(failure, AttemptFailure::WaitError { errno });
            assert_eq!(failure.public_class(), SourceFailure::ProcessExit);
        }
    }

    #[test]
    fn vaapi_decode_effective_path_requires_ready_current_generation() {
        let worker = fixture_worker();
        let session = CaptureSession {
            shared: Arc::clone(&worker.shared),
            workers: Vec::new(),
            video_publication_wait: Duration::ZERO,
        };
        for (generation, path) in [
            (1, VideoPath::VaapiDecodeEncode),
            (2, VideoPath::VaapiEncode),
        ] {
            {
                let mut state = worker.shared.lock();
                state.tracks[0].generation = generation;
                state.tracks[0].state = TrackState::Reopening;
            }
            let mut attempt = Attempt::new(&worker, generation, generation as u8 - 1);
            attempt.video_path = Some(path);
            attempt
                .video_ingress(ticks(attempt.elapsed(), CLOCK), 30)
                .unwrap();
            attempt.output = Some(Instant::now());
            attempt.boundary = attempt.output;
            attempt.update_ready();
            assert_eq!(session.effective_video_path(), None);
            attempt.gray = true;
            attempt.update_ready();
            assert_eq!(session.effective_video_path(), Some((generation, path)));
        }
        worker.shared.cancelled.store(true, Ordering::Release);
        assert_eq!(session.effective_video_path(), None);
    }

    #[test]
    #[ignore = "requires FFmpeg"]
    fn v4l2_fixture_preserves_first_timestamps_and_recovers() {
        let video = fixture_worker();
        let shared = Arc::clone(&video.shared);
        let scratch = Arc::downgrade(&video.scratch);
        let mut session = CaptureSession {
            shared: Arc::clone(&shared),
            workers: Vec::new(),
            video_publication_wait: Duration::ZERO,
        };
        session
            .spawn(Worker {
                shared,
                scratch: Arc::clone(&video.scratch),
                config: TrackConfig::Audio(AudioSettings {
                    enabled: true,
                    device: "/unused".into(),
                    sample_rate_hz: 16_000,
                    bitrate_kbps: 64,
                    gain_db: 0,
                }),
                synthetic: Some(SyntheticInput::default()),
                timeout: video.timeout,
                segment_limit: video.segment_limit,
                timing_fixture: Some(TimingFixture::Audio(AUDIO_START)),
            })
            .unwrap();
        session.spawn(video).unwrap();

        let deadline = Instant::now() + Duration::from_secs(10);
        let mut samples = [None; 2];
        let mut fragments = [None, None];
        let mut audio_priming = None;
        let mut first_playable_audio = None;
        let mut events = Vec::new();
        loop {
            while let Some(event) = session.take_event() {
                events.push(event);
            }
            if let Some(sample) = session.take_gray()
                && let Some(first) = samples.get_mut(sample.generation as usize - 1)
            {
                first.get_or_insert(sample.timestamp.as_nanos() as i64);
            }
            while let Some(unit) = session.take_unit() {
                let info = unit.info();
                match info.codec {
                    Codec::H264 { .. } if info.timing.generation <= 2 => {
                        fragments[info.timing.generation as usize - 1].get_or_insert(unit);
                    }
                    Codec::AacLc {
                        priming, format, ..
                    } if info.timing.generation == 1 => {
                        if priming > 0 {
                            assert_eq!(i64::from(priming), AAC_SAMPLES);
                            assert!(info.timing.playable_duration.is_zero());
                            audio_priming.get_or_insert(
                                info.timing.presentation_ns
                                    + nanos(i64::from(priming), i64::from(format.sample_rate_hz)),
                            );
                        } else {
                            first_playable_audio.get_or_insert(info.timing.presentation_ns);
                        }
                    }
                    _ => {}
                }
            }
            if events.iter().any(|event| {
                event.source == Source::Camera
                    && event.generation == 2
                    && event.kind == EventKind::Lost(SourceFailure::Timeout)
            }) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "{:?}, {events:?}",
                session.status()
            );
            thread::sleep(Duration::from_millis(5));
        }
        let audio_start = AUDIO_START.as_nanos() as i64;
        assert_eq!(audio_priming, Some(audio_start));
        assert_eq!(first_playable_audio, Some(audio_start));
        // The source PTS round up to frames 2 and 26 on the 15 fps grid.
        for (index, (source_pts, frame)) in FIRST_VIDEO_PTS.into_iter().zip([2, 26]).enumerate() {
            let sample_time = nanos(source_pts, CLOCK);
            let fragment_time = nanos(frame, 15);
            assert_eq!(
                samples[index].unwrap() - audio_start,
                sample_time - audio_start
            );
            let info = fragments[index].as_ref().unwrap().info();
            assert_eq!(
                info.timing.presentation_ns - audio_start,
                fragment_time - audio_start
            );
            assert_eq!(info.timing.decode_ns, fragment_time);
        }
        for (generation, kind) in [
            (1, EventKind::Started),
            (1, EventKind::Lost(SourceFailure::TimestampReset)),
            (1, EventKind::Discontinuity(Gap::TimestampReset)),
            (2, EventKind::Recovered),
            (2, EventKind::Lost(SourceFailure::Timeout)),
            (2, EventKind::Discontinuity(Gap::SourceInterrupted)),
        ] {
            let matching: Vec<_> = events
                .iter()
                .filter(|event| event.source == Source::Camera && event.kind == kind)
                .map(|event| (event.generation, event.occurrences))
                .collect();
            assert_eq!(matching, [(generation, 1)], "{kind:?}: {events:?}");
        }
        session.stop().unwrap();
        assert!(scratch.upgrade().is_none());
        assert_eq!(session.status().scratch_used, 0);
        assert!(session.take_gray().is_none());
        assert!(session.take_unit().is_none());
        for unit in fragments.into_iter().flatten() {
            assert_eq!(
                unit.read_at(0, &mut [0]).unwrap_err().kind(),
                io::ErrorKind::BrokenPipe
            );
        }
    }

    #[test]
    fn v4l2_unanchored_watchdog_keeps_its_original_deadline() {
        let worker = fixture_worker();
        let mut attempt = Attempt::new(&worker, 1, 0);
        for metadata in [
            "[showinfo@reset @ 0x1234] config in time_base: 1/90000, frame_rate: 30/1",
            "[showinfo@reset @ 0x1234] color_range:unknown color_space:unknown",
            "[showinfo@reset @ 0x1234] side data: pts: NOPTS",
            "[showinfo@reset @ 0x1234] n: x pts: NOPTS",
        ] {
            assert_eq!(frame_pts(metadata), None);
        }
        assert_eq!(
            frame_pts("[showinfo@reset @ 0x1234] n:   0 pts:  NOPTS"),
            Some("NOPTS")
        );
        assert_eq!(
            frame_pts("[showinfo@reset @ 0x1234] n:   0 pts:      0"),
            Some("0")
        );
        assert!(attempt.ingress.is_none());
        assert_eq!(attempt.check_deadline(), Ok(()));
        attempt.deadline = Instant::now() - Duration::from_secs(1);
        assert_eq!(attempt.check_deadline(), Err(SourceFailure::Timeout));
    }

    #[test]
    fn manual_loans_use_backing_separate_from_recorder_scratch() {
        use super::{File, MediaLease, Scratch, Source};
        use std::{os::unix::fs::MetadataExt, sync::Arc};

        let settings = Settings::parse(
            &include_str!("../config.example.toml")
                .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                .replace("delivery_routes = []", "delivery_routes = [2001]"),
        )
        .unwrap();
        let session = CaptureSession::stalled_read_fixture(&settings, || {});
        drop(session.take_unit());
        // Model the mount's byte ceiling with a one-page capture allowance
        // and use the real two descriptor paths for the data.
        let mut scratch = Scratch::new(None, 0).unwrap();
        scratch.limit = scratch.page;
        let root = File::open(env!("CARGO_MANIFEST_DIR")).unwrap();
        let mounted_device = root.metadata().unwrap().dev();
        scratch.root = Some(root);
        let scratch = Arc::new(scratch);
        let info = MediaLease::empty_fixture().info();
        let publish = |manual| {
            let mut draft = scratch.draft_for(scratch.page, manual).unwrap();
            draft.append(&[42]).unwrap();
            session
                .shared
                .publish(Source::Microphone, info.timing, info.codec, draft);
            session.take_unit().unwrap()
        };
        let recorder = publish(true);
        let loan = recorder.lend().unwrap().unwrap();
        assert_ne!(loan.file.metadata().unwrap().dev(), mounted_device);
        assert_eq!(scratch.used.load(Ordering::Acquire), scratch.page);
        drop(recorder);

        for _ in 0..4 {
            let recorder = publish(false);
            assert!(recorder.lend().unwrap().is_none());
            assert_eq!(recorder.read_at(0, &mut [0]).unwrap(), 1);
            assert_eq!(scratch.used.load(Ordering::Acquire), scratch.page);
        }
        assert_eq!(loan.read_at(0, &mut [0]).unwrap(), 1);
        assert_eq!(scratch.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn vaapi_diagnostics_distinguish_hardware_and_source_failures() {
        for line in [
            "Invalid device specification \"vaapi=capture:/dev/dri/renderD128\": unknown device type",
            "Unknown encoder 'h264_vaapi'",
            "[vost#0:0 @ 0x1234] Unknown encoder 'h264_vaapi'",
            "[hwupload@capture @ 0x1234] Query format failed for 'hwupload@capture': Invalid argument",
            "[hwupload @ 0x1234] A hardware device reference is required to upload frames to.",
        ] {
            assert_eq!(
                vaapi_failure(line),
                Some(SourceFailure::EncoderUnavailable),
                "{line}"
            );
        }

        assert_eq!(
            vaapi_failure("[hwupload@capture @ 0x1234] Failed to upload frame: -5"),
            Some(SourceFailure::EncoderFailed)
        );
        for line in [
            "Invalid device specification \"other=capture:\": unknown device type",
            "[vost#0:0 @ 0x1234] Unknown encoder 'libx264'",
            "[video4linux2,v4l2 @ 0x1234] ioctl(VIDIOC_DQBUF): Input/output error",
            "Error reinitializing filters!",
            "[scale @ 0x1234] Query format failed: Invalid argument",
        ] {
            assert_eq!(vaapi_failure(line), None, "{line}");
        }
    }

    #[test]
    fn vaapi_decode_diagnostics_require_specific_h264_setup_rejection() {
        let path = Some(VideoPath::VaapiDecodeEncode);
        for line in [
            DECODE_REJECTION,
            "No device available for decoder: device type vaapi needed for codec h264.",
            "[vist#0:0/h264 @ 0x1234] No device available for decoder: device type vaapi needed for codec h264.",
        ] {
            assert_eq!(
                terminal_diagnostic(line, path, None),
                Some(AttemptFailure::DecodeRejected)
            );
            assert_eq!(
                terminal_diagnostic(line, Some(VideoPath::VaapiEncode), None),
                None
            );
            assert_eq!(
                terminal_diagnostic(line, Some(VideoPath::Software), None),
                None
            );
        }
        for line in [
            "[h264 @ 0x1234] hardware accelerator failed to decode picture",
            "[h264 @ 0x1234] error while decoding MB 42 21, bytestream -5",
            "[mjpeg @ 0x1234] Failed setup for format vaapi: hwaccel initialisation returned error.",
            "[h264 @ 0x1234] Failed setup for format cuda: hwaccel initialisation returned error.",
            "Error while decoding stream #0:0: Invalid data found when processing input",
            "No device available for decoder: device type vaapi needed for codec mjpeg.",
            "Error reinitializing filters!",
        ] {
            assert_eq!(terminal_diagnostic(line, path, None), None, "{line}");
        }
        assert_eq!(
            terminal_diagnostic("Unknown encoder 'h264_vaapi'", path, None),
            Some(SourceFailure::EncoderUnavailable.into())
        );
        assert_eq!(
            terminal_diagnostic(
                DECODE_REJECTION,
                path,
                Some(SourceFailure::Unavailable.into())
            ),
            Some(SourceFailure::Unavailable.into())
        );
    }
}
