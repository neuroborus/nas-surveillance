use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::process::CommandExt,
    },
    process::Stdio,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, RecvTimeoutError},
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    camera::{Codec, LentUnit, ReapedChild, VideoEncoder, set_nonblocking},
    encoding,
};

use super::{Loan, ManualAudio, ManualError, ManualKind, POLL};
use crate::service::workers::Port;

pub(super) const CLIP_SECONDS: u32 = 5;
pub(super) const BUILD_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_STAGING_BYTES: u64 = 64 * 1024 * 1024;
const MAX_OUTPUT_BYTES: u64 = 32 * 1024 * 1024;
const AUDIO_GRACE: Duration = Duration::from_millis(300);
const NS: i64 = 1_000_000_000;
const CLIP_NS: i64 = CLIP_SECONDS as i64 * NS;
const AUDIO_GRACE_NS: i64 = AUDIO_GRACE.as_nanos() as i64;

// The builder works on private staged media. Capture leases and the camera
// owner can be released independently of encoding.
pub(in crate::service) trait MediaBuilder: Send {
    fn build(
        &mut self,
        window: Window,
        output: &mut dyn Write,
        cancelled: &AtomicBool,
    ) -> io::Result<()>;
}

pub(in crate::service) struct Ffmpeg {
    pub(in crate::service) bitrate_kbps: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Fence {
    pub(super) request: u64,
    pub(super) session: Option<crate::orchestrator::SessionId>,
    pub(super) generation: u64,
}

pub(super) struct Build {
    pub(super) fence: Fence,
    pub(super) kind: ManualKind,
    pub(super) requested_ns: i64,
    pub(super) audio: bool,
    pub(super) deadline: Instant,
    pub(super) limits: Limits,
    pub(super) cancelled: Arc<AtomicBool>,
    pub(super) units: Receiver<Loan>,
}

#[derive(Clone, Copy)]
pub(super) struct Limits {
    staging: u64,
    output: u64,
}

impl Limits {
    pub(super) fn new(scratch: u64, delivery: u64) -> Self {
        Self {
            staging: scratch.min(MAX_STAGING_BYTES),
            output: scratch.min(delivery).min(MAX_OUTPUT_BYTES),
        }
    }
}

pub(super) enum Report {
    Collected(Fence, Instant),
    Built(Fence, Instant, Result<Prepared, ManualError>),
}

pub(super) struct Prepared {
    pub(super) file: File,
    pub(super) bytes: u64,
    pub(super) audio: ManualAudio,
}

pub(super) fn worker(port: Port<Build, Report>, mut builder: impl MediaBuilder) {
    while let Ok(build) = port.commands.recv() {
        let window = collect(&build);
        let Build {
            fence,
            limits,
            cancelled,
            units,
            ..
        } = build;
        drop(units);
        let result = window.and_then(|(window, collected_at)| {
            if port
                .reports
                .send(Report::Collected(fence, collected_at))
                .is_err()
                || cancelled.load(Ordering::Acquire)
            {
                return Err(ManualError::Cancelled);
            }
            let audio = window.audio_state;
            let file = temporary_file().map_err(|_| ManualError::BuildFailed)?;
            let mut output = BoundedOutput {
                file,
                bytes: 0,
                limit: limits.output,
                deadline: collected_at + BUILD_TIMEOUT,
            };
            builder
                .build(window, &mut output, &cancelled)
                .map_err(|error| match error.kind() {
                    io::ErrorKind::FileTooLarge => ManualError::Capacity,
                    io::ErrorKind::TimedOut => ManualError::TimedOut,
                    _ => ManualError::BuildFailed,
                })?;
            if output.bytes == 0 {
                return Err(ManualError::BuildFailed);
            }
            Ok(Prepared {
                file: output.file,
                bytes: output.bytes,
                audio,
            })
        });
        if port
            .reports
            .send(Report::Built(fence, Instant::now(), result))
            .is_err()
        {
            break;
        }
    }
}

pub(in crate::service) struct Window {
    video: File,
    audio: Option<AudioWindow>,
    audio_state: ManualAudio,
    pub(in crate::service) first_frame: u32,
    pub(in crate::service) frames: u32,
    fps: u32,
    kind: ManualKind,
}

struct AudioWindow {
    file: File,
    trim_samples: i64,
    delay_samples: i64,
    samples: u32,
}

struct Stage {
    file: File,
    bytes: u64,
    budget: u64,
}

impl Stage {
    fn new(budget: u64) -> Result<Self, ManualError> {
        Ok(Self {
            file: temporary_file().map_err(|_| ManualError::BuildFailed)?,
            bytes: 0,
            budget,
        })
    }

    fn append(&mut self, unit: &LentUnit, cancelled: &AtomicBool) -> Result<(), ManualError> {
        let length = unit.info.bytes;
        if length > self.budget - self.bytes {
            return Err(ManualError::Capacity);
        }
        let mut buffer = [0; 16 * 1024];
        let mut offset = 0;
        while offset < length {
            if cancelled.load(Ordering::Acquire) {
                return Err(ManualError::Cancelled);
            }
            let count = unit
                .read_at(offset, &mut buffer)
                .map_err(|_| ManualError::SourceLost)?;
            if count == 0 || count as u64 > length - offset {
                return Err(ManualError::BuildFailed);
            }
            self.file
                .write_all(&buffer[..count])
                .map_err(|_| ManualError::BuildFailed)?;
            offset += count as u64;
        }
        self.bytes += length;
        Ok(())
    }
}

struct Video {
    stage: Stage,
    start: i64,
    fps: u32,
    frames: u32,
    first_frame: u32,
    needed: u32,
}

impl Video {
    fn end(&self) -> i64 {
        self.start + i64::from(self.frames) * NS / i64::from(self.fps)
    }

    fn clip_start(&self) -> i64 {
        self.start + i64::from(self.first_frame) * NS / i64::from(self.fps)
    }

    fn ready(&self) -> bool {
        self.frames >= self.first_frame + self.needed
    }
}

struct Audio {
    stage: Stage,
    start: i64,
    end: i64,
    rate: u32,
    generation: u64,
}

impl Audio {
    fn covers(&self, start: i64, tail_tolerance: i64) -> bool {
        self.start <= start + AUDIO_GRACE_NS && self.end >= start + CLIP_NS - tail_tolerance
    }
}

fn collect(build: &Build) -> Result<(Window, Instant), ManualError> {
    let Build {
        fence,
        kind,
        requested_ns,
        audio,
        deadline,
        limits,
        cancelled,
        units,
    } = build;
    let (kind, requested_ns, deadline) = (*kind, *requested_ns, *deadline);
    let mut video: Option<Video> = None;
    let mut audio_usable = *audio;
    let mut audio: Option<Audio> = None;
    let mut completed: Option<Audio> = None;
    let mut audio_until = None;
    let collected_at = loop {
        if cancelled.load(Ordering::Acquire) {
            return Err(ManualError::Cancelled);
        }
        let now = Instant::now();
        if let Some(video) = &video
            && video.ready()
        {
            let ready_at = *audio_until.get_or_insert(now + AUDIO_GRACE);
            if !audio_usable
                || completed.is_some()
                || audio
                    .as_ref()
                    .is_some_and(|audio| audio.covers(video.clip_start(), 0))
                || now >= ready_at.min(deadline)
            {
                // Video was staged on time. Waiting for optional audio
                // closes the window at its cutoff even if this poll is late.
                break now.min(ready_at.min(deadline));
            }
        }
        if now >= deadline {
            return Err(ManualError::TimedOut);
        }
        let cutoff = audio_until.map_or(deadline, |at| at.min(deadline));
        let unit = match units.recv_timeout(POLL.min(cutoff - now)) {
            Ok(unit) => unit,
            Err(RecvTimeoutError::Timeout) => continue,
            Err(RecvTimeoutError::Disconnected) => return Err(ManualError::Cancelled),
        };
        if Instant::now() >= cutoff {
            continue;
        }
        let unit = unit.unit.as_ref().unwrap();
        let info = unit.info;
        let start = info.timing.presentation_ns;
        let end = start + info.timing.playable_duration.as_nanos() as i64;
        match info.codec {
            Codec::H264 { format, frames, .. } if info.timing.generation == fence.generation => {
                let fps = format.frames_per_second;
                if video.is_none() {
                    let first_frame =
                        ((requested_ns - start).max(0) * i64::from(fps) + NS - 1) / NS;
                    if first_frame >= i64::from(frames) {
                        continue;
                    }
                    let clip_start = start + first_frame * NS / i64::from(fps);
                    completed = completed.filter(|audio| audio.covers(clip_start, 0));
                    if audio.as_ref().is_some_and(|audio| audio.end <= clip_start)
                        || completed.is_some()
                    {
                        audio = None;
                    }
                    video = Some(Video {
                        stage: Stage::new(limits.staging)?,
                        fps,
                        start,
                        frames: 0,
                        first_frame: first_frame as u32,
                        needed: match kind {
                            ManualKind::Snapshot => 1,
                            ManualKind::Clip => fps * CLIP_SECONDS,
                        },
                    });
                }
                let video = video.as_mut().unwrap();
                if !video.ready() {
                    if fps != video.fps || (video.end() - start).abs() > 2 {
                        return Err(ManualError::SourceLost);
                    }
                    video.stage.budget = limits.staging
                        - audio
                            .as_ref()
                            .or(completed.as_ref())
                            .map_or(0, |audio| audio.stage.bytes);
                    video.stage.append(unit, cancelled)?;
                    if Instant::now() > deadline {
                        return Err(ManualError::TimedOut);
                    }
                    video.frames += frames;
                }
            }
            Codec::AacLc {
                format,
                priming: 0,
                padding: 0,
                ..
            } if audio_usable && end > requested_ns => {
                let clip_start = video.as_ref().map(Video::clip_start);
                if clip_start.is_some_and(|clip_start| {
                    completed.is_some()
                        || audio
                            .as_ref()
                            .is_some_and(|track| track.covers(clip_start, 0))
                }) {
                    continue;
                }
                let continues = audio.as_ref().is_some_and(|track| {
                    (track.end - start).abs() <= 2
                        && track.rate == format.sample_rate_hz
                        && track.generation == info.timing.generation
                });
                if !continues {
                    if clip_start.is_some_and(|clip_start| start > clip_start + AUDIO_GRACE_NS) {
                        audio_usable = false;
                        continue;
                    }
                    // Until video selects the window, retain a continuous run
                    // long enough to cover it while staging the newer run.
                    if let Some(prior) = audio.take()
                        && clip_start.is_none()
                        && prior.end - prior.start >= CLIP_NS - AUDIO_GRACE_NS
                    {
                        completed = Some(prior);
                    }
                }
                if audio.is_none() {
                    audio = Some(Audio {
                        stage: Stage::new(limits.staging)?,
                        start,
                        end: start,
                        rate: format.sample_rate_hz,
                        generation: info.timing.generation,
                    });
                }
                let track = audio.as_mut().unwrap();
                track.stage.budget = limits.staging
                    - video.as_ref().map_or(0, |video| video.stage.bytes)
                    - completed.as_ref().map_or(0, |audio| audio.stage.bytes);
                match track.stage.append(unit, cancelled) {
                    Ok(()) => track.end = end,
                    Err(ManualError::Capacity) => {
                        audio_usable = false;
                        audio = None;
                    }
                    Err(error) => return Err(error),
                }
            }
            _ => {}
        }
    };
    let video = video.expect("collection requires video");
    let tail_tolerance = if audio_usable { AUDIO_GRACE_NS } else { 0 };
    let audio = completed
        .or_else(|| audio.filter(|audio| audio.covers(video.clip_start(), tail_tolerance)))
        .map(|audio| {
            let offset = (video.clip_start() - audio.start) * i64::from(audio.rate) / NS;
            AudioWindow {
                file: audio.stage.file,
                trim_samples: offset.max(0),
                delay_samples: (-offset).max(0),
                samples: audio.rate * CLIP_SECONDS,
            }
        });
    let audio_state = match (kind, audio.is_some()) {
        (ManualKind::Snapshot, _) => ManualAudio::NotRequested,
        (ManualKind::Clip, true) => ManualAudio::Synchronized,
        (ManualKind::Clip, false) => ManualAudio::Degraded,
    };
    Ok((
        Window {
            video: video.stage.file,
            audio,
            audio_state,
            first_frame: video.first_frame,
            frames: video.needed,
            fps: video.fps,
            kind,
        },
        collected_at,
    ))
}

fn temporary_file() -> io::Result<File> {
    // SAFETY: the name is NUL-terminated. Success returns a new descriptor.
    let fd = unsafe { libc::memfd_create(c"surveillance-manual".as_ptr(), libc::MFD_CLOEXEC) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the new descriptor has no other owner.
    let file = unsafe { File::from_raw_fd(fd) };
    // SAFETY: fchmod borrows the live, newly created descriptor.
    if unsafe { libc::fchmod(file.as_raw_fd(), 0o600) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(file)
}

struct BoundedOutput {
    file: File,
    bytes: u64,
    limit: u64,
    deadline: Instant,
}

impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if Instant::now() >= self.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if bytes.len() as u64 > self.limit - self.bytes {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let count = self.file.write(bytes)?;
        self.bytes += count as u64;
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl MediaBuilder for Ffmpeg {
    fn build(
        &mut self,
        window: Window,
        output: &mut dyn Write,
        cancelled: &AtomicBool,
    ) -> io::Result<()> {
        let deadline = Instant::now() + BUILD_TIMEOUT;
        let mut command = encoding::ffmpeg();
        let video = window.video.as_raw_fd();
        let audio_fd = window.audio.as_ref().map(|audio| audio.file.as_raw_fd());
        // SAFETY: both descriptors stay live until spawn and fcntl is safe
        // between fork and exec. Only the child inherits the staged inputs.
        unsafe {
            command.pre_exec(move || {
                for fd in [Some(video), audio_fd].into_iter().flatten() {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        command.args([
            "-threads",
            "2",
            "-f",
            "mpegts",
            "-i",
            &format!("/proc/self/fd/{video}"),
        ]);
        if let Some(fd) = audio_fd {
            command.args(["-f", "aac", "-i", &format!("/proc/self/fd/{fd}")]);
        }
        let first = window.first_frame;
        let last = first + window.frames;
        command.args([
            "-map",
            "0:v:0",
            "-vf",
            &format!(
                "trim=start_frame={first}:end_frame={last},setpts=N/({}*TB)",
                window.fps
            ),
        ]);
        match window.kind {
            ManualKind::Snapshot => {
                command.args([
                    "-an",
                    "-frames:v",
                    "1",
                    "-threads:v",
                    "1",
                    "-c:v",
                    "mjpeg",
                    "-f",
                    "image2pipe",
                ]);
            }
            ManualKind::Clip => {
                encoding::video_encoder(
                    &mut command,
                    VideoEncoder::Software,
                    self.bitrate_kbps,
                    window.fps,
                    false,
                );
                if let Some(audio) = &window.audio {
                    command.args([
                        "-map", "1:a:0", "-af",
                        &format!(
                            "atrim=start_sample={},asetpts=N/SR/TB,adelay={}S,apad,atrim=end_sample={}",
                            audio.trim_samples, audio.delay_samples, audio.samples,
                        ),
                        "-c:a", "aac",
                    ]);
                }
                command.args([
                    "-movflags",
                    "frag_keyframe+delay_moov+default_base_moof",
                    "-f",
                    "mp4",
                ]);
            }
        }
        let mut child = ReapedChild(
            command
                .arg("pipe:1")
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()?,
        );
        let mut stream = child.0.stdout.take().expect("piped output");
        set_nonblocking(&stream)?;
        let mut buffer = [0; 16 * 1024];
        loop {
            if cancelled.load(Ordering::Acquire) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            if Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            match stream.read(&mut buffer) {
                Ok(0) => {
                    if let Some(status) = child.0.try_wait()? {
                        return if status.success() {
                            Ok(())
                        } else {
                            Err(io::ErrorKind::InvalidData.into())
                        };
                    }
                    thread::sleep(POLL);
                }
                Ok(count) => output.write_all(&buffer[..count])?,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => thread::sleep(POLL),
                Err(error) => return Err(error),
            }
        }
    }
}
