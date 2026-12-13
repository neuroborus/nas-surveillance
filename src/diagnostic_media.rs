//! Bounded verification of exported synthetic diagnostic media.

use std::{
    fmt,
    fs::File,
    os::fd::AsRawFd,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use serde::Deserialize;

use crate::{
    camera::{ReapedChild, set_nonblocking},
    encoding::optional_read,
};

const SECOND: i64 = 1_000_000_000;
const MAX_SECONDS: i64 = 60;
const FPS: i64 = 15;
const SAMPLE_RATE: usize = 16_000;
const AUDIO_BLOCK_SAMPLES: usize = SAMPLE_RATE / 100;
const TOLERANCE: i64 = 140_000_000;
pub(crate) const MARKER_TOLERANCE: Duration = Duration::from_nanos(TOLERANCE as u64);
const MAX_SPREAD: i64 = 100_000_000;
const MAX_VIDEO_FRAMES: usize = (MAX_SECONDS * FPS) as usize;
const MAX_AUDIO_SAMPLES: usize = MAX_SECONDS as usize * SAMPLE_RATE;
const MAX_PROBE_BYTES: usize = 1024 * 1024;
const POLL: Duration = Duration::from_millis(5);

/// A verified pair of marker onsets, measured from the first decoded video frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Marker {
    pub flash: Duration,
    pub tone: Duration,
}

/// The tool operation in which verification failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Probe,
    Video,
    Audio,
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Probe => "frame probe",
            Self::Video => "video decode",
            Self::Audio => "audio decode",
        })
    }
}

/// A redacted failure from the diagnostic media boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerifyError {
    Input,
    Cancelled,
    TimedOut,
    ToolUnavailable(Phase),
    ToolIo(Phase),
    ToolFailed(Phase),
    OutputLimit(Phase),
    Tracks,
    Timeline,
    DecodedCount(Phase),
    Schedule,
    Alignment,
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input => f.write_str("diagnostic media requires a readable regular file"),
            Self::Cancelled => f.write_str("diagnostic media verification cancelled"),
            Self::TimedOut => f.write_str("diagnostic media verification deadline reached"),
            Self::ToolUnavailable(phase) => write!(f, "diagnostic {phase} tool unavailable"),
            Self::ToolIo(phase) => write!(f, "diagnostic {phase} I/O failed"),
            Self::ToolFailed(phase) => write!(f, "diagnostic {phase} failed"),
            Self::OutputLimit(phase) => write!(f, "diagnostic {phase} output exceeded its bound"),
            Self::Tracks => f.write_str("diagnostic media requires H.264 and mono 16 kHz AAC"),
            Self::Timeline => f.write_str("diagnostic media has an invalid presentation timeline"),
            Self::DecodedCount(phase) => write!(f, "diagnostic {phase} count differs from probe"),
            Self::Schedule => f.write_str("diagnostic flashes differ from the expected schedule"),
            Self::Alignment => f.write_str("diagnostic flash and tone alignment failed"),
        }
    }
}

impl std::error::Error for VerifyError {}

#[cfg(test)]
fn verify(
    file: File,
    expected: &[Duration],
    deadline: Instant,
    cancelled: impl Fn() -> bool,
) -> Result<Vec<Marker>, VerifyError> {
    verify_media(file, expected, Policy::PeriodicFixture, deadline, cancelled)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Policy<'a> {
    Archive(&'a crate::diagnostics::Crop),
    Preview(&'a crate::diagnostics::Crop),
    #[cfg(test)]
    PeriodicFixture,
}

/// Verify each source-scheduled interior flash and its distinct tone rise.
/// The onsets are relative to the first video frame. Each tool opens its
/// own cursor on the held file, bounded by the common deadline.
pub(crate) fn verify_export(
    file: File,
    expected: &[Duration],
    crop: &crate::diagnostics::Crop,
    preview: bool,
    deadline: Instant,
    cancelled: impl Fn() -> bool,
) -> Result<Vec<Marker>, VerifyError> {
    let policy = if preview {
        Policy::Preview(crop)
    } else {
        Policy::Archive(crop)
    };
    verify_media(file, expected, policy, deadline, cancelled)
}

fn verify_media(
    file: File,
    expected: &[Duration],
    policy: Policy<'_>,
    deadline: Instant,
    cancelled: impl Fn() -> bool,
) -> Result<Vec<Marker>, VerifyError> {
    let control = Control {
        deadline,
        cancelled: &cancelled,
    };
    control.check()?;
    if !file.metadata().map_err(|_| VerifyError::Input)?.is_file() {
        return Err(VerifyError::Input);
    }
    let expected = expected_schedule(expected)?;
    let timeline = probe(&file, &control)?;
    match policy {
        Policy::Preview(crop) => timeline.verify_crop(crop, true)?,
        Policy::Archive(crop) => timeline.verify_crop(crop, false)?,
        #[cfg(test)]
        Policy::PeriodicFixture => {}
    }
    let gray = decode(&file, &control, Phase::Video, timeline.video.len())?;
    let pcm = decode(&file, &control, Phase::Audio, timeline.samples * 2)?;
    let flashes = rises(
        timeline
            .video
            .iter()
            .copied()
            .zip(gray.into_iter().map(|pixel| pixel > 180)),
    );
    let tones = timeline.tones(&pcm);
    #[cfg(test)]
    let periodic = policy == Policy::PeriodicFixture;
    #[cfg(not(test))]
    let periodic = false;
    let result = timeline.verify_markers(&expected, &flashes, &tones, periodic);
    control.check()?;
    result
}

struct Control<'a> {
    deadline: Instant,
    cancelled: &'a dyn Fn() -> bool,
}

impl Control<'_> {
    fn check(&self) -> Result<(), VerifyError> {
        if (self.cancelled)() {
            Err(VerifyError::Cancelled)
        } else if Instant::now() >= self.deadline {
            Err(VerifyError::TimedOut)
        } else {
            Ok(())
        }
    }
}

fn media_command(program: &str, file: &File) -> Result<Command, VerifyError> {
    // Reopen the held Linux descriptor to give each child a seekable cursor.
    let input = File::open(format!("/proc/self/fd/{}", file.as_raw_fd()))
        .map_err(|_| VerifyError::Input)?;
    let mut command = Command::new(program);
    command.env_clear().env("LC_ALL", "C");
    command.stdin(input).args([
        "-hide_banner",
        "-v",
        "error",
        "-max_alloc",
        "134217728",
        "-max_streams",
        "2",
        "-max_pixels",
        "8294400",
        "-f",
        "mov",
        "-protocol_whitelist",
        "fd",
        "-codec_whitelist",
        "h264,aac",
        "-fd",
        "0",
        "-enable_drefs",
        "0",
        "-use_absolute_path",
        "0",
        "-err_detect",
        "explode",
        "-threads",
        "2",
    ]);
    Ok(command)
}

fn run_tool(
    mut command: Command,
    phase: Phase,
    bound: usize,
    control: &Control<'_>,
) -> Result<Vec<u8>, VerifyError> {
    control.check()?;
    let child = ReapedChild(
        command
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| {
                if error.kind() == std::io::ErrorKind::NotFound {
                    VerifyError::ToolUnavailable(phase)
                } else {
                    VerifyError::ToolIo(phase)
                }
            })?,
    );
    collect(child, phase, bound, control)
}

fn collect(
    mut child: ReapedChild,
    phase: Phase,
    bound: usize,
    control: &Control<'_>,
) -> Result<Vec<u8>, VerifyError> {
    let io_error = |_| VerifyError::ToolIo(phase);
    let mut stdout = child.0.stdout.take().ok_or(VerifyError::ToolIo(phase))?;
    let mut stderr = child.0.stderr.take().ok_or(VerifyError::ToolIo(phase))?;
    set_nonblocking(&stdout).map_err(io_error)?;
    set_nonblocking(&stderr).map_err(io_error)?;
    let mut output = Vec::new();
    let mut chunk = [0; 8192];
    let mut output_closed = false;
    let mut error_closed = false;
    loop {
        control.check()?;
        if !error_closed {
            match optional_read(&mut stderr, &mut chunk).map_err(io_error)? {
                Some(0) => error_closed = true,
                Some(_) => return Err(VerifyError::ToolFailed(phase)),
                None => {}
            }
        }
        if !output_closed {
            match optional_read(&mut stdout, &mut chunk).map_err(io_error)? {
                Some(0) => output_closed = true,
                Some(count) => {
                    if count > bound - output.len() {
                        return Err(VerifyError::OutputLimit(phase));
                    }
                    output.extend_from_slice(&chunk[..count]);
                    continue;
                }
                None => {}
            }
        }
        if output_closed
            && error_closed
            && let Some(status) = child.0.try_wait().map_err(io_error)?
        {
            control.check()?;
            return if status.success() {
                Ok(output)
            } else {
                Err(VerifyError::ToolFailed(phase))
            };
        }
        thread::sleep(POLL.min(control.deadline.saturating_duration_since(Instant::now())));
    }
}

#[derive(Deserialize)]
struct Probe {
    streams: Vec<Stream>,
    frames: Vec<Frame>,
}

#[derive(Deserialize)]
struct Stream {
    index: u32,
    codec_type: String,
    codec_name: String,
    time_base: String,
    duration_ts: Option<i64>,
    sample_rate: Option<String>,
    channels: Option<u32>,
    disposition: Disposition,
}

#[derive(Deserialize)]
struct Disposition {
    attached_pic: u8,
}

#[derive(Deserialize)]
struct Frame {
    stream_index: u32,
    pts: Option<i64>,
    nb_samples: Option<usize>,
    channels: Option<u32>,
}

#[derive(Clone, Copy)]
struct TimeBase {
    numerator: i128,
    denominator: i128,
}

impl TimeBase {
    fn of(stream: &Stream) -> Result<Self, VerifyError> {
        let (num, den) = stream
            .time_base
            .split_once('/')
            .ok_or(VerifyError::Timeline)?;
        let parse = |value: &str| {
            value
                .parse::<u32>()
                .ok()
                .filter(|value| *value > 0)
                .map(i128::from)
                .ok_or(VerifyError::Timeline)
        };
        let base = Self {
            numerator: parse(num)?,
            denominator: parse(den)?,
        };
        let duration = base.nanos(stream.duration_ts.ok_or(VerifyError::Timeline)?)?;
        if !(1..=MAX_SECONDS * SECOND).contains(&duration) {
            return Err(VerifyError::Timeline);
        }
        Ok(base)
    }

    fn nanos(self, ticks: i64) -> Result<i64, VerifyError> {
        let value = i128::from(ticks) * self.numerator * i128::from(SECOND);
        i64::try_from(value / self.denominator).map_err(|_| VerifyError::Timeline)
    }

    fn video_interval(self, ticks: i128, frames: usize) -> bool {
        let scaled_tick = self.numerator * i128::from(FPS);
        // Two quantized timestamps may differ from their ideal interval
        // by up to one tick. Exact one-tick errors indicate a dropped or
        // repeated tick when the frame period is an integral tick count.
        (ticks * scaled_tick - frames as i128 * self.denominator).abs() < scaled_tick
    }

    fn audio_interval(self, ticks: i128, samples: usize) -> bool {
        let scaled_tick = self.numerator * SAMPLE_RATE as i128;
        let span = samples as i128 * self.denominator;
        // A contiguous frame can start at the tick below its exact boundary.
        // Even with a coarse clock, its first block must follow the last block.
        let last_block = ((samples - 1) / AUDIO_BLOCK_SAMPLES * AUDIO_BLOCK_SAMPLES) as i128;
        ticks >= span / scaled_tick && ticks * scaled_tick > last_block * self.denominator
    }
}

struct Timeline {
    video: Vec<i64>,
    video_duration: i64,
    audio_duration: i64,
    audio: Vec<(i64, usize)>,
    samples: usize,
    flash_advance: i64,
    flash_delay: i64,
}

fn probe(file: &File, control: &Control<'_>) -> Result<Timeline, VerifyError> {
    let mut command = media_command("ffprobe", file)?;
    command.args([
        "-show_frames",
        "-show_streams",
        "-show_entries",
        "stream=index,codec_type,codec_name,time_base,duration_ts,sample_rate,channels:stream_disposition=attached_pic:frame=stream_index,pts,nb_samples,channels",
        "-of",
        "json=compact=1",
        "fd:",
    ]);
    let output = run_tool(command, Phase::Probe, MAX_PROBE_BYTES, control)?;
    let timeline = serde_json::from_slice(&output)
        .map_err(|_| VerifyError::ToolFailed(Phase::Probe))
        .and_then(Timeline::from_probe);
    control.check()?;
    timeline
}

fn decode(
    file: &File,
    control: &Control<'_>,
    phase: Phase,
    expected_bytes: usize,
) -> Result<Vec<u8>, VerifyError> {
    let mut command = media_command("ffmpeg", file)?;
    command.args(["-nostdin", "-xerror", "-filter_threads", "1", "-i", "fd:"]);
    match phase {
        Phase::Video => command.args([
            "-map",
            "0:v:0",
            "-vf",
            "format=gray,crop=1:1:0:0",
            "-fps_mode",
            "passthrough",
            "-threads:v",
            "1",
            "-c:v",
            "rawvideo",
            "-f",
            "rawvideo",
        ]),
        Phase::Audio => command.args([
            "-noauto_conversion_filters",
            "-map",
            "0:a:0",
            // Constrain the decoder's native format before converting only
            // the sample representation. No automatic resampling or mixing.
            "-af",
            "aformat=sample_rates=16000:channel_layouts=mono,aresample=osf=s16",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
        ]),
        Phase::Probe => unreachable!(),
    };
    command.arg("pipe:1");
    let pcm_or_gray = run_tool(command, phase, expected_bytes, control)?;
    if pcm_or_gray.len() != expected_bytes {
        return Err(VerifyError::DecodedCount(phase));
    }
    Ok(pcm_or_gray)
}

impl Timeline {
    fn from_probe(probe: Probe) -> Result<Self, VerifyError> {
        let [first, second] = probe.streams.as_slice() else {
            return Err(VerifyError::Tracks);
        };
        let (video, audio) = if first.codec_type == "video" {
            (first, second)
        } else {
            (second, first)
        };
        if video.codec_type != "video"
            || video.codec_name != "h264"
            || video.disposition.attached_pic != 0
            || audio.codec_type != "audio"
            || audio.codec_name != "aac"
            || audio.sample_rate.as_deref() != Some("16000")
            || audio.channels != Some(1)
            || video.index == audio.index
        {
            return Err(VerifyError::Tracks);
        }
        let video_base = TimeBase::of(video)?;
        let audio_base = TimeBase::of(audio)?;
        if video_base.numerator * i128::from(FPS) > video_base.denominator {
            return Err(VerifyError::Timeline);
        }
        // Round one frame period up to the next representable tick.
        let scaled_tick = video_base.numerator * i128::from(FPS);
        let frame_ticks = (video_base.denominator as u128).div_ceil(scaled_tick as u128);
        let flash_delay = video_base.nanos(frame_ticks as i64)? + 1;
        let mut timeline = Self {
            video: Vec::new(),
            video_duration: video_base.nanos(video.duration_ts.ok_or(VerifyError::Timeline)?)?,
            audio_duration: audio_base.nanos(audio.duration_ts.ok_or(VerifyError::Timeline)?)?,
            audio: Vec::new(),
            samples: 0,
            // A decoded frame and its video origin can round to different ticks.
            flash_advance: video_base.nanos(1)? + 1,
            flash_delay,
        };
        let mut raw_video = None;
        let mut previous_audio = None;
        for frame in probe.frames {
            let pts = frame.pts.ok_or(VerifyError::Timeline)?;
            if frame.stream_index == video.index {
                let stamp = video_base.nanos(pts)?;
                let (first, previous) = raw_video.get_or_insert((pts, pts));
                let count = timeline.video.len();
                if count >= MAX_VIDEO_FRAMES
                    || (count > 0
                        && (!video_base
                            .video_interval(i128::from(pts) - i128::from(*first), count)
                            || !video_base
                                .video_interval(i128::from(pts) - i128::from(*previous), 1)))
                {
                    return Err(VerifyError::Timeline);
                }
                timeline.video.push(stamp);
                *previous = pts;
            } else if frame.stream_index == audio.index {
                let count = frame
                    .nb_samples
                    .filter(|count| (1..=MAX_AUDIO_SAMPLES - timeline.samples).contains(count))
                    .ok_or(VerifyError::Timeline)?;
                let stamp = audio_base.nanos(pts)?;
                if frame.channels != Some(1) {
                    return Err(VerifyError::Tracks);
                }
                if previous_audio.is_some_and(|(previous, samples)| {
                    !audio_base.audio_interval(i128::from(pts) - i128::from(previous), samples)
                }) {
                    return Err(VerifyError::Timeline);
                }
                previous_audio = Some((pts, count));
                timeline.audio.push((stamp, count));
                timeline.samples += count;
            } else {
                return Err(VerifyError::Tracks);
            }
        }
        if timeline.video.len() < 2 || timeline.audio.is_empty() {
            return Err(VerifyError::Timeline);
        }
        timeline.normalize()?;
        Ok(timeline)
    }

    fn verify_crop(
        &self,
        crop: &crate::diagnostics::Crop,
        preview: bool,
    ) -> Result<(), VerifyError> {
        let video_span = crop.video.end - crop.video.start;
        let audio_span = crop.audio.end - crop.audio.start;
        let sample = SECOND / SAMPLE_RATE as i64;
        // Archive frame cuts are on the source frame grid. The preview edit
        // shortens the final picture and rounds its endpoints to microseconds.
        let expected_frames = if preview {
            (video_span * FPS + SECOND - 1_000 * FPS) / SECOND
        } else {
            (video_span * FPS + SECOND / 2) / SECOND
        };
        let expected_samples = (audio_span + sample / 2) / sample;
        // AAC priming and the fractional lead frame are removed by the
        // preview edit. The preview's decoded audio clock starts at zero.
        let audio_start = crop.audio.start - crop.video.start;
        let first = self.audio[0].0;
        let mut next = first;
        for &(stamp, count) in &self.audio {
            if (stamp - next).abs() > 1 {
                return Err(VerifyError::Timeline);
            }
            next += count as i64 * sample;
        }
        // The archive mux rounds its two leading edits independently to
        // the video tick and audio sample clocks.
        let edit_rounding = sample + 12_000;
        if self.video.len() as i64 != expected_frames
            || (self.video_duration - video_span).abs() > 12_000
            || self.samples as i64 != expected_samples
            || (self.audio_duration - audio_span).abs() > sample
            || (first - audio_start).abs() > edit_rounding
            || (next - (crop.audio.end - crop.video.start)).abs() > edit_rounding
            || (preview
                && (self.video_duration - crate::config::PREVIEW_SECONDS as i64 * SECOND).abs()
                    > TOLERANCE)
        {
            return Err(VerifyError::Timeline);
        }
        Ok(())
    }

    fn normalize(&mut self) -> Result<(), VerifyError> {
        let origin = self.video[0];
        let relative = |stamp: &mut i64| {
            *stamp = stamp
                .checked_sub(origin)
                .filter(|relative| {
                    (-(MAX_SECONDS * SECOND)..=MAX_SECONDS * SECOND).contains(relative)
                })
                .ok_or(VerifyError::Timeline)?;
            Ok(())
        };
        for stamp in &mut self.video {
            relative(stamp)?;
        }
        for (stamp, _) in &mut self.audio {
            relative(stamp)?;
        }
        let &(last, samples) = self.audio.last().unwrap();
        let audio_end = last + samples as i64 * (SECOND / SAMPLE_RATE as i64);
        if audio_end - self.audio[0].0 > MAX_SECONDS * SECOND {
            return Err(VerifyError::Timeline);
        }
        Ok(())
    }

    fn tones(&self, pcm: &[u8]) -> Vec<i64> {
        let mut offset = 0;
        rises(self.audio.iter().flat_map(|&(stamp, count)| {
            let samples = &pcm[offset..offset + count * 2];
            offset += samples.len();
            // The HOST threshold is a peak above 3000 in a 10 ms block,
            // restarting the block at each decoded audio frame.
            samples
                .chunks(AUDIO_BLOCK_SAMPLES * 2)
                .enumerate()
                .map(move |(block, samples)| {
                    let (samples, _) = samples.as_chunks::<2>();
                    let active = samples
                        .iter()
                        .any(|&sample| i16::from_le_bytes(sample).unsigned_abs() > 3000);
                    (stamp + block as i64 * 10_000_000, active)
                })
        }))
    }
}

fn rises(points: impl IntoIterator<Item = (i64, bool)>) -> Vec<i64> {
    let mut previous = None;
    let mut onsets = Vec::new();
    for (stamp, active) in points {
        if active && previous == Some(false) {
            onsets.push(stamp);
        }
        previous = Some(active);
    }
    onsets
}

fn expected_schedule(expected: &[Duration]) -> Result<Vec<i64>, VerifyError> {
    if !(2..=MAX_SECONDS as usize).contains(&expected.len())
        || expected
            .iter()
            .any(|time| *time >= Duration::from_secs(MAX_SECONDS as u64))
        || expected.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(VerifyError::Schedule);
    }
    Ok(expected.iter().map(|time| time.as_nanos() as i64).collect())
}

impl Timeline {
    fn verify_markers(
        &self,
        expected: &[i64],
        flashes: &[i64],
        tones: &[i64],
        periodic: bool,
    ) -> Result<Vec<Marker>, VerifyError> {
        let start = self.audio[0].0.max(0) + TOLERANCE;
        let end = self
            .audio
            .last()
            .unwrap()
            .0
            .min(*self.video.last().unwrap())
            - TOLERANCE;
        let interior = |stamp: i64| (start..=end).contains(&stamp);

        let mut expectations = expected.iter().copied().peekable();
        let mut decoded = flashes
            .iter()
            .copied()
            .filter(|&stamp| interior(stamp))
            .peekable();
        let mut verified = Vec::new();
        let mut optional = Vec::new();
        // The schedule is relative to the first video frame and both tracks
        // have already been bounded to the diagnostic work window.
        for second in -MAX_SECONDS..=MAX_SECONDS {
            let nominal = expected[0] + second * SECOND;
            let earliest = nominal - self.flash_advance;
            let latest = nominal + self.flash_delay;
            if latest < start || earliest > end {
                continue;
            }
            let window = earliest..=latest;
            // The diagnostic supplies all interior source markers for the cut.
            // The finite stimulus may go quiet before recording closes.
            let scheduled = (expected[0] - TOLERANCE..=expected[expected.len() - 1] + TOLERANCE)
                .contains(&nominal);
            let required = (periodic || scheduled) && interior(earliest) && interior(latest);
            match (expectations.peek(), decoded.peek()) {
                (Some(&source), Some(&flash))
                    if (source - nominal).abs() <= TOLERANCE && window.contains(&flash) =>
                {
                    if (source - flash).abs() > TOLERANCE {
                        return Err(VerifyError::Schedule);
                    }
                    expectations.next();
                    decoded.next();
                    verified.push(flash);
                }
                _ if required => return Err(VerifyError::Schedule),
                _ => optional.push(window),
            }
        }
        if verified.len() < 2 || expectations.next().is_some() || decoded.next().is_some() {
            return Err(VerifyError::Schedule);
        }

        let mut unused = vec![true; tones.len()];
        let mut offsets = Vec::with_capacity(verified.len());
        let mut markers = Vec::with_capacity(verified.len());
        for flash in verified {
            let (index, &tone) = tones
                .iter()
                .enumerate()
                .filter(|(index, tone)| unused[*index] && (**tone - flash).abs() <= TOLERANCE)
                .min_by_key(|(_, tone)| (!interior(**tone), (**tone - flash).abs()))
                .ok_or(VerifyError::Alignment)?;
            unused[index] = false;
            offsets.push(tone - flash);
            markers.push(Marker {
                flash: Duration::from_nanos(flash as u64),
                tone: Duration::from_nanos(tone as u64),
            });
        }
        if offsets.iter().max().unwrap() - offsets.iter().min().unwrap() >= MAX_SPREAD {
            return Err(VerifyError::Alignment);
        }
        for (&tone, unused) in tones.iter().zip(unused) {
            if unused && interior(tone) {
                let slot = optional.iter().position(|window| {
                    flashes.iter().any(|&flash| {
                        !interior(flash)
                            && window.contains(&flash)
                            && (tone - flash).abs() <= TOLERANCE
                    })
                });
                optional.swap_remove(slot.ok_or(VerifyError::Alignment)?);
            }
        }
        Ok(markers)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs,
        io::{Seek, SeekFrom, Write},
        path::{Path, PathBuf},
        sync::atomic::{AtomicUsize, Ordering},
    };

    use super::*;

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
            fs::create_dir_all(&target).unwrap();
            let path = target.join(format!(
                "diagnostic-media-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn encode(&self, flashes: &[u64], tones: Option<&[u64]>, length: u64) -> PathBuf {
            let video_gate = flashes
                .iter()
                .map(|&time| {
                    let frame = (time * FPS as u64).div_ceil(1000);
                    format!("between(n,{frame},{})", frame + 2)
                })
                .collect::<Vec<_>>()
                .join("+");
            let video =
                format!("color=c=black:s=64x64:r=15,drawbox=c=white:t=fill:enable='{video_gate}'");
            let mut command = Command::new("ffmpeg");
            command.args(["-v", "error", "-f", "lavfi", "-i", &video]);
            if let Some(tones) = tones {
                let tone_gate = tones
                    .iter()
                    .map(|&time| {
                        format!("between(t,{:.3},{:.3})", seconds(time), seconds(time + 200))
                    })
                    .collect::<Vec<_>>()
                    .join("+");
                command.args([
                    "-f",
                    "lavfi",
                    "-i",
                    &format!("aevalsrc='0.7*sin(2*PI*1000*t)*({tone_gate})':s=16000"),
                    "-c:a",
                    "aac",
                ]);
            }
            let path = self.0.join("marked.mp4");
            assert!(
                command
                    .args([
                        "-y",
                        "-t",
                        &format!("{:.3}", seconds(length)),
                        "-c:v",
                        "libx264",
                        "-threads:v",
                        "1",
                        "-video_track_timescale",
                        "1000000",
                    ])
                    .arg(&path)
                    .status()
                    .unwrap()
                    .success()
            );
            path
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn seconds(milliseconds: u64) -> f64 {
        milliseconds as f64 / 1000.0
    }

    fn verify_fixture(file: File, expected: &[u64]) -> Result<Vec<Marker>, VerifyError> {
        let expected = expected
            .iter()
            .copied()
            .map(Duration::from_millis)
            .collect::<Vec<_>>();
        verify(
            file,
            &expected,
            Instant::now() + Duration::from_secs(10),
            || false,
        )
    }

    fn flash_offsets(markers: &[Marker]) -> Vec<u128> {
        markers
            .iter()
            .map(|marker| marker.flash.as_millis())
            .collect()
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn verifies_held_export_and_preserves_playback_cursor() {
        let fixture = Fixture::new();
        let schedule = [200, 1200, 2200, 3200];
        let path = fixture.encode(&schedule, Some(&schedule), 3900);
        let mut caller = File::open(&path).unwrap();
        let verifier = caller.try_clone().unwrap();
        caller.seek(SeekFrom::Start(17)).unwrap();
        fs::remove_file(&path).unwrap();
        fs::write(&path, "replacement").unwrap();

        let markers = verify_fixture(verifier, &schedule).unwrap();
        assert_eq!(flash_offsets(&markers), [200, 1200, 2200, 3200]);
        for (marker, expected) in markers.iter().zip(schedule) {
            assert!(
                marker.tone.abs_diff(Duration::from_millis(expected)) <= Duration::from_millis(10)
            );
        }
        assert_eq!(caller.stream_position().unwrap(), 17);
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn verifies_crops_with_tone_or_flash_at_overlap_edges() {
        let fixture = Fixture::new();
        let head = [139, 1139, 2139, 3139];
        let path = fixture.encode(&head, Some(&[130, 1139, 2139, 3139]), 3900);
        let markers = verify_fixture(File::open(path).unwrap(), &head).unwrap();
        assert_eq!(flash_offsets(&markers), [200, 1200, 2200, 3200]);
        assert!(markers[0].tone < Duration::from_millis(140));

        let tail = [180, 1180, 2180, 3180];
        let tones = [180, 1180, 2180, 3160];
        let path = fixture.encode(&tail, Some(&tones), 3370);
        let markers = verify_fixture(File::open(path).unwrap(), &tail[..3]).unwrap();
        assert_eq!(flash_offsets(&markers), [200, 1200, 2200]);

        let path = fixture.encode(&tail[..3], Some(&tones), 3370);
        assert_eq!(
            verify_fixture(File::open(path).unwrap(), &tail[..3]),
            Err(VerifyError::Alignment)
        );
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn verifies_onsets_rounded_down_by_the_video_time_base() {
        let fixture = Fixture::new();
        let schedule = [333, 1333, 2333, 3333];
        let path = fixture.encode(&schedule, Some(&schedule), 3900);
        let expected = schedule.map(|time| Duration::from_nanos(time * 1_000_000 + 333_334));
        let markers = verify(
            File::open(path).unwrap(),
            &expected,
            Instant::now() + Duration::from_secs(10),
            || false,
        )
        .unwrap();
        assert_eq!(markers.len(), expected.len());
        for (marker, source) in markers.iter().zip(expected) {
            assert_eq!(marker.flash, source - Duration::from_nanos(334));
        }
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn rejects_overlapping_audio_frames_and_accepts_gaps() {
        let fixture = Fixture::new();
        let schedule = [200, 1200, 2200, 3200];
        let path = fixture.encode(&schedule, Some(&schedule), 3900);
        let adjusted = fixture.0.join("adjusted.mp4");
        for adjustment in [320, -320] {
            // Keep the AAC payloads. Move the frame at sample 16,384 and
            // all later frames by 20 ms while preserving increasing PTS.
            let shift = format!(
                "setts=pts=PTS+({adjustment})*gte(PTS\\,16384):dts=DTS+({adjustment})*gte(DTS\\,16384)"
            );
            let remux = Command::new("ffmpeg")
                .args(["-v", "error", "-y", "-i"])
                .arg(&path)
                .args(["-map", "0", "-c", "copy", "-bsf:a", &shift])
                .arg(&adjusted)
                .output()
                .unwrap();
            assert!(
                remux.status.success() && remux.stderr.is_empty(),
                "{remux:?}"
            );

            let result = verify_fixture(File::open(&adjusted).unwrap(), &schedule);
            if adjustment > 0 {
                assert!(result.is_ok(), "{result:?}");
            } else {
                assert_eq!(result, Err(VerifyError::Timeline));
            }
        }
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn export_rejects_audio_gap_or_shortened_tail_with_unchanged_markers() {
        let fixture = Fixture::new();
        let times = [200, 1200, 2200, 3200];
        let path = fixture.encode(&times, Some(&times), 3968);
        let deadline = Instant::now() + Duration::from_secs(10);
        let control = Control {
            deadline,
            cancelled: &|| false,
        };
        let clean = probe(&File::open(&path).unwrap(), &control).unwrap();
        let start = clean.audio[0].0;
        let crop = crate::diagnostics::Crop {
            video: 0..clean.video_duration,
            audio: start..start + clean.samples as i64 * (SECOND / SAMPLE_RATE as i64),
        };
        let expected = times.map(Duration::from_millis);
        let check = |path| {
            verify_export(
                File::open(path).unwrap(),
                &expected,
                &crop,
                false,
                deadline,
                || false,
            )
        };
        assert!(check(&path).is_ok());
        let gapped = fixture.0.join("gapped.mp4");
        let shift = "setts=pts=PTS+320*gte(PTS\\,16384):dts=DTS+320*gte(DTS\\,16384)";
        assert!(
            Command::new("ffmpeg")
                .args(["-v", "error", "-y", "-i"])
                .arg(&path)
                .args(["-map", "0", "-c", "copy", "-bsf:a", shift])
                .arg(&gapped)
                .status()
                .unwrap()
                .success()
        );
        let shorter = fixture.encode(&times, Some(&times), 3760);
        for changed in [&gapped, &shorter] {
            let markers = verify_fixture(File::open(changed).unwrap(), &times);
            assert!(markers.is_ok(), "{changed:?}: {markers:?}");
            assert_eq!(check(changed), Err(VerifyError::Timeline));
        }
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn rejects_wrong_schedule_even_when_missing_endpoints_are_unreported() {
        let fixture = Fixture::new();
        let correct = [200, 1200, 2200, 3200];
        let shifted = [200, 1200, 2400, 3200];
        let path = fixture.encode(&shifted, Some(&shifted), 3900);
        assert_eq!(
            verify_fixture(File::open(path).unwrap(), &correct),
            Err(VerifyError::Schedule)
        );

        let extra = [200, 700, 1200, 2200, 3200];
        let path = fixture.encode(&extra, Some(&extra), 3900);
        assert_eq!(
            verify_fixture(File::open(path).unwrap(), &correct),
            Err(VerifyError::Schedule)
        );

        for incomplete in [&correct[1..], &correct[..3]] {
            let path = fixture.encode(incomplete, Some(incomplete), 3900);
            assert_eq!(
                verify_fixture(File::open(path).unwrap(), incomplete),
                Err(VerifyError::Schedule)
            );
        }

        let late = [200, 1220, 2200, 3200];
        let path = fixture.encode(&late, Some(&late), 3900);
        assert!(verify_fixture(File::open(&path).unwrap(), &late).is_ok());
        let expected = [200, 1100, 2200, 3200];
        assert_eq!(
            verify_fixture(File::open(path).unwrap(), &expected),
            Err(VerifyError::Schedule)
        );
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn rejects_excessive_shift_and_extra_or_missing_tones() {
        let fixture = Fixture::new();
        let flashes = [200, 1200, 2200, 3200];
        for tones in [
            &[400, 1400, 2400, 3400][..],
            &[200, 1200, 2200][..],
            &[200, 700, 1200, 2200, 3200][..],
            &[260, 1150, 2200, 3200][..],
        ] {
            let path = fixture.encode(&flashes, Some(tones), 3900);
            assert_eq!(
                verify_fixture(File::open(path).unwrap(), &flashes),
                Err(VerifyError::Alignment),
                "{tones:?}"
            );
        }
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn rejects_missing_track_and_demuxable_decode_failure() {
        let fixture = Fixture::new();
        let schedule = [200, 1200, 2200, 3200];
        let path = fixture.encode(&schedule, None, 3900);
        assert_eq!(
            verify_fixture(File::open(path).unwrap(), &schedule),
            Err(VerifyError::Tracks)
        );

        let path = fixture.encode(&schedule, Some(&schedule), 3900);
        let packet = Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-read_intervals",
                "%+#1",
                "-show_entries",
                "packet=pos",
                "-of",
                "csv=p=0",
            ])
            .arg(&path)
            .output()
            .unwrap();
        assert!(packet.status.success());
        let position = String::from_utf8(packet.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let mut edit = fs::OpenOptions::new().write(true).open(&path).unwrap();
        edit.seek(SeekFrom::Start(position)).unwrap();
        edit.write_all(&[0xff; 4]).unwrap(); // Invalid length in the first H.264 sample.
        drop(edit);
        let demux = Command::new("ffprobe")
            .args([
                "-v",
                "quiet",
                "-show_entries",
                "packet=stream_index",
                "-of",
                "csv=p=0",
            ])
            .arg(&path)
            .output()
            .unwrap();
        assert!(demux.status.success());
        assert!(demux.stdout.contains(&b'0') && demux.stdout.contains(&b'1'));
        assert_eq!(
            verify_fixture(File::open(path).unwrap(), &schedule),
            Err(VerifyError::ToolFailed(Phase::Probe))
        );
    }

    #[test]
    #[ignore = "requires FFmpeg"]
    fn cancels_and_reaps_the_running_tool() {
        let mut child = ReapedChild(
            Command::new("ffmpeg")
                .args([
                    "-v", "error", "-f", "s16le", "-i", "pipe:0", "-f", "null", "-",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let _input = child.0.stdin.take().unwrap();
        let pid = child.0.id() as libc::pid_t;
        assert!(child.0.try_wait().unwrap().is_none());

        // Cancel only after entering the collector with a live child.
        let polls = std::cell::Cell::new(0);
        let cancelled = || {
            polls.set(polls.get() + 1);
            polls.get() > 1
        };
        let control = Control {
            deadline: Instant::now() + Duration::from_secs(10),
            cancelled: &cancelled,
        };
        assert_eq!(
            collect(child, Phase::Audio, 1, &control),
            Err(VerifyError::Cancelled)
        );
        // SAFETY: waitpid writes no status and only tests our direct child's PID.
        let result = unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) };
        assert_eq!(result, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ECHILD)
        );
    }
}
