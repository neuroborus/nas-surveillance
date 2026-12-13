//! Fragmented ISO BMFF for closed H.264 GOPs and individual AAC access units.
//! Each discontinuity starts a new decode-time run, so absent media never
//! becomes a fabricated packet or extends the preceding packet's duration.

use std::{
    io::{self, Read, Seek, SeekFrom, Write},
    ops::Range,
    time::Instant,
};

use super::publication::{Format, Fragment};
use crate::encoding::{
    AAC_SAMPLES, CLOCK, Packet, Pes, STREAM_PID, TS_SIZE, adts_length, nanos, unwrap,
};

const NS: i64 = 1_000_000_000;
pub(crate) const MOVIE_CLOCK: u32 = 1_000_000;
const AUDIO_RUN: usize = 256;

#[derive(Clone, Copy)]
struct Unit<'a> {
    fragment: &'a Fragment,
    tick: i64,
    count: u32,
}

pub(super) struct Selection<'a> {
    video: Vec<Unit<'a>>,
    audio: Vec<Unit<'a>>,
    video_origin: i64,
    audio_origin: i64,
    video_end: i64,
    audio_end: i64,
    pub start_ns: i64,
    pub end_ns: i64,
    pub cut_ns: i64,
    earlier_cut: Option<i64>,
    rolling: bool,
}

pub(crate) fn scale(value: i64, numerator: i64, denominator: i64) -> i64 {
    ((i128::from(value) * i128::from(numerator) + i128::from(denominator / 2))
        .div_euclid(i128::from(denominator))) as i64
}

pub(crate) fn ceil_scale(value: i64, numerator: i64, denominator: i64) -> i64 {
    ((i128::from(value) * i128::from(numerator) + i128::from(denominator - 1))
        .div_euclid(i128::from(denominator))) as i64
}

fn video_tick(frame: i64, fps: u32) -> i64 {
    scale(frame, CLOCK, i64::from(fps))
}

pub(super) fn gop_end(start: i64, fps: u32, frames: u32) -> i64 {
    let frame = scale(start, i64::from(fps), NS);
    nanos(frame + i64::from(frames), i64::from(fps))
}

pub(super) fn gop_at_or_after(start: i64, fps: u32, floor: i64) -> bool {
    // Transport timestamps can put the first frame just before its
    // presentation boundary on the archive video grid.
    start >= floor || nanos(scale(start, i64::from(fps), NS), i64::from(fps)) >= floor
}

pub(super) fn gop_fits(origin: i64, cap: i64, start: i64, fps: u32, frames: u32) -> bool {
    let frame = scale(start, i64::from(fps), NS);
    video_tick(frame + i64::from(frames), fps) <= sample_limit(scale(origin, CLOCK, NS), cap, CLOCK)
}

fn video_end(unit: Unit<'_>) -> i64 {
    let Format::Video { fps, .. } = unit.fragment.format else {
        unreachable!()
    };
    video_tick(unit.tick + i64::from(unit.count), fps)
}

fn closed_cut(unit: Unit<'_>, rolling: bool) -> Option<i64> {
    let Format::Video { fps, frames, .. } = unit.fragment.format else {
        unreachable!()
    };
    (unit.count == frames).then(|| {
        // Use the source frame grid, rather than a sum of individually
        // rounded fragment times.
        let frame = unit.tick + i64::from(frames);
        if rolling {
            nanos(frame, i64::from(fps))
        } else {
            scale(frame, NS, i64::from(fps))
        }
    })
}

fn sample_limit(origin: i64, duration: i64, rate: i64) -> i64 {
    origin + (i128::from(duration) * i128::from(rate) / i128::from(NS)) as i64
}

/// A contiguous decode prefix, including the pictures before the trigger
/// that the decoder needs. The encoder drops those pictures after decoding.
pub(super) struct PreviewVideo<'a> {
    pub source: Selection<'a>,
    pub skip: i64,
    pub frames: i64,
    pub fps: i64,
    pub first_ns: i64,
}

impl<'a> PreviewVideo<'a> {
    pub fn select(fragments: &'a [Fragment], window: &Range<i64>) -> Option<Self> {
        let first = fragments
            .iter()
            .filter(|fragment| fragment.video())
            .find(|fragment| {
                let Format::Video { fps, frames, .. } = fragment.format else {
                    unreachable!()
                };
                let fps = i64::from(fps);
                let start = scale(fragment.start, fps, NS);
                (start..start + i64::from(frames)).contains(&frame_at_or_after(window.start, fps))
            })?;
        let Format::Video {
            fps, width, height, ..
        } = first.format
        else {
            unreachable!()
        };
        let cadence = i64::from(fps);
        let decode_start = scale(first.start, cadence, NS);
        let target = frame_at_or_after(window.start, cadence);
        let limit = frame_at_or_after(window.end, cadence);
        let mut tail = decode_start;
        let mut video = Vec::new();
        for fragment in fragments
            .iter()
            .filter(|f| f.video() && f.start >= first.start)
        {
            let Format::Video {
                fps: rate,
                width: w,
                height: h,
                frames,
            } = fragment.format
            else {
                unreachable!()
            };
            let start = scale(fragment.start, cadence, NS);
            if start < tail {
                continue;
            }
            if start != tail || (rate, w, h) != (fps, width, height) || start >= limit {
                break;
            }
            let count = i64::from(frames).min(limit - start);
            video.push(Unit {
                fragment,
                tick: start,
                count: count as u32,
            });
            tail += count;
        }
        if tail <= target {
            return None;
        }
        let end_ns = scale(tail, NS, cadence);
        Some(Self {
            source: Selection {
                rolling: false,
                video,
                audio: Vec::new(),
                video_origin: video_tick(decode_start, fps),
                audio_origin: 0,
                video_end: video_tick(tail, fps),
                audio_end: 0,
                start_ns: first.start,
                end_ns,
                cut_ns: end_ns,
                earlier_cut: None,
            },
            skip: target - decode_start,
            frames: tail - target,
            fps: cadence,
            first_ns: nanos(target, cadence),
        })
    }
}

// Capture truncates frame times to integer nanoseconds. Compare to the same
// grid so a trigger exactly on a stored picture retains that picture.
fn frame_at_or_after(at: i64, fps: i64) -> i64 {
    let frame = scale(at, fps, NS);
    frame + i64::from(nanos(frame, fps) < at)
}

impl<'a> Selection<'a> {
    pub fn new(
        fragments: &'a [Fragment],
        window: &Range<i64>,
        cap: i64,
        limit: i64,
    ) -> Option<Self> {
        Self::select(fragments, window, cap, limit, false)
    }

    pub(super) fn archive(
        fragments: &'a [Fragment],
        window: &Range<i64>,
        cap: i64,
        limit: i64,
    ) -> Option<Self> {
        Self::select(fragments, window, cap, limit, true)
    }

    fn select(
        fragments: &'a [Fragment],
        window: &Range<i64>,
        cap: i64,
        limit: i64,
        rolling: bool,
    ) -> Option<Self> {
        let first = fragments
            .iter()
            .find(|f| f.video() && f.start < limit && f.end > window.start)?;
        let Format::Video {
            fps,
            width,
            height,
            frames,
        } = first.format
        else {
            unreachable!()
        };
        let first_audio = fragments.iter().find(|f| {
            matches!(
                f.format,
                Format::Audio {
                    priming: 0,
                    padding: 0,
                    ..
                }
            ) && f.start < limit
                && f.end > window.start
                && f.end <= limit
                && (!rolling
                    || limit <= f.start.min(first.start) + cap
                    || gop_fits(f.start.min(first.start), cap, first.start, fps, frames))
        });
        let start = first_audio.map_or(first.start, |audio| first.start.min(audio.start));
        let video_origin = scale(start, CLOCK, NS);
        let horizon = start.saturating_add(cap);
        let mut cut = limit.min(horizon);
        let cap_cut = limit > horizon;
        let cap_tick = video_origin + (i128::from(cap) * i128::from(CLOCK) / i128::from(NS)) as i64;
        let mut video = Vec::new();
        let mut video_tail = video_origin;
        for fragment in fragments
            .iter()
            .filter(|f| f.start >= first.start && f.start < cut)
        {
            let Format::Video {
                fps: cadence,
                width: w,
                height: h,
                frames,
            } = fragment.format
            else {
                continue;
            };
            let frame = scale(fragment.start, i64::from(fps), NS);
            if (cadence, w, h) != (fps, width, height) || video_tick(frame, fps) < video_tail {
                continue;
            }
            let mut unit = Unit {
                fragment,
                tick: frame,
                count: frames,
            };
            // Normal stop may trim only the trailing access units of a GOP.
            // A cap cut uses a verified complete GOP and reserves tick
            // rounding headroom by testing the actual end in the track clock.
            if cap_cut && video_end(unit) > cap_tick {
                break;
            }
            let last_tick = if cap_cut {
                cap_tick
            } else {
                scale(cut, CLOCK, NS).min(cap_tick)
            };
            while unit.count > 0 && video_end(unit) > last_tick {
                unit.count -= 1;
            }
            if unit.count == 0 {
                break;
            }
            video_tail = video_end(unit);
            video.push(unit);
        }
        let last = *video.last()?;
        let video_tail_ns = start + ceil_scale(video_tail - video_origin, NS, CLOCK);
        if cap_cut {
            cut = if rolling {
                closed_cut(last, true)?
            } else {
                video_tail_ns.min(horizon)
            };
        }
        let earlier_cut = video.iter().rev().find_map(|&unit| {
            let end = closed_cut(unit, rolling)?;
            // Each clock can round the same cut by up to one TS tick.
            (end + NS / CLOCK < cut).then_some(end)
        });
        let rate = first_audio
            .and_then(|fragment| match fragment.format {
                Format::Audio { rate, .. } => Some(i64::from(rate)),
                _ => None,
            })
            .unwrap_or(1);
        let audio_origin = scale(start, rate, NS);
        let mut audio_tail = audio_origin;
        let mut audio = Vec::new();
        let audio_limit = sample_limit(audio_origin, cut.min(horizon) - start, rate);
        for fragment in fragments
            .iter()
            .filter(|f| f.start >= start && f.start < cut)
        {
            let Format::Audio {
                rate: sample_rate,
                priming: 0,
                padding: 0,
            } = fragment.format
            else {
                continue;
            };
            if i64::from(sample_rate) != rate {
                continue;
            }
            let tick = scale(fragment.start, rate, NS);
            // AAC-LC decoders may return the whole access unit regardless
            // of the MP4 sample duration. A partially playable unit would
            // expose padded or out-of-window samples during ordinary decode.
            if tick < audio_tail
                || tick + AAC_SAMPLES > audio_limit
                || (rolling && fragment.end > cut)
            {
                continue;
            }
            audio.push(Unit {
                fragment,
                tick,
                count: AAC_SAMPLES as u32,
            });
            audio_tail = tick + AAC_SAMPLES;
        }
        let end = video_tail_ns.max(start + ceil_scale(audio_tail - audio_origin, NS, rate));
        if end - start > cap {
            return None;
        }
        Some(Self {
            video,
            audio,
            video_origin,
            audio_origin,
            video_end: video_tail,
            audio_end: audio_tail,
            start_ns: start,
            end_ns: end,
            cut_ns: cut,
            earlier_cut,
            rolling,
        })
    }

    pub fn earlier_cut(&self) -> Option<i64> {
        self.earlier_cut
    }

    pub fn has_audio(&self) -> bool {
        !self.audio.is_empty()
    }

    pub(super) fn diagnostic_video_generation(&self) -> Option<u64> {
        let generation = self.video.first()?.fragment.generation;
        self.video
            .iter()
            .all(|unit| unit.fragment.generation == generation)
            .then_some(generation)
    }

    pub(super) fn diagnostic_crop(&self) -> Option<crate::diagnostics::Crop> {
        let first = self.video.first()?;
        let last = self.video.last()?;
        let Format::Video { fps, .. } = first.fragment.format else {
            return None;
        };
        let audio = self.audio.first()?;
        let Format::Audio { rate, .. } = audio.fragment.format else {
            return None;
        };
        Some(crate::diagnostics::Crop {
            video: nanos(first.tick, i64::from(fps))
                ..nanos(last.tick + i64::from(last.count), i64::from(fps)),
            audio: nanos(audio.tick, i64::from(rate))..nanos(self.audio_end, i64::from(rate)),
        })
    }

    pub fn packet_timing(&self, video: bool) -> Option<(i64, Range<i64>, usize)> {
        if video {
            let first = self.video[0];
            let Format::Video { fps, .. } = first.fragment.format else {
                unreachable!()
            };
            let span =
                video_tick(first.tick, fps) - self.video_origin..self.video_end - self.video_origin;
            let count = self.video.iter().map(|unit| unit.count as usize).sum();
            Some((CLOCK, span, count))
        } else {
            let first = self.audio.first()?;
            let Format::Audio { rate, .. } = first.fragment.format else {
                unreachable!()
            };
            let span = first.tick - self.audio_origin..self.audio_end - self.audio_origin;
            Some((i64::from(rate), span, self.audio.len()))
        }
    }

    pub fn coverage(&self, video: bool) -> impl Iterator<Item = Range<i64>> + '_ {
        let units = if video { &self.video } else { &self.audio };
        units.iter().map(|unit| {
            let range = &unit.fragment.coverage;
            let end = match unit.fragment.format {
                Format::Video { fps, .. } => {
                    scale(unit.tick + i64::from(unit.count), NS, i64::from(fps))
                }
                Format::Audio { rate, .. } => {
                    scale(unit.tick + i64::from(unit.count), NS, i64::from(rate))
                }
            };
            range.start..range.end.min(end)
        })
    }
}

#[derive(Debug)]
pub(super) enum WriteError {
    Full(Option<i64>),
    Invalid,
    Io(io::Error),
    Input(io::Error),
    Timeout,
}

impl WriteError {
    fn with_cut(self, cut: Option<i64>) -> Self {
        match self {
            Self::Full(_) => Self::Full(cut),
            other => other,
        }
    }
}

impl From<io::Error> for WriteError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

type Result<T> = std::result::Result<T, WriteError>;

pub(crate) const ARCHIVE_FILE_TYPE: &[u8; 16] = b"iso6\0\0\0\0iso6mp41";
pub(crate) const VIDEO_SAMPLE_ENTRY: &[u8; 4] = b"avc3";
pub(crate) const AUDIO_SAMPLE_ENTRY: &[u8; 4] = b"mp4a";

const SAMPLE_ROW_BYTES: usize = 12;
const MAX_MOOF_BYTES: usize = 4096;
const INVALID_BOX: io::ErrorKind = io::ErrorKind::InvalidData;
const SYNC_SAMPLE: u32 = 0x02000000;
const DEPENDENT_SAMPLE: u32 = 0x01010000;

#[derive(Default)]
pub(crate) struct TrackSamples {
    pub last_start: i64,
    pub end: i64,
    pub count: usize,
}

/// Read the exact sample durations from the muxer's fragment tables. Skip
/// compressed payloads and keep only the bounds and count for each track.
pub(crate) fn sample_tables(
    mut file: impl Read + Seek,
    bytes: u64,
    deadline: Instant,
    cancelled: impl Fn() -> bool,
) -> io::Result<[TrackSamples; 2]> {
    file.rewind()?;
    let mut position = 0;
    for kind in [b"ftyp", b"moov"] {
        if bytes - position < 8 {
            return Err(INVALID_BOX.into());
        }
        position += u64::from(read_box_header(&mut file, kind)?);
        if position > bytes {
            return Err(INVALID_BOX.into());
        }
        file.seek(SeekFrom::Start(position))?;
    }

    let mut tracks = [TrackSamples::default(), TrackSamples::default()];
    let mut buffer = [0; MAX_MOOF_BYTES];
    let mut sequence = 0u32;
    while position < bytes {
        if cancelled() || Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if bytes - position < 16 {
            return Err(INVALID_BOX.into());
        }
        let moof_size = read_box_header(&mut file, b"moof")?;
        if u64::from(moof_size) + 8 > bytes - position {
            return Err(INVALID_BOX.into());
        }
        let body = buffer
            .get_mut(..moof_size as usize - 8)
            .ok_or(INVALID_BOX)?;
        file.read_exact(body)?;
        sequence = sequence.checked_add(1).ok_or(INVALID_BOX)?;
        let payload = read_sample_run(body, moof_size, sequence, &mut tracks)?;
        let mdat_size = read_box_header(&mut file, b"mdat")?;
        if payload != u64::from(mdat_size - 8) {
            return Err(INVALID_BOX.into());
        }
        let covered = u64::from(moof_size) + u64::from(mdat_size);
        if covered > bytes - position {
            return Err(INVALID_BOX.into());
        }
        position += covered;
        file.seek(SeekFrom::Start(position))?;
    }
    if position != bytes || tracks[0].count == 0 {
        return Err(INVALID_BOX.into());
    }
    Ok(tracks)
}

fn read_box_header(file: &mut impl Read, kind: &[u8; 4]) -> io::Result<u32> {
    let mut header = [0; 8];
    file.read_exact(&mut header)?;
    let size = u32::from_be_bytes(header[..4].try_into().unwrap());
    if size < 8 || &header[4..] != kind {
        return Err(INVALID_BOX.into());
    }
    Ok(size)
}

fn take_box<'a>(input: &mut &'a [u8], kind: &[u8; 4]) -> io::Result<&'a [u8]> {
    let (header, _) = input.split_at_checked(8).ok_or(INVALID_BOX)?;
    let size = u32::from_be_bytes(header[..4].try_into().unwrap()) as usize;
    let (section, rest) = input.split_at_checked(size).ok_or(INVALID_BOX)?;
    if &header[4..] != kind {
        return Err(INVALID_BOX.into());
    }
    *input = rest;
    section.get(8..).ok_or_else(|| INVALID_BOX.into())
}

fn read_sample_run(
    mut moof: &[u8],
    moof_size: u32,
    sequence: u32,
    tracks: &mut [TrackSamples; 2],
) -> io::Result<u64> {
    let mfhd = take_box(&mut moof, b"mfhd")?;
    let [0, 0, 0, 0, a, b, c, d] = mfhd else {
        return Err(INVALID_BOX.into());
    };
    if u32::from_be_bytes([*a, *b, *c, *d]) != sequence {
        return Err(INVALID_BOX.into());
    }
    let mut traf = take_box(&mut moof, b"traf")?;
    let tfhd = take_box(&mut traf, b"tfhd")?;
    let tfdt = take_box(&mut traf, b"tfdt")?;
    let trun = take_box(&mut traf, b"trun")?;
    // The writer uses a moof-relative data offset and 64-bit decode times.
    let ([0, 2, 0, 0, 0, 0, 0, track @ (1 | 2)], [1, 0, 0, 0, tick @ ..]) = (tfhd, tfdt) else {
        return Err(INVALID_BOX.into());
    };
    let tick: [u8; 8] = tick.try_into().map_err(|_| INVALID_BOX)?;
    let [0, 0, 7, 1, count @ ..] = trun else {
        return Err(INVALID_BOX.into());
    };
    let (count, rest) = count.split_at_checked(4).ok_or(INVALID_BOX)?;
    let count = u32::from_be_bytes(count.try_into().unwrap()) as usize;
    let (offset, rows) = rest.split_at_checked(4).ok_or(INVALID_BOX)?;
    if !moof.is_empty()
        || !traf.is_empty()
        || !(1..=AUDIO_RUN).contains(&count)
        || rows.len() != count * SAMPLE_ROW_BYTES
        || u32::from_be_bytes(offset.try_into().unwrap()) != moof_size + 8
    {
        return Err(INVALID_BOX.into());
    }

    let mut tick = i64::try_from(u64::from_be_bytes(tick)).map_err(|_| INVALID_BOX)?;
    let span = &mut tracks[usize::from(*track - 1)];
    if (span.count == 0 && tick != 0) || tick < span.end {
        return Err(INVALID_BOX.into());
    }
    let mut payload = 0;
    // Each row carries the sample's duration, byte size and flags.
    for (index, row) in rows.as_chunks::<SAMPLE_ROW_BYTES>().0.iter().enumerate() {
        let duration = i64::from(u32::from_be_bytes(row[..4].try_into().unwrap()));
        let size = u32::from_be_bytes(row[4..8].try_into().unwrap());
        let flags = u32::from_be_bytes(row[8..].try_into().unwrap());
        let expected = if *track == 2 || index == 0 {
            SYNC_SAMPLE
        } else {
            DEPENDENT_SAMPLE
        };
        if duration == 0
            || size == 0
            || (*track == 2 && duration != AAC_SAMPLES)
            || flags != expected
        {
            return Err(INVALID_BOX.into());
        }
        span.last_start = tick;
        tick = tick.checked_add(duration).ok_or(INVALID_BOX)?;
        payload += u64::from(size);
    }
    span.end = tick;
    span.count += count;
    Ok(payload)
}

struct Output<W, C> {
    file: W,
    remaining: u64,
    deadline: Instant,
    sequence: u32,
    cancelled: C,
}

impl<W: Write, C: Fn() -> bool> Output<W, C> {
    fn append(&mut self, data: &[u8]) -> Result<()> {
        if (self.cancelled)() || Instant::now() >= self.deadline {
            return Err(WriteError::Timeout);
        }
        self.remaining = self
            .remaining
            .checked_sub(data.len() as u64)
            .ok_or(WriteError::Full(None))?;
        self.file.write_all(data)?;
        Ok(())
    }

    fn fragment(&mut self, track: u32, start: i64, samples: &[Sample], data: &[u8]) -> Result<()> {
        let mut header = Boxes::default();
        let mut offset = 0;
        header.atom(b"moof", |header| {
            header.full(b"mfhd", 0, |h| h.u32(self.sequence));
            header.atom(b"traf", |header| {
                header.full(b"tfhd", 0x020000, |h| h.u32(track));
                header.full(b"tfdt", 0x01000000, |h| h.u64(start as u64));
                header.full(b"trun", 0x701, |h| {
                    h.u32(samples.len() as u32);
                    offset = h.0.len();
                    h.u32(0);
                    for sample in samples {
                        h.u32(sample.duration);
                        h.u32(sample.bytes);
                        h.u32(if sample.key {
                            SYNC_SAMPLE
                        } else {
                            DEPENDENT_SAMPLE
                        });
                    }
                });
            });
        });
        let data_offset = header.0.len() as u32 + 8;
        header.0[offset..offset + 4].copy_from_slice(&data_offset.to_be_bytes());
        header.u32(data.len() as u32 + 8);
        header.bytes(b"mdat");
        self.sequence += 1;
        self.append(&header.0)?;
        self.append(data)
    }
}

#[derive(Default)]
struct Boxes(Vec<u8>);

impl Boxes {
    fn bytes(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
    fn zeros(&mut self, count: usize) {
        self.0.resize(self.0.len() + count, 0);
    }
    fn u16(&mut self, value: u16) {
        self.bytes(&value.to_be_bytes());
    }
    fn u32(&mut self, value: u32) {
        self.bytes(&value.to_be_bytes());
    }
    fn u64(&mut self, value: u64) {
        self.bytes(&value.to_be_bytes());
    }

    fn atom(&mut self, name: &[u8; 4], body: impl FnOnce(&mut Self)) {
        let start = self.0.len();
        self.zeros(4);
        self.bytes(name);
        body(self);
        let size = (self.0.len() - start) as u32;
        self.0[start..start + 4].copy_from_slice(&size.to_be_bytes());
    }

    fn full(&mut self, name: &[u8; 4], version_flags: u32, body: impl FnOnce(&mut Self)) {
        self.atom(name, |output| {
            output.u32(version_flags);
            body(output);
        });
    }

    fn matrix(&mut self) {
        for value in [0x10000, 0, 0, 0, 0x10000, 0, 0, 0, 0x40000000] {
            self.u32(value);
        }
    }
}

struct Sample {
    duration: u32,
    bytes: u32,
    key: bool,
}

#[derive(Default)]
struct VideoData {
    payload: Vec<u8>,
    samples: Vec<Sample>,
    sps: Vec<u8>,
    pps: Vec<u8>,
}

fn read_video(media: &mut (impl Read + Seek), unit: Unit<'_>) -> Result<VideoData> {
    let fragment = unit.fragment;
    let Format::Video { fps, .. } = fragment.format else {
        unreachable!()
    };
    media
        .seek(SeekFrom::Start(fragment.offset))
        .map_err(WriteError::Input)?;
    let mut packets = media.take(fragment.bytes);
    let mut output = VideoData::default();
    let mut picture = Vec::new();
    let mut bytes = [0; TS_SIZE];
    let mut started = false;
    while packets.limit() > 0 && output.samples.len() < unit.count as usize {
        packets.read_exact(&mut bytes).map_err(WriteError::Input)?;
        let packet = Packet::parse(&bytes).ok_or(WriteError::Invalid)?;
        if packet.pid != STREAM_PID || packet.payload.is_empty() {
            continue;
        }
        if packet.start {
            if started {
                output.picture(&picture, unit.tick, fps)?;
                picture.clear();
                if output.samples.len() == unit.count as usize {
                    break;
                }
            }
            let pes = Pes::parse(packet.payload, 0xe0).ok_or(WriteError::Invalid)?;
            let expected = video_tick(unit.tick + output.samples.len() as i64, fps);
            if pes.pts != pes.dts || (unwrap(pes.pts, expected) - expected).abs() > 1 {
                return Err(WriteError::Invalid);
            }
            picture.extend_from_slice(pes.payload);
            started = true;
        } else if started {
            picture.extend_from_slice(packet.payload);
        } else {
            return Err(WriteError::Invalid);
        }
    }
    if started && output.samples.len() < unit.count as usize {
        output.picture(&picture, unit.tick, fps)?;
    }
    if output.samples.len() != unit.count as usize || output.sps.len() < 4 || output.pps.is_empty()
    {
        return Err(WriteError::Invalid);
    }
    Ok(output)
}

impl VideoData {
    fn picture(&mut self, nal_stream: &[u8], first_frame: i64, fps: u32) -> Result<()> {
        let starts = nal_stream
            .windows(3)
            .enumerate()
            .filter_map(|(index, bytes)| (bytes == [0, 0, 1]).then_some(index));
        let first = self.samples.is_empty();
        let mut key = false;
        let mut slice = false;
        let offset = self.payload.len();
        let mut starts = starts.chain(std::iter::once(nal_stream.len())).peekable();
        while let Some(start) = starts.next() {
            let Some(&next) = starts.peek() else { break };
            let mut end = next;
            while end > start + 3 && nal_stream[end - 1] == 0 {
                end -= 1;
            }
            let nal = nal_stream
                .get(start + 3..end)
                .filter(|nal| !nal.is_empty())
                .ok_or(WriteError::Invalid)?;
            match nal[0] & 31 {
                1 => slice = true,
                5 => {
                    slice = true;
                    key = true;
                }
                7 if first && nal.len() <= u16::MAX as usize => self.sps = nal.to_vec(),
                8 if first && nal.len() <= u16::MAX as usize => self.pps = nal.to_vec(),
                9 => continue, // Access unit delimiter is redundant in MP4.
                _ => {}
            }
            self.payload
                .extend_from_slice(&(nal.len() as u32).to_be_bytes());
            self.payload.extend_from_slice(nal);
        }
        if !slice || key != first {
            return Err(WriteError::Invalid);
        }
        let frame = first_frame + self.samples.len() as i64;
        self.samples.push(Sample {
            duration: (video_tick(frame + 1, fps) - video_tick(frame, fps)) as u32,
            bytes: (self.payload.len() - offset) as u32,
            key,
        });
        Ok(())
    }
}

fn read_audio(
    media: &mut (impl Read + Seek),
    units: &[Unit<'_>],
    rate: u32,
) -> Result<(Vec<Sample>, Vec<u8>)> {
    let mut samples = Vec::with_capacity(units.len());
    let mut data = Vec::new();
    let mut buffer = [0u8; 8191];
    for unit in units {
        let size = unit.fragment.bytes as usize;
        media
            .seek(SeekFrom::Start(unit.fragment.offset))
            .map_err(WriteError::Input)?;
        media
            .read_exact(&mut buffer[..size])
            .map_err(WriteError::Input)?;
        if adts_length(&buffer[..size], rate) != Some(size) {
            return Err(WriteError::Invalid);
        }
        let header = if buffer[1] & 1 == 0 { 9 } else { 7 };
        if size <= header {
            return Err(WriteError::Invalid);
        }
        data.extend_from_slice(&buffer[header..size]);
        samples.push(Sample {
            duration: unit.count,
            bytes: (size - header) as u32,
            key: true,
        });
    }
    Ok((samples, data))
}

enum Track<'a> {
    Video {
        width: u16,
        height: u16,
        sps: &'a [u8],
        pps: &'a [u8],
    },
    Audio {
        rate: u32,
    },
}

impl Track<'_> {
    fn sample_entry(&self, b: &mut Boxes) {
        match self {
            Self::Video {
                width,
                height,
                sps,
                pps,
            } => b.atom(VIDEO_SAMPLE_ENTRY, |b| {
                b.zeros(6);
                b.u16(1); // Data reference.
                b.zeros(16);
                b.u16(*width);
                b.u16(*height);
                b.u32(0x00480000);
                b.u32(0x00480000);
                b.zeros(4);
                b.u16(1);
                b.zeros(32);
                b.u16(24);
                b.u16(u16::MAX);
                b.atom(b"avcC", |b| {
                    b.bytes(&[1, sps[1], sps[2], sps[3], 0xff, 0xe1]);
                    b.u16(sps.len() as u16);
                    b.bytes(sps);
                    b.bytes(&[1]);
                    b.u16(pps.len() as u16);
                    b.bytes(pps);
                });
            }),
            Self::Audio { rate } => b.atom(AUDIO_SAMPLE_ENTRY, |b| {
                b.zeros(6);
                b.u16(1); // Data reference.
                b.zeros(8);
                b.u16(1); // Mono.
                b.u16(16);
                b.zeros(4);
                b.u32(rate << 16);
                let index = match rate {
                    48_000 => 3,
                    44_100 => 4,
                    32_000 => 5,
                    16_000 => 8,
                    _ => unreachable!(),
                };
                b.full(b"esds", 0, |b| {
                    b.bytes(&[0x03, 25, 0, 2, 0]); // ES descriptor.
                    b.bytes(&[0x04, 17, 0x40, 0x15]); // MPEG-4 audio.
                    b.zeros(11);
                    b.bytes(&[0x05, 2]); // AAC-LC AudioSpecificConfig.
                    b.u16((2 << 11) | (index << 7) | (1 << 3));
                    b.bytes(&[0x06, 1, 2]); // SL config.
                });
            }),
        }
    }

    fn header(&self, b: &mut Boxes, id: u32, rate: u32, lead: i64, end: i64) {
        let (width, height, audio) = match self {
            Self::Video { width, height, .. } => (*width, *height, false),
            Self::Audio { .. } => (0, 0, true),
        };
        let movie = i64::from(MOVIE_CLOCK);
        let delay = scale(lead, movie, i64::from(rate)) as u32;
        let total = ceil_scale(end + lead, movie, i64::from(rate)) as u32;
        b.atom(b"trak", |b| {
            b.full(b"tkhd", 7, |b| {
                b.zeros(8);
                b.u32(id);
                b.zeros(4);
                b.u32(total);
                b.zeros(12);
                b.u16(if audio { 0x100 } else { 0 });
                b.zeros(2);
                b.matrix();
                b.u32(u32::from(width) << 16);
                b.u32(u32::from(height) << 16);
            });
            if delay != 0 {
                b.atom(b"edts", |b| {
                    b.full(b"elst", 0, |b| {
                        b.u32(2);
                        b.u32(delay);
                        b.u32(u32::MAX); // Empty edit before the first sample.
                        b.u32(0x10000);
                        b.u32(total - delay);
                        b.u32(0); // Media time relative to the first sample.
                        b.u32(0x10000);
                    });
                });
            }
            b.atom(b"mdia", |b| {
                b.full(b"mdhd", 0, |b| {
                    b.zeros(8);
                    b.u32(rate);
                    b.u32(end as u32);
                    b.u16(0x55c4); // Undetermined language.
                    b.u16(0);
                });
                b.full(b"hdlr", 0, |b| {
                    b.zeros(4);
                    b.bytes(if audio { b"soun" } else { b"vide" });
                    b.zeros(13);
                });
                b.atom(b"minf", |b| {
                    if audio {
                        b.full(b"smhd", 0, |b| b.zeros(4));
                    } else {
                        b.full(b"vmhd", 1, |b| b.zeros(8));
                    }
                    b.atom(b"dinf", |b| {
                        b.full(b"dref", 0, |b| {
                            b.u32(1);
                            b.full(b"url ", 1, |_| {});
                        });
                    });
                    b.atom(b"stbl", |b| {
                        b.full(b"stsd", 0, |b| {
                            b.u32(1);
                            self.sample_entry(b);
                        });
                        for name in [b"stts", b"stsc", b"stco"] {
                            b.full(name, 0, |b| b.u32(0));
                        }
                        b.full(b"stsz", 0, |b| b.zeros(8));
                    });
                });
            });
        });
    }
}

#[cfg(test)]
pub(crate) fn structural_video_track() -> Vec<u8> {
    let mut boxes = Boxes::default();
    Track::Video {
        width: 160,
        height: 90,
        sps: &[0x67, 66, 0, 30],
        pps: &[0x68],
    }
    .header(&mut boxes, 1, CLOCK as u32, 0, CLOCK);
    boxes.0
}

#[cfg(test)]
pub(crate) fn structural_audio_sample_entry(rate: u32) -> Vec<u8> {
    let mut boxes = Boxes::default();
    Track::Audio { rate }.sample_entry(&mut boxes);
    boxes.0
}

pub(super) fn write(
    selection: &Selection<'_>,
    media: &mut (impl Read + Seek),
    file: impl Write,
    bytes: u64,
    deadline: Instant,
) -> Result<()> {
    write_checked(selection, media, file, bytes, deadline, || false)
}

pub(super) fn write_checked(
    selection: &Selection<'_>,
    media: &mut (impl Read + Seek),
    file: impl Write,
    bytes: u64,
    deadline: Instant,
    cancelled: impl Fn() -> bool,
) -> Result<()> {
    let mut output = Output {
        file,
        remaining: bytes,
        deadline,
        sequence: 1,
        cancelled,
    };
    let first = selection.video[0];
    let Format::Video {
        width, height, fps, ..
    } = first.fragment.format
    else {
        unreachable!()
    };
    let first_video = read_video(media, first)?;
    let first_video_tick = video_tick(first.tick, fps);
    let first_audio_tick = selection.audio.first().map_or(0, |unit| unit.tick);
    let audio_rate = selection.audio.first().map(|unit| {
        let Format::Audio { rate, .. } = unit.fragment.format else {
            unreachable!()
        };
        rate
    });
    let mut header = Boxes::default();
    header.atom(b"ftyp", |b| b.bytes(ARCHIVE_FILE_TYPE));
    header.atom(b"moov", |b| {
        let duration = ceil_scale(
            selection.end_ns - selection.start_ns,
            i64::from(MOVIE_CLOCK),
            NS,
        );
        b.full(b"mvhd", 0, |b| {
            b.zeros(8);
            b.u32(MOVIE_CLOCK);
            b.u32(duration as u32);
            b.u32(0x10000);
            b.u16(0x100);
            b.zeros(10);
            b.matrix();
            b.zeros(24);
            b.u32(if audio_rate.is_some() { 3 } else { 2 });
        });
        Track::Video {
            width,
            height,
            sps: &first_video.sps,
            pps: &first_video.pps,
        }
        .header(
            b,
            1,
            CLOCK as u32,
            first_video_tick - selection.video_origin,
            selection.video_end - first_video_tick,
        );
        if let Some(rate) = audio_rate {
            Track::Audio { rate }.header(
                b,
                2,
                rate,
                first_audio_tick - selection.audio_origin,
                selection.audio_end - first_audio_tick,
            );
        }
        b.atom(b"mvex", |b| {
            b.full(b"mehd", 0, |b| b.u32(duration as u32));
            for id in 1..=if audio_rate.is_some() { 2 } else { 1 } {
                b.full(b"trex", 0, |b| {
                    b.u32(id);
                    b.u32(1);
                    b.zeros(12);
                });
            }
        });
    });
    output.append(&header.0)?;

    let mut videos = selection.video.iter().copied().peekable();
    let mut first_video = Some(first_video);
    let mut audio = selection.audio.as_slice();
    let mut written_cut = None;
    while videos.peek().is_some() || !audio.is_empty() {
        if let Some(&unit) = videos.peek()
            && audio
                .first()
                .is_none_or(|a| unit.fragment.start <= a.fragment.start)
        {
            videos.next();
            let video = match first_video.take() {
                Some(first) => first,
                None => read_video(media, unit)?,
            };
            output
                .fragment(
                    1,
                    video_tick(unit.tick, fps) - first_video_tick,
                    &video.samples,
                    &video.payload,
                )
                .map_err(|error| error.with_cut(written_cut))?;
            written_cut = closed_cut(unit, selection.rolling).or(written_cut);
        } else {
            let boundary = videos.peek().map_or(i64::MAX, |v| v.fragment.start);
            let count = audio
                .windows(2)
                .take(AUDIO_RUN - 1)
                .take_while(|pair| {
                    pair[1].tick == pair[0].tick + i64::from(pair[0].count)
                        && pair[1].fragment.start < boundary
                        && pair[1].fragment.generation == pair[0].fragment.generation
                })
                .count()
                + 1;
            let (run, rest) = audio.split_at(count);
            let (samples, payload) = read_audio(media, run, audio_rate.unwrap())?;
            output
                .fragment(2, run[0].tick - first_audio_tick, &samples, &payload)
                .map_err(|error| error.with_cut(written_cut))?;
            audio = rest;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mux_preserves_input_seek_and_read_errors() {
        struct BrokenInput {
            fail_seek: bool,
        }

        impl Read for BrokenInput {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::from_raw_os_error(libc::EIO))
            }
        }

        impl Seek for BrokenInput {
            fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
                if self.fail_seek {
                    Err(io::Error::from_raw_os_error(libc::EIO))
                } else {
                    Ok(0)
                }
            }
        }

        let fragments = [Fragment {
            offset: 0,
            bytes: TS_SIZE as u64,
            generation: 1,
            start: 0,
            end: NS,
            coverage: 0..NS,
            format: Format::Video {
                width: 160,
                height: 90,
                fps: 1,
                frames: 1,
            },
        }];
        let selection = Selection::new(&fragments, &(0..NS), NS, NS).unwrap();
        for fail_seek in [false, true] {
            let result = write(
                &selection,
                &mut BrokenInput { fail_seek },
                io::sink(),
                4096,
                Instant::now() + std::time::Duration::from_secs(1),
            );
            assert!(
                matches!(result, Err(WriteError::Input(error)) if error.raw_os_error() == Some(libc::EIO))
            );
        }
    }

    #[test]
    fn gop_on_the_resume_boundary_survives_transport_rounding() {
        assert!(gop_at_or_after(2_099_995_834, 10, 2_100_000_000));
        assert!(!gop_at_or_after(1_099_995_834, 10, 2_100_000_000));
    }

    #[test]
    fn cap_counts_leading_audio_and_the_verified_gop_tail_at_one_hour() {
        let start = 25 * NS;
        let cap = 3600 * NS;
        let video = |start, frames| Fragment {
            offset: 0,
            bytes: 1,
            generation: 1,
            start,
            end: start + i64::from(frames) * NS,
            coverage: start..start + i64::from(frames) * NS,
            format: Format::Video {
                width: 160,
                height: 90,
                fps: 1,
                frames,
            },
        };
        let audio = |start| Fragment {
            offset: 0,
            bytes: 1,
            generation: 1,
            start,
            end: start + 64_000_000,
            coverage: start..start + 64_000_000,
            format: Format::Audio {
                rate: 16_000,
                priming: 0,
                padding: 0,
            },
        };
        let window = start..start + cap + NS;
        let exact = [
            video(start, 1),
            video(start + cap - NS, 1),
            audio(start + cap - 96_000_000),
            audio(start + cap - 32_000_000),
            video(start + cap, 1),
        ];
        let selection = Selection::new(&exact, &window, cap, window.end).unwrap();
        assert_eq!(selection.start_ns..selection.end_ns, start..start + cap);
        assert_eq!(selection.audio.len(), 1);
        assert_eq!(selection.audio.last().unwrap().count, 1024);
        assert_eq!(selection.audio[0].fragment.start, start + cap - 96_000_000);
        assert_eq!(selection.earlier_cut(), Some(start + NS));

        let leading = [
            audio(start - 64_000_000),
            video(start, 1),
            video(start + cap - NS, 1),
        ];
        let window = start - NS..window.end;
        let selection = Selection::new(&leading, &window, cap, window.end).unwrap();
        assert_eq!(selection.start_ns, start - 64_000_000);
        assert_eq!(selection.end_ns, start + NS);
        assert_eq!(selection.video.len(), 1);
    }
}
