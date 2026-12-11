//! FFmpeg encoding arguments and the fixed transport format used by capture.

use std::{io, path::Path, process::Command, time::Duration};

pub(crate) const CLOCK: i64 = 90_000;
pub(crate) const TS_SIZE: usize = 188;
pub(crate) const STREAM_PID: u16 = 256;
pub(crate) const PMT_PID: u16 = 4096;
pub(crate) const AAC_SAMPLES: i64 = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoEncoder {
    Software,
    Vaapi,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoFormat {
    pub width: u32,
    pub height: u32,
    pub frames_per_second: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioFormat {
    /// AAC-LC with one channel, carried in ADTS.
    pub sample_rate_hz: u32,
}

pub(crate) fn ffmpeg() -> Command {
    let mut command = Command::new("ffmpeg");
    command.args([
        "-nostdin",
        "-hide_banner",
        "-nostats",
        "-loglevel",
        "info",
        "-xerror",
        "-copyts",
        "-filter_threads",
        "1",
        "-filter_complex_threads",
        "1",
    ]);
    command
}

pub(crate) fn video_encoder(
    command: &mut Command,
    encoder: VideoEncoder,
    bitrate: u32,
    gop: u32,
    miss_first_cut: bool,
) {
    match encoder {
        VideoEncoder::Software => {
            command.args([
                "-c:v",
                "libx264",
                "-threads:v",
                "2",
                "-preset",
                "ultrafast",
                "-tune",
                "zerolatency",
                "-forced-idr",
                "1",
                "-x264-params",
                "scenecut=0:open-gop=0:repeat-headers=1",
            ]);
        }
        VideoEncoder::Vaapi => {
            command.args([
                "-c:v",
                "h264_vaapi",
                "-idr_interval",
                "0",
                "-async_depth",
                "1",
                "-aud",
                "1",
            ]);
        }
    }
    let bitrate = format!("{bitrate}k");
    let maximum = if miss_first_cut { 2 * gop } else { gop };
    command.args([
        "-bf",
        "0",
        "-g",
        &maximum.to_string(),
        "-b:v",
        &bitrate,
        "-maxrate",
        &bitrate,
        "-bufsize",
        &bitrate,
        "-fps_mode",
        "passthrough",
    ]);
    if miss_first_cut {
        command.args([
            "-force_key_frames",
            &format!("expr:eq(n,0)+gte(n,{maximum})*not(mod(n,{gop}))"),
        ]);
    }
}

pub(crate) fn render_device(command: &mut Command, device: &Path) {
    let mut argument = std::ffi::OsString::from("vaapi=capture:");
    argument.push(device);
    command
        .arg("-init_hw_device")
        .arg(argument)
        .args(["-filter_hw_device", "capture"]);
}

pub(crate) fn vaapi_decode(command: &mut Command) {
    command.args([
        "-hwaccel",
        "vaapi",
        "-hwaccel_device",
        "capture",
        "-hwaccel_output_format",
        "vaapi",
    ]);
}

pub(crate) fn transport_output(command: &mut Command) {
    command.args([
        "-streamid",
        "0:256",
        "-mpegts_pmt_start_pid",
        "4096",
        "-mpegts_copyts",
        "1",
        "-avoid_negative_ts",
        "disabled",
        "-omit_video_pes_length",
        "0",
        "-pes_payload_size",
        "0",
        "-muxdelay",
        "0",
        "-flush_packets",
        "1",
        "-f",
        "mpegts",
        "pipe:1",
    ]);
}

pub(crate) struct Packet<'a> {
    pub bytes: &'a [u8; TS_SIZE],
    pub pid: u16,
    pub start: bool,
    pub random_access: bool,
    pub counter: u8,
    pub payload: &'a [u8],
}

impl<'a> Packet<'a> {
    pub fn parse(bytes: &'a [u8; TS_SIZE]) -> Option<Self> {
        if bytes[0] != 0x47 || bytes[1] & 0x80 != 0 || bytes[3] & 0xc0 != 0 {
            return None;
        }
        let adaptation = bytes[3] & 0x20 != 0;
        let offset = if adaptation {
            5 + usize::from(bytes[4])
        } else {
            4
        };
        let payload = if bytes[3] & 0x10 == 0 {
            &[]
        } else {
            bytes.get(offset..)?
        };
        Some(Self {
            bytes,
            pid: (u16::from(bytes[1] & 0x1f) << 8) | u16::from(bytes[2]),
            start: bytes[1] & 0x40 != 0,
            random_access: adaptation && bytes[4] != 0 && bytes[5] & 0x40 != 0,
            counter: bytes[3] & 15,
            payload,
        })
    }
}

/// The muxer emits one PES for each encoded packet. A large video PES can
/// omit its length. Audio packets always declare their length.
pub(crate) struct Pes<'a> {
    pub pts: i64,
    pub dts: i64,
    pub length: Option<usize>,
    pub payload: &'a [u8],
}

impl<'a> Pes<'a> {
    pub fn parse(bytes: &'a [u8], stream_id: u8) -> Option<Self> {
        if bytes.get(..4)? != [0, 0, 1, stream_id] || bytes.get(6)? & 0xc0 != 0x80 {
            return None;
        }
        let length = usize::from(u16::from_be_bytes([bytes[4], bytes[5]]));
        let header_length = usize::from(*bytes.get(8)?);
        let header = bytes.get(9..9 + header_length)?;
        let (pts, dts) = match bytes[7] >> 6 {
            2 => {
                let pts = timestamp(header, 2)?;
                (pts, pts)
            }
            3 => (timestamp(header, 3)?, timestamp(header.get(5..)?, 1)?),
            _ => return None,
        };
        Some(Self {
            pts,
            dts,
            length: if length == 0 {
                None
            } else {
                Some(length.checked_sub(3 + header_length)?)
            },
            payload: &bytes[9 + header_length..],
        })
    }
}

fn timestamp(bytes: &[u8], prefix: u8) -> Option<i64> {
    let &[a, b, c, d, e] = bytes.get(..5)? else {
        return None;
    };
    if a >> 4 != prefix || a & c & e & 1 == 0 {
        return None;
    }
    Some(
        (i64::from(a & 14) << 29)
            | (i64::from(b) << 22)
            | (i64::from(c & 254) << 14)
            | (i64::from(d) << 7)
            | i64::from(e >> 1),
    )
}

pub(crate) fn unwrap(pts: i64, near: i64) -> i64 {
    const WRAP: i64 = 1 << 33;
    near + (pts - near + WRAP / 2).rem_euclid(WRAP) - WRAP / 2
}

pub(crate) fn ticks(time: Duration, rate: i64) -> i64 {
    (time.as_nanos() * rate as u128 / 1_000_000_000) as i64
}

pub(crate) fn nanos(ticks: i64, rate: i64) -> i64 {
    (i128::from(ticks) * 1_000_000_000 / i128::from(rate)) as i64
}

pub(crate) fn rounded(numerator: i64, denominator: i64) -> i64 {
    (numerator + denominator / 2).div_euclid(denominator)
}

#[derive(Default)]
pub(crate) struct AnnexB {
    zeros: u8,
    header: bool,
    sps: bool,
    pps: bool,
    idr: bool,
    inter: bool,
}

impl AnnexB {
    pub fn inspect(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.header {
                self.header = false;
                match byte & 31 {
                    7 if !self.has_picture() => self.sps = true,
                    8 if !self.has_picture() => self.pps = true,
                    5 => self.idr = true,
                    1 => self.inter = true,
                    _ => {}
                }
            }
            self.header = byte == 1 && self.zeros >= 2;
            self.zeros = if byte == 0 {
                (self.zeros + 1).min(2)
            } else {
                0
            };
        }
    }

    pub fn has_picture(&self) -> bool {
        self.idr || self.inter
    }

    pub fn is_idr(&self) -> bool {
        self.idr && !self.inter && self.sps && self.pps
    }

    pub fn is_inter(&self) -> bool {
        self.inter && !self.idr
    }
}

pub(crate) fn adts_length(header: &[u8], rate: u32) -> Option<usize> {
    const RATES: [u32; 13] = [
        96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025,
        8_000, 7_350,
    ];
    let &[a, b, c, d, e, f, g] = header.get(..7)? else {
        return None;
    };
    if a != 0xff
        || b & 0xf7 != 0xf1
        || c >> 6 != 1
        || RATES.get(usize::from((c >> 2) & 15)) != Some(&rate)
        || ((c & 1) << 2) | (d >> 6) != 1
        || g & 3 != 0
    {
        return None;
    }
    let length = (usize::from(d & 3) << 11) | (usize::from(e) << 3) | usize::from(f >> 5);
    (length > 7).then_some(length)
}

/// Fixed-size readers for FFmpeg's byte streams. A nonblocking pipe can stop
/// halfway through a frame or packet.
pub(crate) struct Framed {
    bytes: Vec<u8>,
    filled: usize,
}

impl Framed {
    pub fn new(size: usize) -> Self {
        Self {
            bytes: vec![0; size],
            filled: 0,
        }
    }

    pub fn remaining(&mut self) -> &mut [u8] {
        &mut self.bytes[self.filled..]
    }

    pub fn accept(&mut self, count: usize) -> Option<&[u8]> {
        self.filled += count;
        if self.filled == self.bytes.len() {
            self.filled = 0;
            Some(&self.bytes)
        } else {
            None
        }
    }

    pub fn is_partial(&self) -> bool {
        self.filled != 0
    }
}

pub(crate) fn optional_read(
    reader: &mut impl io::Read,
    bytes: &mut [u8],
) -> io::Result<Option<usize>> {
    match reader.read(bytes) {
        Ok(count) => Ok(Some(count)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
