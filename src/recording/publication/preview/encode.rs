//! Bounded preview decoding, timeline assembly and standalone MP4 encoding.

use std::{
    fs::{File, Metadata},
    io::{self, Read, Seek, SeekFrom, Write},
    ops::Range,
    os::unix::fs::MetadataExt,
};

use super::{
    super::{Format, Fragment, PublicationError, SECOND, mp4},
    PREVIEW_AUDIO_WORK_BYTES, PreviewFailure,
    descriptor::{Identity, PreparedPreview},
    workspace::{Invocation, JobControl, alias, reader, unnamed},
};
use crate::{config::PREVIEW_SECONDS, encoding::AAC_SAMPLES};

// Includes at most one fractional AAC frame before the requested samples.
pub(super) const PCM_LIMIT: u64 = (PREVIEW_SECONDS as u64 * 48_000 + AAC_SAMPLES as u64 - 1) * 2;
pub(super) const DECODE_LIMIT: u64 = PREVIEW_AUDIO_WORK_BYTES / 2;
pub(super) const PROBE_LIMIT: u64 = 4096;

#[derive(Debug)]
pub enum PrepareError {
    Failed(PreviewFailure),
    Retry(PublicationError),
    Cancelled,
}

impl From<io::Error> for PrepareError {
    fn from(error: io::Error) -> Self {
        Self::Retry(error.into())
    }
}

impl From<PublicationError> for PrepareError {
    fn from(error: PublicationError) -> Self {
        Self::Retry(error)
    }
}

pub(super) struct Work<'a> {
    spool: &'a File,
    owner: &'a File,
    control: JobControl<'a>,
}

impl<'a> Work<'a> {
    pub(super) fn new(spool: &'a File, owner: &'a File, control: JobControl<'a>) -> Self {
        Self {
            spool,
            owner,
            control,
        }
    }

    fn scratch(&self) -> Result<File, PrepareError> {
        Ok(unnamed(self.spool)?)
    }

    fn ffmpeg(&self) -> Result<Invocation, PrepareError> {
        Invocation::ffmpeg(self.owner)
    }

    pub(super) fn prepare(
        &self,
        fragments: &[Fragment],
        mut media: File,
        window: Range<i64>,
        ceilings: (u64, u64),
        output: File,
    ) -> Result<PreparedPreview, PrepareError> {
        self.control.check()?;
        // The mux uses microsecond edits. Round the endpoint down so the
        // edited tail stays within the requested source window.
        let end_us = window.start + (window.end - window.start) / 1_000 * 1_000;
        let video = mp4::PreviewVideo::select(fragments, &(window.start..end_us))
            .ok_or(PrepareError::Failed(PreviewFailure::NoPlayablePrefix))?;
        let duration_us = (video.source.end_ns.min(end_us) - window.start) / 1_000;
        let first_us = (video.first_ns - window.start) / 1_000;
        if first_us >= duration_us {
            return Err(PrepareError::Failed(PreviewFailure::NoPlayablePrefix));
        }
        let source = self.scratch()?;
        let mux = mp4::write_checked(
            &video.source,
            &mut media,
            &source,
            ceilings.0,
            self.control.deadline(),
            || self.control.cancelled(),
        );
        self.control.check()?;
        mux.map_err(|error| match error {
            mp4::WriteError::Full(_) | mp4::WriteError::Timeout => {
                PrepareError::Failed(PreviewFailure::PreparationLimit)
            }
            mp4::WriteError::Io(error) | mp4::WriteError::Input(error) => error.into(),
            mp4::WriteError::Invalid => PrepareError::Failed(PreviewFailure::Encoding),
        })?;
        let end = window.start + duration_us * 1_000;
        let audio = self.prepare_audio(fragments, &mut media, &(window.start..end))?;
        #[cfg(test)]
        self.control
            .pause_at(super::descriptor::Checkpoint::Encode)?;
        self.encode(
            &video,
            window.start,
            duration_us,
            &source,
            audio.as_ref(),
            (&output, ceilings.1),
        )?;
        drop((source, media));

        let audio = audio.map(|(window, _pcm)| window);
        self.control.check()?;
        output.sync_all()?;
        let expected = output.metadata()?;
        let file = reader(&output)?;
        drop(output);
        check_output(&file, &expected, ceilings.1)?;
        self.verify_decode(&file, expected.len(), video.frames, audio)?;
        #[cfg(test)]
        self.control
            .pause_at(super::descriptor::Checkpoint::Probe)?;
        self.verify_timing(&file, expected.len(), first_us, duration_us, audio)?;
        check_output(&file, &expected, ceilings.1)?;
        self.control.check()?;
        Ok(PreparedPreview {
            identity: Identity {
                device: expected.dev(),
                inode: expected.ino(),
            },
            file,
            bytes: expected.len(),
            selected_ns: window.start..end,
            audio: audio.is_some(),
            crop: audio.and_then(|audio| {
                let generation = audio.generation?;
                if video.source.diagnostic_video_generation() != Some(generation) {
                    return None;
                }
                let first = mp4::ceil_scale(window.start, audio.rate, SECOND);
                Some(crate::diagnostics::PreviewCrop {
                    crop: crate::diagnostics::Crop {
                        video: window.start + first_us * 1_000..end,
                        audio: crate::encoding::nanos(first, audio.rate)
                            ..crate::encoding::nanos(first + audio.samples, audio.rate),
                    },
                    generation,
                })
            }),
        })
    }

    fn prepare_audio(
        &self,
        fragments: &[Fragment],
        media: &mut File,
        window: &Range<i64>,
    ) -> Result<Option<(AudioWindow, File)>, PrepareError> {
        let Range { start, end } = *window;
        let Some(rate) = fragments.iter().find_map(|f| match f.format {
            Format::Audio {
                rate, priming: 0, ..
            } if f.start < end && f.end > start => Some(i64::from(rate)),
            _ => None,
        }) else {
            return Ok(None);
        };
        let first = mp4::ceil_scale(start, rate, SECOND);
        let samples = (end - start) * rate / SECOND;
        if samples == 0 {
            return Ok(None);
        }
        let last = first + samples;
        let lead = (AAC_SAMPLES - samples % AAC_SAMPLES) % AAC_SAMPLES;
        let packets: Vec<_> = fragments
            .iter()
            .filter_map(|fragment| {
                let Format::Audio {
                    rate: packet_rate,
                    priming,
                    padding,
                } = fragment.format
                else {
                    return None;
                };
                let at = mp4::scale(fragment.start, rate, SECOND);
                (i64::from(packet_rate) == rate && at + 2 * AAC_SAMPLES > first && at < last)
                    .then_some(AudioPacket {
                        fragment,
                        at,
                        priming: i64::from(priming),
                        padding: i64::from(padding),
                    })
            })
            .collect();
        let pcm_bytes = ((lead + samples) * 2) as usize;
        if pcm_bytes as u64 > PCM_LIMIT {
            return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
        }
        let mut pcm = vec![0; pcm_bytes];
        let mut filled = first;
        let mut usable = false;
        let mut contiguous = true;
        let mut generation = None;
        // Restart the AAC decoder across lost packets or source generations.
        // Overlap-add state from before a gap is unrelated to the next run.
        for run in packets.chunk_by(|left, right| {
            left.fragment.generation == right.fragment.generation
                && right.at == left.at + AAC_SAMPLES
        }) {
            let Some(decoded) = self.decode_audio_run(media, run)? else {
                continue;
            };
            let (decoded_packets, _) = decoded.as_chunks::<{ AAC_SAMPLES as usize * 2 }>();
            for (packet, data) in run.iter().zip(decoded_packets) {
                let from = (packet.at + packet.priming).max(first).max(filled);
                let to = (packet.at + AAC_SAMPLES - packet.padding).min(last);
                if from < to {
                    let expected = *generation.get_or_insert(packet.fragment.generation);
                    contiguous &= from == filled && expected == packet.fragment.generation;
                    let target = ((from - first + lead) * 2) as usize;
                    let data =
                        &data[((from - packet.at) * 2) as usize..((to - packet.at) * 2) as usize];
                    pcm[target..target + data.len()].copy_from_slice(data);
                    filled = to;
                    usable = true;
                }
            }
        }
        if !usable {
            return Ok(None);
        }
        self.control.check()?;
        let mut artifact = self.scratch()?;
        artifact.write_all(&pcm)?;
        Ok(Some((
            AudioWindow {
                rate,
                samples,
                lead,
                generation: generation.filter(|_| contiguous && filled == last),
            },
            artifact,
        )))
    }

    fn decode_audio_run(
        &self,
        media: &mut File,
        run: &[AudioPacket<'_>],
    ) -> Result<Option<Vec<u8>>, PrepareError> {
        let coded_bytes: u64 = run.iter().map(|packet| packet.fragment.bytes).sum();
        let decoded_bytes = run.len() as u64 * AAC_SAMPLES as u64 * 2;
        if coded_bytes.saturating_add(decoded_bytes + 1) > PREVIEW_AUDIO_WORK_BYTES {
            return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
        }
        let mut coded = self.scratch()?;
        let decoded = self.scratch()?;
        let mut buffer = [0; 8191];
        for packet in run {
            self.control.check()?;
            let fragment = packet.fragment;
            let data = &mut buffer[..fragment.bytes as usize];
            media.seek(SeekFrom::Start(fragment.offset))?;
            media.read_exact(data)?;
            coded.write_all(data)?;
        }
        let mut decode = self.ffmpeg()?;
        decode.command.args(["-f", "aac", "-i"]);
        decode.input(&coded)?;
        decode.command.args(["-c:a", "pcm_s16le", "-f", "s16le"]);
        decode.output(&decoded)?;
        let result = decode.run(decoded_bytes + 1, [&decoded], &self.control);
        let data = match result {
            Ok(()) => {
                let mut data = Vec::new();
                reader(&decoded)?
                    .take(decoded_bytes + 1)
                    .read_to_end(&mut data)?;
                Some(data)
            }
            Err(PrepareError::Failed(PreviewFailure::Encoding)) => None,
            Err(error) => return Err(error),
        };
        Ok(data.filter(|data| data.len() as u64 == decoded_bytes))
    }

    fn encode(
        &self,
        video: &mp4::PreviewVideo<'_>,
        trigger_ns: i64,
        duration_us: i64,
        source: &File,
        audio: Option<&(AudioWindow, File)>,
        (output, bytes): (&File, u64),
    ) -> Result<(), PrepareError> {
        let mut encode = self.ffmpeg()?;
        encode.command.args(["-f", "mov", "-i"]);
        encode.input(source)?;
        if let Some((window, pcm)) = audio {
            encode.command.args([
                "-f",
                "s16le",
                "-ar",
                &window.rate.to_string(),
                "-ac",
                "1",
                "-i",
            ]);
            encode.input(pcm)?;
        }
        let first_ns = video.first_ns - trigger_ns;
        let filter = format!(
            "trim=start_frame={},settb=1/1000000,setpts=floor(({first_ns}+N*1000000000/{})/1000)",
            video.skip, video.fps,
        );
        // Keep the last in-window picture and shorten its presentation
        // duration when the window ends before the next frame boundary.
        let last_duration = format!(
            "setts=duration=if(eq(N\\,{0})\\,{duration_us}-PTS\\,DURATION)",
            video.frames - 1,
        );
        encode.command.args([
            "-map",
            "0:v:0",
            "-vf",
            &filter,
            "-fps_mode",
            "passthrough",
            "-c:v",
            "libx264",
            "-threads:v",
            "2",
            "-preset",
            "veryfast",
            "-bf",
            "0",
            "-pix_fmt",
            "yuv420p",
            "-b:v",
            "256k",
            "-maxrate",
            "256k",
            "-bufsize",
            "256k",
            "-enc_time_base:v",
            "1/1000000",
            "-video_track_timescale",
            "1000000",
            "-movie_timescale",
            "1000000",
            "-bsf:v",
            &last_duration,
        ]);
        if let Some((window, _)) = audio {
            // AAC emits whole 1024-sample frames. Put the fractional frame
            // before zero so the MP4 edit removes it with encoder priming.
            encode.command.args([
                "-map",
                "1:a:0",
                "-af",
                &format!("asetpts=N-{}", window.lead),
                "-c:a",
                "aac",
                "-b:a",
                "64k",
            ]);
        }
        encode
            .command
            .args(["-movflags", "+faststart", "-f", "mp4"]);
        encode.output(output)?;
        encode.run(bytes, [output], &self.control)
    }

    fn verify_decode(
        &self,
        input: &File,
        bytes: u64,
        frames: i64,
        audio: Option<AudioWindow>,
    ) -> Result<(), PrepareError> {
        let video = self.scratch()?;
        let mut verify = self.ffmpeg()?;
        verify.command.args(["-f", "mov", "-i"]);
        verify.fixed_input(input, bytes)?;
        verify.command.args([
            "-map",
            "0:v:0",
            "-vf",
            "scale=2:2,format=gray",
            "-fps_mode",
            "passthrough",
            "-threads:v",
            "1",
            "-f",
            "rawvideo",
        ]);
        verify.output(&video)?;
        let decoded = if audio.is_some() {
            let decoded = self.scratch()?;
            verify
                .command
                .args(["-map", "0:a:0", "-c:a", "pcm_s16le", "-f", "s16le"]);
            verify.output(&decoded)?;
            Some(decoded)
        } else {
            None
        };
        verify.run(
            DECODE_LIMIT,
            std::iter::once(&video).chain(decoded.as_ref()),
            &self.control,
        )?;
        if video.metadata()?.len() != frames as u64 * 4 {
            return Err(PrepareError::Failed(PreviewFailure::Encoding));
        }
        if let Some((window, decoded)) = audio.zip(decoded)
            && decoded.metadata()?.len() != window.samples as u64 * 2
        {
            return Err(PrepareError::Failed(PreviewFailure::Encoding));
        }
        Ok(())
    }

    fn verify_timing(
        &self,
        input: &File,
        bytes: u64,
        first_us: i64,
        endpoint_us: i64,
        audio: Option<AudioWindow>,
    ) -> Result<(), PrepareError> {
        let report = self.scratch()?;
        let mut probe = Invocation::ffprobe(self.owner, &report)?;
        probe.command.args([
            "-v",
            "error",
            "-max_alloc",
            "134217728",
            "-protocol_whitelist",
            "file,subfile",
            "-f",
            "mov",
            "-show_entries",
            "stream=codec_type,time_base,start_pts,duration_ts",
            "-of",
            "csv=p=0",
        ]);
        probe.fixed_input(input, bytes)?;
        probe.run(PROBE_LIMIT, [&report], &self.control)?;
        let mut text = String::new();
        File::open(alias(&report))?
            .take(PROBE_LIMIT)
            .read_to_string(&mut text)?;
        let video = format!("video,1/1000000,{first_us},{}", endpoint_us - first_us);
        let audio = audio.map(|window| format!("audio,1/{},0,{}", window.rate, window.samples));
        if !text
            .lines()
            .eq(std::iter::once(video.as_str()).chain(audio.as_deref()))
        {
            return Err(PrepareError::Failed(PreviewFailure::Encoding));
        }
        Ok(())
    }
}

fn check_output(file: &File, expected: &Metadata, limit: u64) -> Result<(), PrepareError> {
    let current = file.metadata()?;
    if current.len() == 0 {
        return Err(PrepareError::Failed(PreviewFailure::Encoding));
    }
    if current.len() > limit {
        return Err(PrepareError::Failed(PreviewFailure::PreparationLimit));
    }
    if (current.dev(), current.ino(), current.len())
        != (expected.dev(), expected.ino(), expected.len())
        || (
            current.mtime(),
            current.mtime_nsec(),
            current.ctime(),
            current.ctime_nsec(),
        ) != (
            expected.mtime(),
            expected.mtime_nsec(),
            expected.ctime(),
            expected.ctime_nsec(),
        )
    {
        return Err(PrepareError::Retry(PublicationError::Conflict));
    }
    Ok(())
}

struct AudioPacket<'a> {
    fragment: &'a Fragment,
    at: i64,
    priming: i64,
    padding: i64,
}

#[derive(Clone, Copy)]
struct AudioWindow {
    generation: Option<u64>,
    rate: i64,
    samples: i64,
    lead: i64,
}
