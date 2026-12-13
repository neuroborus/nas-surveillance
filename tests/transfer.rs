use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
        mpsc::{self, Sender},
    },
    thread,
    time::{Duration, Instant},
};

use nas_surveillance::{
    config::Settings,
    delivery::{
        DeliveryAdapter, DeliveryLoop, DeliveryNotice, Dispatch, NoticeOutcome, Operation,
        PartRequest, PayloadError, PreparedPart, PreparedReader, SendOutcome, SourceKind,
        SourceReader, SourceSpan,
    },
    storage::{MediaJobId, MediaStorage, TransferLane, TransferSpool},
    transfer::{
        ArchiveResume, Audio, AuthorizedSource, Cancellation, DeliveryPayload, Part, PartId,
        Payload, PayloadInfo, PayloadKind, Progress, Request, SourceInterval, TransferError,
        Workspace, prepare, prepare_delivery,
    },
};
use sha2::{Digest, Sha256};

const JOB: u64 = 27;
const MIN_CEILING: u64 = 256_000;
const RATE: usize = 48_000;

struct Fixture {
    root: PathBuf,
    spool: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("target");
        fs::create_dir_all(&target).unwrap();
        let root = target.join(format!(
            "transfer-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        let spool = root.join("spool");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&spool)
            .unwrap();
        Self { root, spool }
    }

    fn media(&self, name: &str, duration: &str, size: &str, codec: &str, sound: bool) -> PathBuf {
        let path = self.root.join(name);
        let mut command = ffmpeg();
        command.args([
            "-f",
            "lavfi",
            "-i",
            &format!("testsrc2=size={size}:rate=25"),
        ]);
        if sound {
            command.args([
                "-f",
                "lavfi",
                "-i",
                "aevalsrc=0.6*sin(2*PI*(170*t+75*t*t)):s=48000",
                "-c:a",
                "aac",
                "-b:a",
                "96k",
            ]);
        }
        command.args([
            "-t", duration, "-c:v", codec, "-g", "16", "-bf", "0", "-threads", "2",
        ]);
        if codec == "libx264" {
            command.args(["-crf", "6", "-sc_threshold", "0"]);
        }
        run(command.args(["-movie_timescale", "1000000"]).arg(&path));
        path
    }

    fn workspace(
        &self,
        bytes: u64,
        files: u32,
        expiry: Instant,
        cancel: Cancellation,
    ) -> Workspace {
        Workspace::new(
            File::open(&self.spool).unwrap(),
            bytes,
            files,
            expiry,
            cancel,
        )
    }

    fn reserve(&self) -> Workspace {
        self.workspace(
            1_000_000,
            1,
            Instant::now() + Duration::from_secs(30),
            Cancellation::default(),
        )
    }

    fn export(&self, mut payload: Payload<'_>, name: &str) -> (PayloadInfo, PathBuf) {
        let info = payload.info();
        let path = self.root.join(name);
        let count =
            std::io::copy(&mut payload.reader(), &mut File::create(&path).unwrap()).unwrap();
        assert_eq!(count, info.bytes);
        payload.release();
        assert!(self.temp_sizes().is_empty());
        (info, path)
    }

    fn temp_sizes(&self) -> Vec<u64> {
        fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| {
                let path = entry.ok()?.path();
                let link = fs::read_link(&path).ok()?;
                if !link.starts_with(&self.spool) || link == self.spool {
                    return None;
                }
                fs::metadata(path)
                    .ok()
                    .filter(|metadata| metadata.is_file() && metadata.nlink() == 0)
                    .map(|metadata| metadata.len())
            })
            .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

fn settings(ceiling: u64, timeout: u32) -> Settings {
    Settings::parse(
        &include_str!("../config.example.toml")
            .replace("control = []", "control = [{actor = 1, route = 2}]")
            .replace("delivery_routes = []", "delivery_routes = [2]")
            .replace(
                "video_max_bytes = 45000000",
                &format!("video_max_bytes = {ceiling}"),
            )
            .replace(
                "attempt_timeout_seconds = 120",
                &format!("attempt_timeout_seconds = {timeout}"),
            ),
    )
    .unwrap()
}

fn archive(resume: ArchiveResume) -> Request {
    Request::Archive { job: JOB, resume }
}

fn build<'a>(
    config: &Settings,
    file: &'a File,
    workspace: Workspace,
    request: Request,
) -> Payload<'a> {
    prepare(
        config,
        AuthorizedSource::from_caller_lease(file),
        workspace,
        request,
        |_| {},
    )
    .unwrap()
    .unwrap()
}

fn ffmpeg() -> Command {
    let mut command = Command::new("ffmpeg");
    command.args(["-v", "error", "-nostdin", "-xerror", "-filter_threads", "1"]);
    command
}

fn run(command: &mut Command) -> Output {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "synthetic tool failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn hash(path: &Path) -> Vec<u8> {
    run(Command::new("sha256sum").arg(path)).stdout[..64].to_vec()
}

fn decoded_video(path: &Path) -> Vec<u8> {
    run(ffmpeg().args(["-threads", "2", "-i"]).arg(path).args([
        "-map",
        "0:v:0",
        "-vf",
        "scale=16:16,format=gray",
        "-fps_mode",
        "passthrough",
        "-threads",
        "1",
        "-f",
        "rawvideo",
        "pipe:1",
    ]))
    .stdout
}

fn decoded_audio(path: &Path, duration: Duration) -> Vec<i16> {
    let decoded = run(ffmpeg().arg("-i").arg(path).args([
        "-map",
        "0:a:0",
        "-t",
        &format!("{:.6}", duration.as_secs_f64()),
        "-ar",
        "48000",
        "-ac",
        "1",
        "-f",
        "s16le",
        "pipe:1",
    ]))
    .stdout;
    let (pairs, _) = decoded.as_chunks::<2>();
    pairs.iter().copied().map(i16::from_le_bytes).collect()
}

fn presented_audio_samples(path: &Path) -> usize {
    let output = run(Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "a:0",
            "-show_entries",
            "stream=time_base,duration_ts",
            "-of",
            "csv=p=0",
        ])
        .arg(path));
    let text = std::str::from_utf8(&output.stdout).unwrap().trim_end();
    let (time_base, samples) = text.split_once(',').unwrap();
    assert_eq!(time_base, "1/48000");
    samples.parse().unwrap()
}

fn video_timestamps(path: &Path) -> Vec<f64> {
    let output = run(Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_frames",
            "-show_entries",
            "frame=best_effort_timestamp_time",
            "-of",
            "csv=p=0",
        ])
        .arg(path));
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| line.split(',').next()?.parse().ok())
        .collect()
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn compliant_media_is_borrowed_and_strictly_below_the_ceiling() {
    let fixture = Fixture::new();
    let path = fixture.media("original.mp4", "1.28", "320x180", "libx264", true);
    let initial_hash = hash(&path);
    let mut source = File::open(&path).unwrap();
    let raw = fs::read(&path).unwrap();
    assert!(raw.len() < MIN_CEILING as usize - 8);
    let ceiling = MIN_CEILING as usize;
    let free_size = ceiling - 1 - raw.len();
    let mut append = fs::OpenOptions::new().append(true).open(&path).unwrap();
    append.write_all(&(free_size as u32).to_be_bytes()).unwrap();
    append.write_all(b"free").unwrap();
    append.write_all(&vec![0; free_size - 8]).unwrap();
    let padded = fs::read(&path).unwrap();
    assert_eq!(padded.len(), ceiling - 1);
    source.seek(std::io::SeekFrom::Start(7)).unwrap();

    let config = settings(MIN_CEILING, 30);
    let no_files = || {
        fixture.workspace(
            0,
            0,
            Instant::now() + Duration::from_secs(30),
            Cancellation::default(),
        )
    };
    for request in [archive(ArchiveResume::Start), Request::Clip { job: JOB }] {
        let mut payload = build(&config, &source, no_files(), request);
        assert_eq!(payload.info().kind, PayloadKind::Original);
        assert_eq!(payload.info().audio, Audio::Aac);
        let mut streamed = Vec::new();
        payload.reader().read_to_end(&mut streamed).unwrap();
        assert_eq!(streamed, padded);
        assert!(fixture.temp_sizes().is_empty());
        payload.release();
    }
    assert_eq!(source.stream_position().unwrap(), 7);

    drop(append);
    // A one-byte difference across the ceiling changes whether in-place reuse is allowed.
    let mut original = fs::OpenOptions::new().write(true).open(&path).unwrap();
    original.set_len(raw.len() as u64).unwrap();
    assert_eq!(hash(&path), initial_hash);
    original.seek(std::io::SeekFrom::End(0)).unwrap();
    let free_size = ceiling - raw.len();
    original
        .write_all(&(free_size as u32).to_be_bytes())
        .unwrap();
    original.write_all(b"free").unwrap();
    original.write_all(&vec![0; free_size - 8]).unwrap();
    assert_eq!(original.metadata().unwrap().len(), MIN_CEILING);
    let exact = hash(&path);
    let payload = build(
        &config,
        &source,
        fixture.reserve(),
        Request::Clip { job: JOB },
    );
    let (info, output) = fixture.export(payload, "at-ceiling.mp4");
    assert_eq!(info.kind, PayloadKind::StreamCopy);
    assert!(info.bytes < MIN_CEILING);
    assert_eq!(info.part.interval.end, Duration::from_millis(1280));

    // Clip the last byte of the trailing moov box. The limit must still
    // hold after FFmpeg has written the media data and starts closing MP4.
    let trailer_budget = info.bytes - 1;
    let copied = fs::read(output).unwrap();
    let moov = copied
        .windows(4)
        .rposition(|bytes| bytes == b"moov")
        .unwrap();
    let moov_len = u32::from_be_bytes(copied[moov - 4..moov].try_into().unwrap());
    assert_eq!(moov - 4 + moov_len as usize, copied.len());
    let cancel = Cancellation::default();
    let mut at_trailer = false;
    let request = Request::Clip { job: JOB };
    let outcome = prepare(
        &config,
        AuthorizedSource::from_caller_lease(&source),
        fixture.workspace(
            trailer_budget,
            1,
            Instant::now() + Duration::from_secs(30),
            cancel.clone(),
        ),
        request,
        |progress| {
            if matches!(progress, Progress::OutputLimit { .. }) {
                assert_eq!(fixture.temp_sizes(), vec![trailer_budget]);
                at_trailer = true;
                cancel.cancel();
            }
        },
    );
    assert!(at_trailer);
    assert_eq!(outcome.err(), Some(TransferError::Cancelled));
    assert!(fixture.temp_sizes().is_empty());
    build(&config, &source, fixture.reserve(), request).release();
    assert!(fixture.temp_sizes().is_empty());
    assert_eq!(hash(&path), exact);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn below_ceiling_incompatible_media_is_converted_and_video_only_is_explicit() {
    let fixture = Fixture::new();
    let path = fixture.media("mpeg4.mp4", "1.28", "160x96", "mpeg4", false);
    assert!(fs::metadata(&path).unwrap().len() < MIN_CEILING);
    let source = File::open(&path).unwrap();
    let payload = build(
        &settings(MIN_CEILING, 30),
        &source,
        fixture.reserve(),
        archive(ArchiveResume::Start),
    );
    let (info, encoded) = fixture.export(payload, "encoded.mp4");
    assert_eq!(info.kind, PayloadKind::Reencoded);
    assert_eq!(info.audio, Audio::VideoOnly);
    assert_eq!(decoded_video(&encoded).len(), 32 * 256);
    assert_eq!(video_timestamps(&encoded), video_timestamps(&path));
    let streams = run(Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-show_entries",
            "stream=codec_name",
            "-of",
            "csv=p=0",
        ])
        .arg(encoded));
    assert_eq!(streams.stdout, b"h264\n");
}

fn average_difference(first: &[u8], second: &[u8]) -> f64 {
    assert_eq!(first.len(), second.len());
    first
        .iter()
        .zip(second)
        .map(|(&left, &right)| f64::from(left.abs_diff(right)))
        .sum::<f64>()
        / first.len() as f64
}

fn assert_audio_alignment(source: &[i16], part: &[i16]) {
    assert_eq!(source.len(), part.len());
    const WINDOW: usize = 512;
    // Include both edges of each file. Missing AAC overlap can attenuate the
    // first samples after the join while leaving the timestamps unchanged.
    let tail = source.len() - WINDOW;
    for offset in [0, WINDOW, tail - WINDOW, tail]
        .into_iter()
        .chain((2048..tail).step_by(4800))
    {
        let left = &source[offset..offset + WINDOW];
        let right = &part[offset..offset + WINDOW];
        let sum = |samples: &[i16]| {
            samples
                .iter()
                .map(|&sample| f64::from(sample).powi(2))
                .sum::<f64>()
        };
        let energy = sum(left);
        let cross = left
            .iter()
            .zip(right)
            .map(|(&left, &right)| f64::from(left) * f64::from(right))
            .sum::<f64>();
        let output_energy = sum(right);
        assert!(
            cross / (energy * output_energy).sqrt() > 0.90,
            "audio content shifted at {offset}"
        );
        if offset < 2 * WINDOW || offset >= tail - WINDOW {
            let relative_error = (energy + output_energy - 2.0 * cross) / energy;
            assert!(
                relative_error < 0.15,
                "audio changed at the join: {relative_error}"
            );
        }
    }
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn oversize_archive_parts_decode_and_cover_the_original_in_order() {
    let fixture = Fixture::new();
    let path = fixture.media("archive.mp4", "3.2", "640x360", "libx264", true);
    let initial_hash = hash(&path);
    let source = File::open(&path).unwrap();
    assert!(source.metadata().unwrap().len() > 3 * MIN_CEILING);
    let config = settings(MIN_CEILING, 30);
    let source_video = decoded_video(&path);
    let source_audio = decoded_audio(&path, Duration::from_millis(3200));
    assert_eq!(presented_audio_samples(&path), source_audio.len());
    let source_pts = video_timestamps(&path);
    let mut resume = ArchiveResume::Start;
    let mut end = Duration::ZERO;
    let mut count = 0;
    let mut samples = 0;
    let mut copied = false;
    while let Some(payload) = prepare(
        &config,
        AuthorizedSource::from_caller_lease(&source),
        fixture.reserve(),
        archive(resume),
        |_| {},
    )
    .unwrap()
    {
        let (info, output) = fixture.export(payload, &format!("part-{count}.mp4"));
        assert!(info.bytes < MIN_CEILING);
        assert!(info.bytes > 40_000);
        assert_eq!(info.bytes, fs::metadata(&output).unwrap().len());
        assert_eq!(info.audio, Audio::Aac);
        if info.kind == PayloadKind::StreamCopy {
            assert_eq!(count, 0, "an interior AAC join needs fresh priming");
            copied = true;
        }
        assert_eq!(info.part.id.job, JOB);
        assert_eq!(info.part.id.ordinal, count);
        let interval = info.part.interval;
        assert_eq!(interval.start, end);
        end = interval.end;
        let pts = video_timestamps(&output);
        let expected = source_pts
            .iter()
            .copied()
            .filter(|pts| (interval.start.as_secs_f64()..interval.end.as_secs_f64()).contains(pts))
            .map(|pts| pts - interval.start.as_secs_f64())
            .collect::<Vec<_>>();
        assert_eq!(pts.len(), expected.len());
        assert!(
            pts.iter()
                .zip(expected)
                .all(|(actual, expected)| (actual - expected).abs() <= 0.000002)
        );
        let first = interval.start.as_millis() as usize / 40;
        let last = interval.end.as_millis() as usize / 40;
        assert!(
            average_difference(
                &source_video[first * 256..last * 256],
                &decoded_video(&output)
            ) < 3.0
        );
        let first = interval.start.as_micros() as usize * RATE / 1_000_000;
        let last = interval.end.as_micros() as usize * RATE / 1_000_000;
        assert_eq!(first, samples);
        let audio = decoded_audio(&output, interval.end - interval.start);
        assert_eq!(presented_audio_samples(&output), audio.len());
        assert_audio_alignment(&source_audio[first..last], &audio);
        samples += audio.len();
        count += 1;
        assert!(count <= 10);
        resume = ArchiveResume::Confirmed(info.part);
    }
    assert!(copied, "verified keyframes should permit stream copy");
    assert!(count > 1);
    assert_eq!(end, Duration::from_millis(3200));
    assert_eq!(samples, 3200 * RATE / 1000);
    assert_eq!(hash(&path), initial_hash);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn unconfirmed_part_is_regenerated_before_the_caller_advances() {
    let fixture = Fixture::new();
    let fresh = Fixture::new();
    let path = fixture.media("archive.mp4", "3.2", "640x360", "libx264", true);
    let source = File::open(&path).unwrap();
    let config = settings(MIN_CEILING, 30);

    let payload = build(
        &config,
        &source,
        fixture.reserve(),
        archive(ArchiveResume::Start),
    );
    let recorded = payload.info().part;
    drop(payload);
    assert!(fixture.temp_sizes().is_empty());

    let payload = build(
        &config,
        &source,
        fresh.reserve(),
        archive(ArchiveResume::Unconfirmed(recorded)),
    );
    assert_eq!(payload.info().part, recorded);
    payload.release();

    let payload = build(
        &config,
        &source,
        fresh.reserve(),
        archive(ArchiveResume::Confirmed(recorded)),
    );
    assert_eq!(payload.info().part.id.ordinal, recorded.id.ordinal + 1);
    assert_eq!(payload.info().part.interval.start, recorded.interval.end);
    payload.release();
    let tight = fresh.workspace(
        1024,
        1,
        Instant::now() + Duration::from_secs(30),
        Cancellation::default(),
    );
    let mut limited = 0;
    let outcome = prepare(
        &config,
        AuthorizedSource::from_caller_lease(&source),
        tight,
        archive(ArchiveResume::Unconfirmed(recorded)),
        |progress| {
            if progress == (Progress::OutputLimit { id: recorded.id }) {
                limited += 1;
                let sizes = fresh.temp_sizes();
                assert!(!sizes.is_empty() && sizes.iter().all(|&size| size <= 1024));
            }
        },
    );
    assert_eq!(
        outcome.err(),
        Some(TransferError::RecordedIntervalDoesNotFit)
    );
    assert!(limited >= 1);
    assert!(fresh.temp_sizes().is_empty());
    assert_eq!(fs::read_dir(&fresh.spool).unwrap().count(), 0);

    let foreign = Part {
        id: PartId {
            job: JOB + 1,
            ..recorded.id
        },
        ..recorded
    };
    let outcome = prepare(
        &config,
        AuthorizedSource::from_caller_lease(&source),
        fresh.reserve(),
        archive(ArchiveResume::Confirmed(foreign)),
        |_| {},
    );
    assert_eq!(outcome.err(), Some(TransferError::InvalidPart));
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn edited_video_tail_preserves_the_five_second_clip_and_audio_lead() {
    let fixture = Fixture::new();
    let path = fixture.root.join("edited-tail.mp4");
    // Reproduce the preview writer's leading empty edit and 178 μs last sample.
    run(ffmpeg()
        .args([
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=128x96:rate=15",
            "-f",
            "lavfi",
            "-i",
            "sine=sample_rate=48000",
            "-map",
            "0:v",
            "-map",
            "1:a",
            "-vf",
            "settb=1/1000000,setpts=floor(66489+N*1000000/15)",
            "-fps_mode",
            "passthrough",
            "-enc_time_base:v",
            "1/1000000",
            "-c:v",
            "libx264",
            "-bf",
            "0",
            "-threads",
            "2",
            "-c:a",
            "aac",
            "-bsf:v",
            "setts=duration=if(eq(N\\,74)\\,5000000-PTS\\,DURATION)",
            "-t",
            "5",
            "-movie_timescale",
            "1000000",
            "-video_track_timescale",
            "1000000",
        ])
        .arg(&path));
    let version = run(Command::new("ffprobe").arg("-version"));
    let version = String::from_utf8(version.stdout).unwrap();
    let version = version.split_whitespace().nth(2).unwrap();
    if version.starts_with("6.1.1") || version.starts_with("8.0.1") {
        let frames = run(Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-select_streams",
                "v:0",
                "-show_frames",
                "-show_entries",
                "frame=best_effort_timestamp_time,pkt_duration_time,duration_time",
                "-of",
                "compact",
            ])
            .arg(&path));
        let frames = std::str::from_utf8(&frames.stdout).unwrap();
        let tail = frames
            .lines()
            .rfind(|line| line.starts_with("frame|"))
            .unwrap();
        assert!(tail.contains("|best_effort_timestamp_time=4.999822"));
        let duration = tail
            .split('|')
            .find_map(|field| field.strip_prefix("duration_time="))
            .or_else(|| {
                tail.split('|')
                    .find_map(|field| field.strip_prefix("pkt_duration_time="))
            });
        if version.starts_with("6.1.1") {
            assert!(matches!(duration, None | Some("N/A")), "{tail}");
        } else {
            assert_eq!(duration, Some("0.000178"));
        }
    }
    let source = File::open(&path).unwrap();
    let payload = build(
        &settings(MIN_CEILING, 30),
        &source,
        fixture.reserve(),
        Request::Clip { job: JOB },
    );
    let (info, output) = fixture.export(payload, "edited-tail-upload.mp4");
    assert_eq!(info.kind, PayloadKind::Original);
    assert_eq!(info.audio, Audio::Aac);
    assert_eq!(info.part.interval.start, Duration::ZERO);
    assert_eq!(info.part.interval.end, Duration::from_secs(5));
    assert_eq!(hash(&path), hash(&output));
    let video = video_timestamps(&output);
    assert_eq!(video.len(), 75);
    assert_eq!(video.first(), Some(&0.066489));
    assert_eq!(video.last(), Some(&4.999822));
    assert_eq!(presented_audio_samples(&output), 5 * RATE);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn oversize_clip_keeps_the_entire_window_in_one_payload_or_fails() {
    let fixture = Fixture::new();
    let path = fixture.media("clip.mp4", "5", "640x360", "libx264", true);
    let source = File::open(&path).unwrap();
    let config = settings(MIN_CEILING, 30);
    let original = hash(&path);
    assert!(source.metadata().unwrap().len() > MIN_CEILING);
    let request = Request::Clip { job: JOB };
    let payload = build(&config, &source, fixture.reserve(), request);
    let (info, output) = fixture.export(payload, "clip-upload.mp4");
    assert_eq!(info.kind, PayloadKind::Reencoded);
    assert_eq!(info.part.interval.start, Duration::ZERO);
    let duration = Duration::from_secs(5);
    assert_eq!(info.part.interval.end, duration);
    assert!(info.bytes < MIN_CEILING);
    assert_eq!(video_timestamps(&output), video_timestamps(&path));
    assert!(average_difference(&decoded_video(&path), &decoded_video(&output)) < 3.0);
    assert_audio_alignment(
        &decoded_audio(&path, duration),
        &decoded_audio(&output, duration),
    );
    let tight = fixture.workspace(
        6000,
        1,
        Instant::now() + Duration::from_secs(30),
        Cancellation::default(),
    );
    let outcome = prepare(
        &config,
        AuthorizedSource::from_caller_lease(&source),
        tight,
        request,
        |_| {},
    );
    assert_eq!(outcome.err(), Some(TransferError::WindowDoesNotFit));
    let no_files = fixture.workspace(
        MIN_CEILING,
        0,
        Instant::now() + Duration::from_secs(30),
        Cancellation::default(),
    );
    let outcome = prepare(
        &config,
        AuthorizedSource::from_caller_lease(&source),
        no_files,
        request,
        |progress| assert_eq!(progress, Progress::Inspecting),
    );
    assert_eq!(outcome.err(), Some(TransferError::WorkspaceLimit));
    assert!(fixture.temp_sizes().is_empty());
    assert_eq!(hash(&path), original);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn malformed_and_external_reference_inputs_are_rejected() {
    let fixture = Fixture::new();
    let path = fixture.media("original.mp4", "1.28", "160x96", "libx264", true);
    let valid = fs::read(&path).unwrap();
    let mut bad_frames = valid.clone();
    let data = valid.windows(4).position(|bytes| bytes == b"mdat").unwrap() + 4;
    bad_frames[data..data + 8192].fill(0xff);
    let mut external = Vec::new();
    for (offset, _) in valid
        .windows(4)
        .enumerate()
        .filter(|&(_, bytes)| bytes == b"url ")
    {
        assert_eq!(&valid[offset + 4..offset + 8], &[0, 0, 0, 1]);
        let mut reference = valid.clone();
        reference[offset + 7] = 0;
        external.push(reference);
    }
    assert_eq!(external.len(), 2);
    let mut malformed_descriptions = Vec::new();
    for codec in [b"avc1", b"mp4a"] {
        let description = valid.windows(4).rposition(|bytes| bytes == codec).unwrap();
        assert_eq!(&valid[description + 10..description + 12], &[0, 1]);
        for index in [0, 2] {
            let mut invalid = valid.clone();
            invalid[description + 11] = index;
            malformed_descriptions.push(invalid);
        }
    }
    let mut bad_count = valid.clone();
    let stsd = valid.windows(4).position(|bytes| bytes == b"stsd").unwrap();
    assert_eq!(&valid[stsd + 8..stsd + 12], &[0, 0, 0, 1]);
    bad_count[stsd + 11] = 2;
    malformed_descriptions.push(bad_count);
    let mut bad_version = valid.clone();
    bad_version[stsd + 4] = 1;
    malformed_descriptions.push(bad_version);
    let chunk_tables = valid
        .windows(4)
        .enumerate()
        .filter(|&(_, bytes)| bytes == b"stsc");
    assert_eq!(chunk_tables.clone().count(), 2);
    for (offset, _) in chunk_tables {
        assert_eq!(&valid[offset + 20..offset + 24], &[0, 0, 0, 1]);
        for index in [0, 2] {
            let mut invalid = valid.clone();
            invalid[offset + 23] = index;
            malformed_descriptions.push(invalid);
        }
    }

    for (bytes, error) in [
        (
            b"private malformed contents".as_slice(),
            TransferError::MalformedMedia,
        ),
        (&valid[..valid.len() - 10], TransferError::MalformedMedia),
        (&bad_frames, TransferError::MalformedMedia),
    ]
    .into_iter()
    .chain(
        external
            .iter()
            .map(|bytes| (bytes.as_slice(), TransferError::UnsupportedMedia)),
    )
    .chain(
        malformed_descriptions
            .iter()
            .map(|bytes| (bytes.as_slice(), TransferError::MalformedMedia)),
    ) {
        let bad = fixture.root.join("private-malformed.mp4");
        fs::write(&bad, bytes).unwrap();
        let source = File::open(&bad).unwrap();
        let outcome = prepare(
            &settings(MIN_CEILING, 30),
            AuthorizedSource::from_caller_lease(&source),
            fixture.reserve(),
            archive(ArchiveResume::Start),
            |_| {},
        );
        assert_eq!(outcome.err(), Some(error));
        assert_eq!(error.to_string(), format!("{error:?}"));
        assert!(fixture.temp_sizes().is_empty());
    }
    build(
        &settings(MIN_CEILING, 30),
        &File::open(&path).unwrap(),
        fixture.reserve(),
        archive(ArchiveResume::Start),
    )
    .release();
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn fragmented_mp4_is_rejected_before_borrowing() {
    let fixture = Fixture::new();
    let path = fixture.root.join("fragmented.mp4");
    run(ffmpeg()
        .args([
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=160x96:rate=25:duration=1",
            "-c:v",
            "libx264",
            "-threads",
            "2",
            "-movflags",
            "empty_moov+frag_keyframe",
        ])
        .arg(&path));
    assert_eq!(decoded_video(&path).len(), 25 * 256);
    let source = File::open(&path).unwrap();
    let result = prepare(
        &settings(MIN_CEILING, 30),
        AuthorizedSource::from_caller_lease(&source),
        fixture.reserve(),
        Request::Clip { job: JOB },
        |_| {},
    );
    assert_eq!(result.err(), Some(TransferError::UnsupportedMedia));
    assert!(fixture.temp_sizes().is_empty());
}

fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for transfer");
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn handed_off_payload_stops_streaming_and_cleans_up_without_release() {
    let fixture = Fixture::new();
    let path = fixture.media("mpeg4.mp4", "1.28", "160x96", "mpeg4", false);
    let original = hash(&path);
    let source = File::open(&path).unwrap();
    let config = settings(MIN_CEILING, 30);
    let request = Request::Clip { job: JOB };
    for expires in [false, true] {
        let signal = Cancellation::default();
        let expiry = Instant::now() + Duration::from_secs(if expires { 2 } else { 20 });
        let workspace = fixture.workspace(MIN_CEILING, 1, expiry, signal.clone());
        let mut payload = build(&config, &source, workspace, request);
        assert!(payload.info().bytes > 4096);
        assert_eq!(fixture.temp_sizes(), vec![payload.info().bytes]);
        let result = prepare(
            &config,
            AuthorizedSource::from_caller_lease(&source),
            fixture.reserve(),
            request,
            |_| {},
        );
        assert_eq!(result.err(), Some(TransferError::Workspace));

        let mut reader = payload.reader();
        let mut buffer = [0; 4096];
        assert_eq!(reader.read_chunk(&mut buffer).unwrap(), buffer.len());
        let expected = if expires {
            thread::sleep(expiry.saturating_duration_since(Instant::now()));
            TransferError::Expired
        } else {
            signal.cancel();
            TransferError::Cancelled
        };
        assert_eq!(reader.read_chunk(&mut buffer), Err(expected));
        wait_for(|| fixture.temp_sizes().is_empty());
        // Lease cleanup releases the workspace even while the old payload exists.
        wait_for(|| {
            match prepare(
                &config,
                AuthorizedSource::from_caller_lease(&source),
                fixture.reserve(),
                request,
                |_| {},
            ) {
                Ok(Some(replacement)) => {
                    replacement.release();
                    true
                }
                Err(TransferError::Workspace) => false,
                result => panic!("unexpected workspace reuse result: {:?}", result.err()),
            }
        });
        assert_eq!(reader.read_chunk(&mut buffer), Err(expected));
    }
    assert_eq!(hash(&path), original);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn interruption_reaps_an_active_tool_and_removes_its_candidate() {
    let fixture = Fixture::new();
    let path = fixture.media("large.mp4", "3.2", "1280x720", "libx264", true);
    let original = hash(&path);
    let source = File::open(&path).unwrap();
    for error in [
        TransferError::Cancelled,
        TransferError::Expired,
        TransferError::TimedOut,
    ] {
        let config = settings(
            MIN_CEILING,
            if error == TransferError::TimedOut {
                4
            } else {
                20
            },
        );
        let signal = Cancellation::default();
        let workspace = fixture.workspace(
            MIN_CEILING,
            1,
            Instant::now()
                + Duration::from_secs(if error == TransferError::Expired {
                    4
                } else {
                    20
                }),
            signal.clone(),
        );
        let (progress_tx, progress_rx) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let mut first = true;
                prepare(
                    &config,
                    AuthorizedSource::from_caller_lease(&source),
                    workspace,
                    Request::Clip { job: JOB },
                    |progress| {
                        if first && matches!(progress, Progress::Preparing { .. }) {
                            first = false;
                            let task = fs::read_link("/proc/thread-self").unwrap();
                            progress_tx
                                .send(Path::new("/proc").join(task).join("children"))
                                .unwrap();
                        }
                    },
                )
            });
            let children = progress_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            let mut stopped = None;
            wait_for(|| {
                let Ok(list) = fs::read_to_string(&children) else {
                    return false;
                };
                let Some(pid) = list
                    .split_whitespace()
                    .next()
                    .and_then(|pid| pid.parse::<i32>().ok())
                else {
                    return false;
                };
                let process = Path::new("/proc").join(pid.to_string());
                // Wait for exec so a stopped child cannot block Command::spawn.
                let executing = fs::read_to_string(process.join("comm"))
                    .is_ok_and(|name| name.trim_end() == "ffmpeg");
                let owns_candidate = fs::read_link(process.join("fd/1"))
                    .is_ok_and(|link| link.starts_with(&fixture.spool));
                // SAFETY: this PID belongs to the preparation thread's child.
                if executing && owns_candidate && unsafe { libc::kill(pid, libc::SIGSTOP) } == 0 {
                    stopped = Some((pid, process));
                }
                stopped.is_some()
            });
            let (pid, process) = stopped.unwrap();
            if error == TransferError::Cancelled {
                signal.cancel();
            }
            let deadline = Instant::now() + Duration::from_secs(6);
            while !worker.is_finished() {
                if Instant::now() >= deadline {
                    // SAFETY: resume the stopped test child if reaping regresses,
                    // so the scoped test can fail without leaving it suspended.
                    unsafe { libc::kill(pid, libc::SIGCONT) };
                    panic!("preparation did not interrupt the stopped child");
                }
                thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(worker.join().unwrap().err(), Some(error));
            assert!(!process.exists());
        });
        assert!(fixture.temp_sizes().is_empty());
        assert_eq!(fs::read_dir(&fixture.spool).unwrap().count(), 0);
        // The next reservation succeeds as soon as the interrupted call returns.
        let result = prepare(
            &config,
            AuthorizedSource::from_caller_lease(&source),
            fixture.workspace(
                0,
                0,
                Instant::now() + Duration::from_secs(5),
                Cancellation::default(),
            ),
            Request::Clip { job: JOB },
            |_| {},
        );
        assert_eq!(result.err(), Some(TransferError::WorkspaceLimit));
    }
    assert_eq!(hash(&path), original);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn non_keyframe_archive_join_keeps_video_and_audio_aligned() {
    let fixture = Fixture::new();
    let path = fixture.media("archive.mp4", "3.2", "640x360", "libx264", true);
    let source = File::open(&path).unwrap();
    let config = settings(MIN_CEILING, 30);
    let source_video = decoded_video(&path);
    let source_audio = decoded_audio(&path, Duration::from_millis(3200));
    let reserve = || {
        fixture.workspace(
            112_000,
            1,
            Instant::now() + Duration::from_secs(30),
            Cancellation::default(),
        )
    };
    let mut resume = ArchiveResume::Start;
    let mut end = Duration::ZERO;
    for ordinal in 0..2 {
        let payload = build(&config, &source, reserve(), archive(resume));
        let (info, output) = fixture.export(payload, &format!("non-key-{ordinal}.mp4"));
        assert_eq!(info.kind, PayloadKind::Reencoded);
        assert_eq!(info.part.id.ordinal, ordinal);
        let interval = info.part.interval;
        assert_eq!(interval.start, end);
        end = interval.end;
        assert!(end < Duration::from_millis(1280));
        let first = interval.start.as_millis() as usize / 40;
        let last = interval.end.as_millis() as usize / 40;
        assert!(
            average_difference(
                &source_video[first * 256..last * 256],
                &decoded_video(&output)
            ) < 3.0
        );
        let first = interval.start.as_micros() as usize * RATE / 1_000_000;
        let last = interval.end.as_micros() as usize * RATE / 1_000_000;
        assert_audio_alignment(
            &source_audio[first..last],
            &decoded_audio(&output, interval.end - interval.start),
        );
        resume = ArchiveResume::Confirmed(info.part);
    }
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn audio_dropout_keeps_alignment_and_reports_video_only_intervals() {
    let fixture = Fixture::new();
    let path = fixture.root.join("dropout.mp4");
    run(ffmpeg()
        .args([
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=160x96:rate=25",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=210:sample_rate=48000",
            "-af",
            r"atrim=end_sample=79872,asetnsamples=n=1024:p=0,asetpts=PTS+if(gte(N\,24576)\,43008\,0)",
            "-t",
            "2.56",
            "-c:v",
            "mpeg4",
            "-c:a",
            "aac",
            "-movie_timescale",
            "1000000",
        ])
        .arg(&path));
    assert_eq!(presented_audio_samples(&path), 122_880);
    let frames = run(Command::new("ffprobe")
        .args([
            "-v",
            "error",
            "-select_streams",
            "a:0",
            "-show_frames",
            "-show_entries",
            "frame=best_effort_timestamp,nb_samples",
            "-of",
            "csv=p=0",
        ])
        .arg(&path));
    let frames = std::str::from_utf8(&frames.stdout).unwrap();
    assert_eq!(frames.lines().count(), 78);
    let mut end = 0;
    let mut gaps = Vec::new();
    for frame in frames.lines() {
        let (start, samples) = frame.split_once(',').unwrap();
        let start = start.parse::<usize>().unwrap();
        let samples = samples.parse::<usize>().unwrap();
        assert!(start >= end, "overlapping source audio at sample {start}");
        if start > end {
            gaps.push(end..start);
        }
        end = start + samples;
    }
    assert_eq!(gaps.len(), 1);
    assert_eq!(gaps[0], 24_576..67_584);
    assert_eq!(end, 122_880);

    let source = File::open(&path).unwrap();
    let config = settings(MIN_CEILING, 30);
    let request = Request::Clip { job: JOB };
    let (info, clip) = fixture.export(
        build(&config, &source, fixture.reserve(), request),
        "full.mp4",
    );
    assert_eq!(info.audio, Audio::Aac);
    assert_eq!(info.part.interval.end, Duration::from_millis(2560));
    assert_eq!(video_timestamps(&clip), video_timestamps(&path));
    let audio = decoded_audio(&clip, info.part.interval.end);
    let peak = |range: std::ops::Range<usize>| {
        audio[range]
            .iter()
            .map(|sample| sample.unsigned_abs())
            .max()
            .unwrap()
    };
    assert!(peak(9600..19_200) > 2000);
    assert!(peak(32_000..57_600) < 30);
    assert!(peak(78_000..96_000) > 2000);

    let interval = SourceInterval {
        start: Duration::from_millis(640),
        end: Duration::from_millis(1280),
    };
    let part = Part {
        id: PartId {
            job: JOB,
            ordinal: 1,
        },
        interval,
    };
    let payload = build(
        &config,
        &source,
        fixture.reserve(),
        archive(ArchiveResume::Unconfirmed(part)),
    );
    assert_eq!(payload.info().part, part);
    assert_eq!(payload.info().audio, Audio::VideoOnly);
    let (_, part) = fixture.export(payload, "silent-part.mp4");
    assert_eq!(decoded_video(&part).len(), 16 * 256);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn submillisecond_audio_dropouts_keep_the_exact_sample_timeline() {
    let fixture = Fixture::new();
    let config = settings(MIN_CEILING, 30);
    let duration = Duration::from_millis(1280);
    const GAP_START: usize = 32768;
    const SAMPLES: usize = 61440;
    for gap in [1, 10] {
        let path = fixture.root.join(format!("dropout-{gap}.mp4"));
        // ALAC preserves the PCM and a 4096-sample frame boundary at the
        // gap. Taper around it so AAC ringing does not mask the silence.
        let audio = format!(
            "aevalsrc=0.45*sin(2*PI*(2400*t+950*t*t))*clip((abs(n-{GAP_START})-512)/128\\,0\\,1):s={RATE}"
        );
        let timing = format!(
            "atrim=end_sample={},asetnsamples=n=4096:p=0,asetpts=PTS+if(gte(N\\,{GAP_START})\\,{gap}\\,0)",
            SAMPLES - gap,
        );
        run(ffmpeg()
            .args([
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=160x96:rate=25:duration=1.28",
                "-f",
                "lavfi",
                "-i",
                &audio,
                "-af",
                &timing,
                "-c:v",
                "mpeg4",
                "-threads",
                "2",
                "-c:a",
                "alac",
                "-movie_timescale",
                "1000000",
            ])
            .arg(&path));
        let original = hash(&path);
        assert_eq!(presented_audio_samples(&path), SAMPLES);
        let mut expected = decoded_audio(&path, duration);
        assert_eq!(expected.len(), SAMPLES - gap);
        expected.splice(GAP_START..GAP_START, std::iter::repeat_n(0, gap));

        let source = File::open(&path).unwrap();
        let (info, output) = fixture.export(
            build(
                &config,
                &source,
                fixture.reserve(),
                Request::Clip { job: JOB },
            ),
            &format!("upload-{gap}.mp4"),
        );
        assert_eq!(info.kind, PayloadKind::Reencoded);
        assert_eq!(info.audio, Audio::Aac);
        assert_eq!(info.part.interval.end, duration);
        assert_eq!(presented_audio_samples(&output), SAMPLES);
        let actual = decoded_audio(&output, duration);
        let filled = &actual[GAP_START..GAP_START + gap];
        assert!(
            filled.iter().all(|sample| sample.unsigned_abs() < 500),
            "{filled:?}"
        );
        assert_audio_alignment(&expected, &actual);
        assert_eq!(hash(&path), original);
    }
}

struct ReservedArchive {
    storage: Arc<Mutex<MediaStorage>>,
    spool: TransferSpool,
    job: MediaJobId,
    spool_margin: u64,
    pressure: bool,
    described: Mutex<Vec<SourceSpan>>,
    expected_hash: Mutex<Option<[u8; 32]>>,
    result: Sender<Result<u64, PayloadError>>,
}

impl DeliveryAdapter for ReservedArchive {
    type Payload = DeliveryPayload;

    fn prepare(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        ceiling: u64,
        _: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        assert_eq!(source.job(), self.job);
        assert_eq!(source.kind(), SourceKind::Archive);
        match request {
            PartRequest::Describe { ordinal, previous } => {
                let described = self.described.lock().unwrap();
                assert_eq!(ordinal, described.len() as u64);
                assert_eq!(previous, described.last().copied());
            }
            PartRequest::Regenerate { part, expected } => {
                assert_eq!(part.job, self.job);
                assert_eq!(part.ordinal, 0);
                let described = self.described.lock().unwrap();
                assert!(described.len() > 1);
                assert_eq!(described[0], expected.source);
                assert_eq!(described.last().unwrap().end, 3_200_000);
                *self.expected_hash.lock().unwrap() = Some(expected.sha256);
                // Leave exactly the full preparation budget available.
                let mut store = self.storage.lock().unwrap();
                let writer = store.begin_spool(None).unwrap();
                drop(store.grow(writer, self.spool_margin, 0).unwrap());
            }
        }

        let prepared = prepare_delivery(source, request, ceiling, &self.spool);
        if self.pressure {
            assert!(matches!(request, PartRequest::Describe { ordinal: 0, .. }));
            assert_eq!(prepared.as_ref().err(), Some(&PayloadError::Admission));
            self.result.send(Err(PayloadError::Admission)).unwrap();
        } else {
            let part = prepared.as_ref().unwrap();
            assert!(part.payload.info().bytes < ceiling);
            assert_eq!(part.payload.info().source_end, Duration::from_millis(3200));
            if let PartRequest::Describe { previous, .. } = request {
                assert_eq!(part.source.start, previous.map_or(0, |span| span.end));
                assert_eq!(part.last, part.source.end == 3_200_000);
                self.described.lock().unwrap().push(part.source);
            }
        }
        prepared
    }

    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Self::Payload>>,
        _: &Operation,
    ) -> SendOutcome {
        assert_eq!(dispatch.part().job, self.job);
        assert_eq!(dispatch.part().ordinal, 0);
        let info = dispatch.prepared_payload().info();
        assert_eq!(info.bytes, dispatch.byte_len());
        let mut hash = Sha256::new();
        let bytes = io::copy(dispatch, &mut hash).unwrap();
        assert_eq!(bytes, info.bytes);
        let actual: [u8; 32] = hash.finalize().into();
        assert_eq!(Some(actual), *self.expected_hash.lock().unwrap());
        self.result.send(Ok(bytes)).unwrap();
        SendOutcome::Rejected
    }

    fn notify(&self, _: DeliveryNotice, _: &Operation) -> NoticeOutcome {
        NoticeOutcome::Delivered
    }
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn automatic_archive_regenerates_with_a_fixed_spool_budget() {
    let fixture = Fixture::new();
    let media = fixture.media("automatic.mp4", "3.2", "640x360", "libx264", true);
    let initial_hash = hash(&media);
    let len = fs::metadata(&media).unwrap().len();
    assert!(len > MIN_CEILING);

    let spool_cap = 7 * 1_048_576 + 2 * MIN_CEILING;
    // At the minimum cap an archive reserves one preview slot, plus
    // the capture allowance. Each transfer reserves ceiling minus one.
    let spool_margin = 2;
    let settings = Settings::parse(
        &include_str!("../config.example.toml")
            .replace("/data/", &format!("{}/", fixture.root.display()))
            .replace("control = []", "control = [{actor = 1, route = 2}]")
            .replace("delivery_routes = []", "delivery_routes = [2]")
            .replace(
                "min_archive_free_bytes = 10000000000",
                "min_archive_free_bytes = 1",
            )
            .replace(
                "spool_bytes = 536870912",
                &format!("spool_bytes = {spool_cap}"),
            )
            .replace(
                "video_max_bytes = 45000000",
                &format!("video_max_bytes = {MIN_CEILING}"),
            ),
    )
    .unwrap();
    let now = 1_000;
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(now).unwrap();
    let id = store.begin_archive(event).unwrap();
    let mut grant = store.grow(id, 1, len).unwrap();
    io::copy(
        &mut File::open(media).unwrap(),
        grant.output.as_mut().unwrap(),
    )
    .unwrap();
    drop(grant);
    store.publish(id, now, &[]).unwrap();
    store.fail_preview(event.incident).unwrap();
    let job = store.automatic_jobs_after_at(id, None, now).unwrap()[0].0;
    let original = fixture.root.join("recordings").join(event.archive_name());
    assert_eq!(hash(&original), initial_hash);
    let blocked = store.begin_spool(None).unwrap();
    drop(store.grow(blocked, spool_margin + 1, 0).unwrap());

    let workspaces = fixture.spool.join("transfer-workspaces");
    let spool = store.transfer_spool();
    let store = Arc::new(Mutex::new(store));
    let run = |time, pressure| {
        let (result, observed) = mpsc::channel();
        let adapter = ReservedArchive {
            storage: Arc::clone(&store),
            spool: spool.clone(),
            job,
            spool_margin,
            pressure,
            described: Mutex::default(),
            expected_hash: Mutex::default(),
            result,
        };
        let delivery =
            DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || Ok(time)).unwrap();
        let handle = delivery.handle();
        let worker = thread::spawn(move || delivery.run());
        let result = observed.recv_timeout(Duration::from_secs(30));
        handle.stop();
        worker.join().unwrap().unwrap();
        result.unwrap()
    };

    assert_eq!(run(now, true), Err(PayloadError::Admission));
    assert!(!workspaces.exists());
    let retry = {
        let mut store = store.lock().unwrap();
        store.retire_at(blocked, now).unwrap();
        store.delivery_status(job).unwrap().retry_at_ms.unwrap()
    };
    assert!((1..MIN_CEILING).contains(&run(retry, false).unwrap()));
    assert_eq!(fs::read_dir(&workspaces).unwrap().count(), 0);
    drop(
        spool
            .reserve(
                TransferLane::Archive,
                Instant::now() + Duration::from_secs(5),
                Cancellation::default(),
            )
            .unwrap(),
    );
    assert_eq!(fs::read_dir(workspaces).unwrap().count(), 0);
    assert_eq!(hash(&original), initial_hash);
}
