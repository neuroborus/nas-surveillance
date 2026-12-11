use std::{
    io, thread,
    time::{Duration, Instant},
};

use nas_surveillance::{
    camera::{
        Capture, CaptureError, CaptureEvent, CaptureSession, Codec, EventKind, Gap, RandomAccess,
        Source, SourceFailure, SyntheticInput, SyntheticTrack, SyntheticVaapi, SyntheticVideoCuts,
        TrackState, UnitInfo, VideoEncoder,
    },
    detection::Detector,
};

#[path = "fixtures/media.rs"]
mod media;

use media::{read, seconds, settings, tool};

fn wait_for(session: &CaptureSession, timeout: Duration, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !ready() {
        assert!(
            Instant::now() < deadline,
            "capture timed out at {:?}",
            session.status()
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn events(session: &CaptureSession) -> Vec<CaptureEvent> {
    std::iter::from_fn(|| session.take_event()).collect()
}

fn notified(events: &[CaptureEvent], source: Source, kind: EventKind) -> bool {
    events
        .iter()
        .any(|event| event.source == source && event.kind == kind)
}

struct Unit {
    info: UnitInfo,
    bytes: Vec<u8>,
}

fn take(session: &CaptureSession) -> Vec<Unit> {
    std::iter::from_fn(|| session.take_unit())
        .map(|lease| Unit {
            info: lease.info(),
            bytes: read(&lease),
        })
        .collect()
}

fn video(unit: &Unit, segment_seconds: u32) -> Vec<(f64, bool)> {
    let Codec::H264 {
        format,
        boundary,
        frames,
    } = unit.info.codec
    else {
        panic!("expected video");
    };
    assert_eq!(boundary, RandomAccess::ClosedIdr);
    let fps = f64::from(format.frames_per_second);
    let start = unit.info.timing.presentation_ns as f64 / 1e9;
    assert_eq!(unit.info.timing.decode_ns, unit.info.timing.presentation_ns);
    let probe = tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-f",
            "mpegts",
            "-show_entries",
            "packet=pts_time,dts_time,flags:stream=codec_name,width,height",
            "-of",
            "compact=p=1:nk=0",
            "pipe:0",
        ],
        &unit.bytes,
    );
    let probe = String::from_utf8(probe).unwrap();
    let packets: Vec<_> = probe
        .lines()
        .filter(|line| line.starts_with("packet|"))
        .collect();
    assert_eq!(packets.len(), frames as usize, "{probe}");
    let streams: Vec<_> = probe
        .lines()
        .filter(|line| line.starts_with("stream|"))
        .collect();
    assert_eq!(streams.len(), 1, "{probe}");
    assert!(
        streams[0].contains("codec_name=h264")
            && streams[0].contains(&format!("width={}|height={}", format.width, format.height)),
        "{probe}"
    );
    let mut measured = Vec::new();
    for (index, line) in packets.iter().enumerate() {
        let value = |field: &str| {
            line.split('|')
                .find_map(|value| value.strip_prefix(field))
                .unwrap()
        };
        let pts: f64 = value("pts_time=").parse().unwrap();
        let dts: f64 = value("dts_time=").parse().unwrap();
        assert!((pts - dts).abs() < 0.00002, "{line}");
        assert!((pts - start - index as f64 / fps).abs() < 0.00002, "{line}");
        assert_eq!(value("flags=").contains('K'), index == 0, "{line}");
        measured.push(pts);
    }
    let duration = measured.last().unwrap() - measured[0] + 1.0 / fps;
    assert!((unit.info.timing.playable_duration.as_secs_f64() - duration).abs() < 0.00002);
    assert!(duration <= f64::from(segment_seconds) + 0.00002);

    let decoded = tool(
        "ffmpeg",
        &[
            "-v",
            "error",
            "-xerror",
            "-err_detect",
            "explode",
            "-threads",
            "1",
            "-filter_threads",
            "1",
            "-f",
            "mpegts",
            "-i",
            "pipe:0",
            "-vf",
            "scale=8:8:flags=area,format=gray",
            "-fps_mode",
            "passthrough",
            "-c:v",
            "rawvideo",
            "-threads:v",
            "1",
            "-f",
            "rawvideo",
            "pipe:1",
        ],
        &unit.bytes,
    );
    assert_eq!(decoded.len(), packets.len() * 64);
    let (frames, _) = decoded.as_chunks::<64>();
    measured
        .into_iter()
        .zip(frames)
        .map(|(pts, pixels)| (pts, pixels[32] > 170))
        .collect()
}

fn audio(units: &[&Unit], rate: u32) -> Vec<(f64, f64)> {
    let bytes: Vec<_> = units
        .iter()
        .flat_map(|unit| unit.bytes.iter().copied())
        .collect();
    let probe = tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-f",
            "aac",
            "-show_entries",
            "stream=codec_name,profile,sample_rate,channels",
            "-of",
            "compact=p=0:nk=0",
            "pipe:0",
        ],
        &bytes,
    );
    let probe = String::from_utf8(probe).unwrap();
    assert!(
        probe.contains("codec_name=aac")
            && probe.contains("profile=LC")
            && probe.contains(&format!("sample_rate={rate}"))
            && probe.contains("channels=1"),
        "{probe}"
    );
    let decoded = tool(
        "ffmpeg",
        &[
            "-v",
            "error",
            "-xerror",
            "-f",
            "aac",
            "-i",
            "pipe:0",
            "-c:a",
            "pcm_s16le",
            "-f",
            "s16le",
            "pipe:1",
        ],
        &bytes,
    );
    let (pairs, _) = decoded.as_chunks::<2>();
    let mut samples = pairs.iter().copied().map(i16::from_le_bytes);
    let mut previous_end: Option<f64> = None;
    let mut envelope = Vec::new();
    for (index, unit) in units.iter().enumerate() {
        let Codec::AacLc {
            format,
            samples: count,
            priming,
            padding,
        } = unit.info.codec
        else {
            panic!("expected audio");
        };
        assert_eq!(format.sample_rate_hz, rate);
        assert_eq!(count, 1024);
        assert_eq!(unit.info.timing.presentation_ns, unit.info.timing.decode_ns);
        assert_eq!(priming, if index == 0 { 1024 } else { 0 });
        if index + 1 != units.len() {
            assert_eq!(padding, 0);
        }
        let decoded: Vec<_> = samples.by_ref().take(usize::from(count)).collect();
        assert_eq!(decoded.len(), usize::from(count));
        let usable = &decoded[usize::from(priming)..usize::from(count - padding)];
        let time = unit.info.timing.presentation_ns as f64 / 1e9;
        let duration = usable.len() as f64 / f64::from(rate);
        assert!((unit.info.timing.playable_duration.as_secs_f64() - duration).abs() < 1e-8);
        if let Some(end) = previous_end {
            assert!(
                (time - end).abs() < 1e-8,
                "packet {index}: {time:.9} after {end:.9}"
            );
        }
        previous_end = Some(time + f64::from(count) / f64::from(rate));
        for (window, pcm) in usable.chunks((rate / 200) as usize).enumerate() {
            let time = time + f64::from(priming) / f64::from(rate) + window as f64 * 0.005;
            let peak = pcm
                .iter()
                .map(|sample| sample.unsigned_abs())
                .max()
                .unwrap();
            envelope.push((time, f64::from(peak)));
        }
    }
    assert_eq!(samples.count(), 0);
    envelope
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn synthetic_av_decodes_on_one_timeline() {
    let settings = settings(&[
        ("encoder = \"auto\"", "encoder = \"software\""),
        ("output_fps = 15", "output_fps = 13"),
        ("fps = 5", "fps = 6"),
        ("sample_rate_hz = 16000", "sample_rate_hz = 32000"),
        ("segment_seconds = 1", "segment_seconds = 2"),
    ]);
    let mut capture = Capture::new(&settings);
    let mut session = capture
        .start_synthetic(SyntheticInput {
            audio: SyntheticTrack {
                start_delay: seconds(0.35),
                first_run: Some(seconds(2.61)),
                ..SyntheticTrack::default()
            },
            audio_clock_ppm: 4500,
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut detector = Detector::new(settings.detector_config()).unwrap();
    let mut samples = 0;
    let mut units = Vec::new();
    let mut notices = Vec::new();
    wait_for(&session, seconds(11.0), || {
        if let Some(sample) = session.take_gray() {
            assert_eq!((sample.width, sample.height), (64, 36));
            detector.observe(sample.timestamp, &sample.pixels).unwrap();
            samples += 1;
        }
        notices.extend(events(&session));
        units.extend(take(&session));
        units
            .iter()
            .filter(|unit| matches!(unit.info.codec, Codec::H264 { .. }))
            .count()
            >= 3
    });
    assert_eq!(session.status().encoder, VideoEncoder::Software);
    assert!(samples >= 25);
    assert!(
        notified(
            &notices,
            Source::Microphone,
            EventKind::AudioDegraded(SourceFailure::EndOfInput)
        ),
        "{notices:?}"
    );
    assert!(notified(&notices, Source::Microphone, EventKind::Recovered));
    assert_eq!(session.status().camera.generation, 1);
    assert_eq!(session.status().camera.discontinuities, 0);
    session.stop().unwrap();

    let mut video_samples = Vec::new();
    let mut prior_idr = None;
    for unit in units
        .iter()
        .filter(|unit| matches!(unit.info.codec, Codec::H264 { .. }))
    {
        let frames = video(unit, 2);
        let idr = frames[0].0;
        if let Some(prior) = prior_idr {
            assert!(idr > prior && idr - prior <= 2.00002);
        }
        prior_idr = Some(idr);
        video_samples.extend(frames);
    }

    let mut marker_offsets = Vec::new();
    for (generation, markers) in [(1, 1..3), (2, 4..6)] {
        let units: Vec<_> = units
            .iter()
            .filter(|unit| {
                matches!(unit.info.codec, Codec::AacLc { .. })
                    && unit.info.timing.generation == generation
            })
            .collect();
        assert!(units.len() > 25);
        let start = units[1].info.timing.presentation_ns as f64 / 1e9;
        if generation == 1 {
            assert!(start >= 0.34, "late microphone start was erased: {start}");
            let Codec::AacLc { padding, .. } = units.last().unwrap().info.codec else {
                unreachable!()
            };
            assert!(padding > 0, "capture tail lost its AAC padding");
            let samples: usize = units
                .iter()
                .map(|unit| {
                    let Codec::AacLc {
                        samples,
                        priming,
                        padding,
                        ..
                    } = unit.info.codec
                    else {
                        unreachable!();
                    };
                    usize::from(samples - priming - padding)
                })
                .sum();
            // The input supplies 83,520 samples. Positive simulated clock
            // drift should add samples within the resampler's 1% limit.
            assert!(
                (83_521..=84_356).contains(&samples),
                "resampled count: {samples}"
            );
        } else {
            assert!(start >= 2.96, "reopen lost the epoch offset: {start}");
        }
        let envelope = audio(&units, 32_000);
        for marker in markers {
            let expected = f64::from(marker);
            let video_time = video_samples
                .iter()
                .find(|&&(time, bright)| bright && (time - expected).abs() < 0.2)
                .unwrap()
                .0;
            let audio_time = envelope
                .iter()
                .find(|&&(time, peak)| peak > 3000.0 && (time - expected).abs() < 0.2)
                .unwrap()
                .0;
            assert!(
                (video_time - audio_time).abs() < 0.14,
                "{video_time}, {audio_time}"
            );
            marker_offsets.push(video_time - audio_time);
        }
    }
    assert!(
        (marker_offsets[3] - marker_offsets[0]).abs() < 0.10,
        "{marker_offsets:?}"
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn missed_cut_drops_span_and_disabled_audio_stays_off() {
    let settings = settings(&[
        (
            "encoder = \"auto\"",
            "encoder = \"software\"\nrender_device = \"/dev/dri/renderD128\"",
        ),
        ("enabled = true", "enabled = false"),
    ]);
    for video_cuts in [
        SyntheticVideoCuts::MissingFirst,
        SyntheticVideoCuts::FalseFirst,
    ] {
        let mut capture = Capture::new(&settings);
        let mut session = capture
            .start_synthetic(SyntheticInput {
                video_cuts,
                ..SyntheticInput::default()
            })
            .unwrap();
        let mut units = Vec::new();
        wait_for(&session, seconds(6.0), || {
            units.extend(take(&session));
            units.len() >= 2
        });
        assert_eq!(session.status().encoder, VideoEncoder::Software);
        assert_eq!(session.status().microphone.state, TrackState::Disabled);
        assert_eq!(session.status().microphone.generation, 0);
        assert_eq!(session.status().camera.generation, 1);
        assert!(notified(
            &events(&session),
            Source::Camera,
            EventKind::Discontinuity(Gap::UnsafeCut)
        ));
        session.stop().unwrap();
        let first = video(&units[0], 1)[0].0;
        let second = video(&units[1], 1)[0].0;
        assert!(
            first >= 2.0 && (second - first - 1.0).abs() < 0.00002,
            "{first}, {second}"
        );
    }
}

#[test]
#[ignore = "requires FFmpeg"]
fn encoder_modes_and_bounded_recovery() {
    let explicit = settings(&[(
        "encoder = \"auto\"",
        "encoder = \"vaapi\"\nrender_device = \"/dev/dri/renderD128\"",
    )]);
    let mut capture = Capture::new(&explicit);
    let mut failed = capture.start_synthetic(SyntheticInput::default()).unwrap();
    wait_for(&failed, seconds(3.0), || {
        failed.status().camera.state == TrackState::Exhausted
    });
    assert_eq!(failed.status().camera.generation, 4);
    assert_eq!(failed.status().encoder, VideoEncoder::Vaapi);
    let notices = events(&failed);
    assert!(notified(
        &notices,
        Source::Camera,
        EventKind::Lost(SourceFailure::EncoderUnavailable)
    ));
    for attempt in 1..=3 {
        assert!(notified(
            &notices,
            Source::Camera,
            EventKind::Reopening { attempt }
        ));
    }
    assert!(
        !notices
            .iter()
            .any(|event| matches!(event.kind, EventKind::EncoderFallback(_)))
    );
    assert!(notified(
        &notices,
        Source::Camera,
        EventKind::RetryExhausted
    ));
    wait_for(&failed, seconds(2.0), || {
        let status = failed.status();
        status.scratch_used == 0 && status.microphone.state == TrackState::Stopped
    });
    assert!(failed.take_unit().is_none());
    let mut restarted = None;
    wait_for(&failed, seconds(2.0), || {
        match capture.start_synthetic(SyntheticInput {
            vaapi: SyntheticVaapi::Emulated,
            ..SyntheticInput::default()
        }) {
            Ok(session) => {
                restarted = Some(session);
                true
            }
            Err(CaptureError::AlreadyActive) => false,
            Err(error) => panic!("restart failed: {error}"),
        }
    });
    let mut restarted = restarted.unwrap();
    wait_for(&restarted, seconds(3.0), || {
        restarted.status().camera.state == TrackState::Running
    });
    failed.stop().unwrap();
    assert_eq!(restarted.status().camera.state, TrackState::Running);
    restarted.stop().unwrap();

    let auto = settings(&[("# render_device", "render_device")]);
    let mut capture = Capture::new(&auto);
    for vaapi in [
        SyntheticVaapi::Unavailable,
        SyntheticVaapi::FailsAfter(seconds(1.35)),
    ] {
        let mut session = capture
            .start_synthetic(SyntheticInput {
                vaapi,
                ..SyntheticInput::default()
            })
            .unwrap();
        wait_for(&session, seconds(5.0), || {
            session.status().camera.generation == 2
                && session.status().camera.state == TrackState::Running
        });
        let notices = events(&session);
        assert!(notified(&notices, Source::Camera, EventKind::Recovered));
        let cause = match vaapi {
            SyntheticVaapi::Unavailable => SourceFailure::EncoderUnavailable,
            SyntheticVaapi::FailsAfter(_) => SourceFailure::EncoderFailed,
            SyntheticVaapi::Emulated => unreachable!(),
        };
        assert!(
            notified(&notices, Source::Camera, EventKind::EncoderFallback(cause)),
            "{notices:?}"
        );
        assert_eq!(session.status().encoder, VideoEncoder::Software);
        assert_eq!(session.status().microphone.generation, 1);
        session.stop().unwrap();
    }

    let mut session = capture
        .start_synthetic(SyntheticInput {
            video: SyntheticTrack {
                first_run: Some(seconds(1.35)),
                ..SyntheticTrack::default()
            },
            // Source EOF beats the scheduled encoder fault. Once reopened,
            // the retry must still use VA-API and report that encoder fault.
            vaapi: SyntheticVaapi::FailsAfter(seconds(1.7)),
            ..SyntheticInput::default()
        })
        .unwrap();
    wait_for(&session, seconds(3.0), || {
        session.status().camera.generation == 2
            && session.status().camera.state == TrackState::Running
    });
    let notices = events(&session);
    assert!(notified(
        &notices,
        Source::Camera,
        EventKind::Lost(SourceFailure::EndOfInput)
    ));
    assert!(
        !notices
            .iter()
            .any(|event| matches!(event.kind, EventKind::EncoderFallback(_)))
    );
    assert_eq!(session.status().encoder, VideoEncoder::Vaapi);
    wait_for(&session, seconds(4.0), || {
        session.status().camera.generation == 3
            && session.status().camera.state == TrackState::Running
    });
    assert!(notified(
        &events(&session),
        Source::Camera,
        EventKind::EncoderFallback(SourceFailure::EncoderFailed)
    ));
    assert_eq!(session.status().encoder, VideoEncoder::Software);
    session.stop().unwrap();

    let settings = settings(&[("startup_timeout_seconds = 3", "startup_timeout_seconds = 1")]);
    let mut capture = Capture::new(&settings);
    let mut session = capture
        .start_synthetic(SyntheticInput {
            video: SyntheticTrack {
                first_run: Some(seconds(1.3)),
                ..SyntheticTrack::default()
            },
            audio: SyntheticTrack {
                start_delay: seconds(2.0),
                fail_reopens: true,
                ..SyntheticTrack::default()
            },
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut units = Vec::new();
    wait_for(&session, seconds(6.0), || {
        units.extend(take(&session));
        units.iter().any(|unit| unit.info.timing.generation == 2)
            && session.status().microphone.state == TrackState::Exhausted
    });
    let notices = events(&session);
    assert!(notified(&notices, Source::Camera, EventKind::Recovered));
    assert!(notified(
        &notices,
        Source::Microphone,
        EventKind::AudioDegraded(SourceFailure::Timeout)
    ));
    assert!(notified(
        &notices,
        Source::Microphone,
        EventKind::RetryExhausted
    ));
    assert_eq!(session.status().microphone.generation, 4);
    assert!(
        units
            .iter()
            .all(|unit| matches!(unit.info.codec, Codec::H264 { .. }))
    );
    assert!(
        units
            .iter()
            .filter(|unit| unit.info.timing.generation == 2)
            .all(|unit| unit.info.timing.presentation_ns > 1_300_000_000)
    );
    session.stop().unwrap();

    let mut session = capture
        .start_synthetic(SyntheticInput {
            video: SyntheticTrack {
                first_run: Some(seconds(1.3)),
                fail_reopens: true,
                ..SyntheticTrack::default()
            },
            ..SyntheticInput::default()
        })
        .unwrap();
    wait_for(&session, seconds(5.0), || {
        let status = session.status();
        status.camera.state == TrackState::Exhausted
            && status.microphone.state == TrackState::Stopped
    });
    assert_eq!(session.status().camera.generation, 4);
    let notices = events(&session);
    assert!(notified(&notices, Source::Camera, EventKind::Started));
    assert!(notified(
        &notices,
        Source::Camera,
        EventKind::Lost(SourceFailure::EndOfInput)
    ));
    assert!(notified(
        &notices,
        Source::Camera,
        EventKind::RetryExhausted
    ));
    assert!(
        take(&session)
            .iter()
            .any(|unit| matches!(unit.info.codec, Codec::H264 { .. }))
    );
    session.stop().unwrap();
}

#[test]
#[ignore = "requires FFmpeg"]
fn one_fps_keeps_running_with_shortest_timeout() {
    let settings = settings(&[
        ("input_fps = 30", "input_fps = 1"),
        ("output_fps = 15", "output_fps = 1"),
        ("fps = 5", "fps = 1"),
        ("confirmation_ms = 200", "confirmation_ms = 1000"),
        ("startup_timeout_seconds = 3", "startup_timeout_seconds = 1"),
        ("enabled = true", "enabled = false"),
    ]);
    let mut capture = Capture::new(&settings);
    let mut session = capture.start_synthetic(SyntheticInput::default()).unwrap();
    let mut units = Vec::new();
    wait_for(&session, seconds(7.0), || {
        units.extend(take(&session));
        units.len() >= 3
    });
    assert_eq!(session.status().camera.state, TrackState::Running);
    assert_eq!(session.status().camera.generation, 1);
    assert_eq!(session.status().camera.discontinuities, 0);
    for pair in units.windows(2) {
        assert_eq!(pair[0].info.timing.playable_duration, seconds(1.0));
        assert_eq!(
            pair[1].info.timing.presentation_ns - pair[0].info.timing.presentation_ns,
            1_000_000_000
        );
    }
    session.stop().unwrap();
}

#[test]
#[ignore = "requires FFmpeg"]
fn missing_closed_boundaries_time_out_despite_incoming_frames() {
    let settings = settings(&[
        ("startup_timeout_seconds = 3", "startup_timeout_seconds = 1"),
        ("enabled = true", "enabled = false"),
    ]);
    let mut capture = Capture::new(&settings);
    let mut session = capture
        .start_synthetic(SyntheticInput {
            video_cuts: SyntheticVideoCuts::SuppressAfterFirst,
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut notices = Vec::new();
    let mut last_sample = Duration::ZERO;
    wait_for(&session, seconds(5.0), || {
        if let Some(sample) = session.take_gray()
            && sample.generation == 1
        {
            last_sample = sample.timestamp;
        }
        notices.extend(events(&session));
        notified(
            &notices,
            Source::Camera,
            EventKind::Lost(SourceFailure::BoundaryTimeout),
        )
    });
    assert!(last_sample > seconds(1.5));
    assert!(session.take_unit().is_none());
    assert!(notified(
        &notices,
        Source::Camera,
        EventKind::Discontinuity(Gap::UnsafeCut)
    ));
    let mut resumed = None;
    wait_for(&session, seconds(4.0), || {
        resumed = session.take_unit();
        resumed.is_some()
    });
    assert_eq!(resumed.unwrap().info().timing.generation, 2);
    assert!(notified(
        &events(&session),
        Source::Camera,
        EventKind::Recovered
    ));
    session.stop().unwrap();
}

#[test]
#[ignore = "requires FFmpeg"]
fn stalled_consumer_and_scratch_pressure_allow_restart() {
    let video_only = settings(&[
        ("enabled = true", "enabled = false"),
        ("capture_queue_segments = 8", "capture_queue_segments = 1"),
    ]);
    let mut capture = Capture::new(&video_only);
    let mut session = capture.start_synthetic(SyntheticInput::default()).unwrap();
    wait_for(&session, seconds(6.0), || {
        session.status().camera.discontinuities >= 2
    });
    let notices = events(&session);
    assert!(
        notices.iter().any(|event| event.source == Source::Camera
            && event.kind == EventKind::Discontinuity(Gap::QueueFull)
            && event.occurrences >= 2),
        "{notices:?}"
    );
    let held = session.take_unit().unwrap();
    assert!(session.take_unit().is_none());
    let mut resumed = None;
    wait_for(&session, seconds(3.0), || {
        resumed = session.take_unit();
        resumed.is_some()
    });
    let resumed = resumed.unwrap();
    assert!(
        resumed.info().timing.presentation_ns - held.info().timing.presentation_ns >= 3_000_000_000
    );
    assert!(matches!(
        capture.start_synthetic(SyntheticInput::default()),
        Err(CaptureError::AlreadyActive)
    ));
    session.stop().unwrap();
    assert_eq!(
        held.read_at(0, &mut [0]).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    assert_eq!(
        resumed.read_at(0, &mut [0]).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );

    let small = settings(&[
        ("bitrate_kbps = 2000", "bitrate_kbps = 100"),
        ("bitrate_kbps = 64", "bitrate_kbps = 16"),
        ("capture_queue_segments = 8", "capture_queue_segments = 1"),
        ("pre_roll_seconds = 3", "pre_roll_seconds = 0"),
        ("pre_roll_bytes = 4194304", "pre_roll_bytes = 0"),
        ("max_segment_bytes = 1048576", "max_segment_bytes = 16384"),
        ("scratch_bytes = 33554432", "scratch_bytes = 32768"),
    ]);
    let mut capture = Capture::new(&small);
    let mut session = capture.start_synthetic(SyntheticInput::default()).unwrap();
    let mut leases = Vec::new();
    let mut notices = Vec::new();
    wait_for(&session, seconds(3.0), || {
        leases.extend(std::iter::from_fn(|| session.take_unit()));
        notices.extend(events(&session));
        assert!(session.status().scratch_used <= 32768);
        notified(
            &notices,
            Source::Microphone,
            EventKind::Discontinuity(Gap::ScratchLimit),
        )
    });
    assert!(!leases.is_empty());
    assert!(leases.iter().all(|lease| !read(lease).is_empty()));
    let stopped = Instant::now();
    session.stop().unwrap();
    assert!(stopped.elapsed() < seconds(2.0));
    assert_eq!(session.status().scratch_used, 0);
    let mut restarted = capture.start_synthetic(SyntheticInput::default()).unwrap();
    wait_for(&restarted, seconds(3.0), || restarted.take_unit().is_some());
    for lease in leases {
        assert_eq!(
            lease.read_at(0, &mut [0]).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }
    restarted.stop().unwrap();
}
