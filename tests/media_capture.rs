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
fn synthetic_microphone_gain_changes_decoded_levels_and_defaults_to_zero() {
    let level = |gain_setting| {
        let settings = settings(&[("gain_db = 0", gain_setting)]);
        let mut capture = Capture::new(&settings);
        let mut session = capture.start_synthetic(SyntheticInput::default()).unwrap();
        let mut units = Vec::new();
        wait_for(&session, seconds(8.0), || {
            units.extend(
                take(&session)
                    .into_iter()
                    .filter(|unit| matches!(unit.info.codec, Codec::AacLc { .. })),
            );
            units
                .last()
                .is_some_and(|unit| unit.info.timing.presentation_ns >= 2_250_000_000)
        });
        session.stop().unwrap();

        let units: Vec<_> = units.iter().collect();
        let envelope = audio(&units, settings.audio().sample_rate_hz);
        // Measure the stable center of the generated tone away from AAC
        // priming and the edges of the marker.
        let peaks: Vec<_> = envelope
            .into_iter()
            .filter_map(|(time, peak)| (2.05..2.19).contains(&time).then_some(peak))
            .collect();
        assert!(peaks.len() >= 20, "{peaks:?}");
        peaks.iter().sum::<f64>() / peaks.len() as f64
    };

    let omitted = level("");
    let zero = level("gain_db = 0");
    let attenuated = level("gain_db = -6");
    assert!((0.6..0.8).contains(&(omitted / 32768.0)), "{omitted}");
    let default_change_db = 20.0 * (zero / omitted).log10();
    assert!(default_change_db.abs() < 0.5, "{default_change_db} dB");
    let configured_change_db = 20.0 * (attenuated / zero).log10();
    assert!(
        (configured_change_db + 6.0).abs() < 1.0,
        "{configured_change_db} dB"
    );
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
    assert_eq!(settings.camera().output_fps, 13);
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
    assert_eq!(
        (settings.camera().input_fps, settings.camera().output_fps),
        (1, 1)
    );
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

mod manual {
    use std::{
        fs,
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use nas_surveillance::{
        camera::MediaLease,
        config::Settings,
        orchestrator::{
            ActorId, Command, ControlOrigin, DesiredState, EffectOutcome, RecordingId,
            RecordingWriteError, RouteId, SessionId,
        },
        service::{
            Control, DeliveryOutcome, ManualAudio, ManualCommand, ManualKind, ManualMedia,
            ManualReply, Publication, PublicationProgress, PublicationStatus, Recorder,
            RecorderInput, RecorderStart, RecordingStatus, Reply, RequestTicket, Service,
            ServiceStatus,
        },
    };

    use super::{Duration, Instant, SyntheticInput, TrackState, thread, tool};

    const ORIGIN: ControlOrigin = ControlOrigin {
        actor: Some(ActorId(1)),
        route: Some(RouteId(2)),
    };
    const TIMEOUT: Duration = Duration::from_secs(16);

    struct StateDir(PathBuf);

    impl StateDir {
        fn settings(&self, audio: bool) -> Settings {
            self.settings_with(audio, &[])
        }

        fn settings_with(&self, audio: bool, changes: &[(&str, &str)]) -> Settings {
            let mut overrides = vec![
                ("/data/state", self.0.to_str().unwrap()),
                ("\nfps = 5", "\nfps = 15"),
                ("confirmation_ms = 200", "confirmation_ms = 80"),
            ];
            if !audio {
                overrides.push(("enabled = true", "enabled = false"));
            }
            overrides.extend_from_slice(changes);
            super::settings(&overrides)
        }
    }

    impl Drop for StateDir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[derive(Default)]
    struct Recording {
        writes: AtomicUsize,
        video_units: AtomicUsize,
    }

    struct Sink(Arc<Recording>, bool);

    impl Recorder for Sink {
        fn observe(
            &mut self,
            _: SessionId,
            unit: MediaLease,
        ) -> Result<RecorderInput, RecordingWriteError> {
            // Validate that the recorder's copy can still read the scratch unit.
            assert_eq!(unit.read_at(0, &mut [0]).unwrap(), 1);
            if matches!(
                unit.info().codec,
                nas_surveillance::camera::Codec::H264 { .. }
            ) {
                self.0.video_units.fetch_add(1, Ordering::Relaxed);
            }
            Ok(if self.1 {
                self.0.writes.fetch_add(1, Ordering::Relaxed);
                RecorderInput::Written
            } else {
                RecorderInput::Buffered
            })
        }

        fn start(&mut self, _: RecordingId, _: Duration, _: &AtomicBool) -> RecorderStart {
            self.1 = true;
            RecorderStart::Started
        }

        fn capacity_available(&mut self, _: SessionId) -> bool {
            true
        }

        fn finalize(&mut self, _: RecordingId) -> EffectOutcome {
            self.1 = false;
            EffectOutcome::Succeeded
        }

        fn release(&mut self, _: SessionId) {}
    }

    struct IdlePublication;

    impl Publication for IdlePublication {
        fn publish_next(&mut self, _: &AtomicBool) -> PublicationProgress {
            PublicationProgress::Idle
        }

        fn status(&mut self, _: &AtomicBool) -> PublicationStatus {
            PublicationStatus::default()
        }
    }

    fn result<T>(ticket: RequestTicket<T>) -> T {
        let reply = ticket.wait(TIMEOUT).unwrap();
        assert_eq!(reply.requester, ORIGIN);
        reply.result
    }

    fn status(control: &Control) -> ServiceStatus {
        let Reply::Status(status) = result(control.submit(ORIGIN, Command::Status).unwrap()) else {
            panic!("expected status");
        };
        status
    }

    fn wait_for(mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + TIMEOUT;
        while !condition() {
            assert!(Instant::now() < deadline, "synthetic service timed out");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn captured(reply: ManualReply) -> ManualMedia {
        let ManualReply::Captured(media) = reply else {
            panic!("expected capture")
        };
        media
    }

    fn take_media(control: &Control, media: ManualMedia, recording: Option<&Recording>) -> Vec<u8> {
        let ManualReply::Delivery {
            attempt, reader, ..
        } = result(
            control
                .submit_manual(ORIGIN, ManualCommand::BeginDelivery(media.handle))
                .unwrap(),
        )
        .unwrap()
        else {
            panic!("expected delivery");
        };
        if let Some(recording) = recording {
            let writes = recording.writes.load(Ordering::Relaxed);
            wait_for(|| recording.writes.load(Ordering::Relaxed) > writes);
            assert!(!reader.is_cancelled());
        }
        let mut bytes = vec![0; media.bytes as usize];
        let mut offset = 0;
        while offset < bytes.len() {
            let count = reader.read_at(offset as u64, &mut bytes[offset..]).unwrap();
            assert_ne!(count, 0);
            offset += count;
        }
        let outcome = DeliveryOutcome::Delivered;
        assert!(matches!(
            result(
                control
                    .submit_manual(ORIGIN, ManualCommand::Report(attempt, outcome))
                    .unwrap()
            ),
            Ok(ManualReply::DeliveryReported(DeliveryOutcome::Delivered))
        ));
        assert!(reader.is_cancelled());
        bytes
    }

    fn assert_marker_alignment(bytes: &[u8]) {
        let frames = tool(
            "ffmpeg",
            &[
                "-v", "error", "-i", "pipe:0", "-map", "0:v", "-pix_fmt", "gray", "-f", "rawvideo",
                "pipe:1",
            ],
            bytes,
        );
        let samples = tool(
            "ffmpeg",
            &[
                "-v", "error", "-i", "pipe:0", "-map", "0:a", "-ac", "1", "-ar", "16000", "-f",
                "s16le", "pipe:1",
            ],
            bytes,
        );
        let flashes = rising_edges(
            frames
                .as_chunks::<{ 160 * 90 }>()
                .0
                .iter()
                .map(|frame| frame[0] > 180),
            15,
        );
        let tones = rising_edges(
            samples.as_chunks::<320>().0.iter().map(|block| {
                block
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .any(|&s| i16::from_le_bytes(s).unsigned_abs() > 3000)
            }),
            100,
        );
        let flashes: Vec<_> = flashes
            .into_iter()
            .filter(|time| (0.25..4.75).contains(time))
            .collect();
        assert!(flashes.len() >= 4, "{flashes:?}");
        for flash in flashes {
            assert!(
                tones.iter().any(|tone| (flash - tone).abs() < 0.14),
                "{flash}, {tones:?}"
            );
        }
    }

    fn rising_edges(active: impl Iterator<Item = bool>, rate: u32) -> Vec<f64> {
        let mut previous = false;
        active
            .enumerate()
            .filter_map(|(index, active)| {
                let rising = active && !previous;
                previous = active;
                rising.then_some(index as f64 / f64::from(rate))
            })
            .collect()
    }

    fn clip(control: &Control, root: &StateDir, audio: ManualAudio) {
        let media = captured(
            result(
                control
                    .submit_manual(ORIGIN, ManualCommand::Capture(ManualKind::Clip))
                    .unwrap(),
            )
            .unwrap(),
        );
        assert_eq!(media.audio, audio);
        let bytes = take_media(control, media, None);
        let path = root.0.join("probe.mp4");
        fs::write(&path, &bytes).unwrap();
        let probe = std::process::Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name,width,height,start_time,duration",
                "-of",
                "compact=p=1:nk=0",
            ])
            .arg(&path)
            .output()
            .unwrap();
        fs::remove_file(path).unwrap();
        assert!(probe.status.success());
        let fields = String::from_utf8(probe.stdout).unwrap();
        let video = fields
            .lines()
            .find(|line| line.contains("codec_name=h264"))
            .unwrap();
        assert!(video.contains("width=160|height=90"), "{fields}");
        assert!(
            video.contains("start_time=0.000000|duration=5.000000"),
            "{fields}"
        );
        let aac = fields.lines().find(|line| line.contains("codec_name=aac"));
        if audio == ManualAudio::Synchronized {
            let aac = aac.unwrap();
            assert!(aac.contains("start_time=0.000000"), "{fields}");
            let length: f64 = aac.split("duration=").nth(1).unwrap().parse().unwrap();
            assert!((5.0..=5.065).contains(&length), "{fields}");
            assert_marker_alignment(&bytes);
        } else {
            assert!(aac.is_none(), "{fields}");
        }
        tool(
            "ffmpeg",
            &["-v", "error", "-xerror", "-i", "pipe:0", "-f", "null", "-"],
            &bytes,
        );
    }

    fn snapshot(control: &Control, recording: Option<&Recording>) {
        let disarmed = recording.is_none();
        let ticket = control
            .submit_manual(ORIGIN, ManualCommand::Capture(ManualKind::Snapshot))
            .unwrap();
        if disarmed {
            wait_for(|| {
                let state = status(control);
                if state.camera == TrackState::Running {
                    assert_eq!(state.microphone, TrackState::Disabled);
                    assert_eq!(state.lifecycle.desired, DesiredState::Disarmed);
                    return true;
                }
                false
            });
        }
        let media = captured(result(ticket).unwrap());
        assert_eq!(media.kind, ManualKind::Snapshot);
        assert_eq!(media.audio, ManualAudio::NotRequested);
        if disarmed {
            assert_eq!(status(control).camera, TrackState::Stopped);
        }
        let bytes = take_media(control, media, recording);
        // JPEG decodes to exactly one full-resolution frame.
        let pixels = tool(
            "ffmpeg",
            &[
                "-v", "error", "-xerror", "-i", "pipe:0", "-pix_fmt", "gray", "-f", "rawvideo",
                "pipe:1",
            ],
            &bytes,
        );
        assert_eq!(pixels.len(), 160 * 90);
    }

    #[test]
    #[ignore = "requires FFmpeg"]
    fn manual_snapshot_after_one_fps_frame_boundary() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("synthetic-manual-slow-{}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        let root = StateDir(path);
        let recording = Arc::new(Recording::default());
        let service = Service::start_synthetic(
            root.settings_with(
                false,
                &[
                    ("input_fps = 30", "input_fps = 1"),
                    ("output_fps = 15", "output_fps = 1"),
                    ("\nfps = 15", "\nfps = 1"),
                    ("confirmation_ms = 80", "confirmation_ms = 1000"),
                    ("startup_timeout_seconds = 3", "startup_timeout_seconds = 6"),
                ],
            ),
            Sink(Arc::clone(&recording), false),
            IdlePublication,
            SyntheticInput::default(),
        )
        .unwrap();
        let control = service.control();
        assert_eq!(
            result(control.submit(ORIGIN, Command::Arm).unwrap()),
            Reply::Acknowledged(DesiredState::Armed)
        );
        // A fragment is released when a later frame closes it. Submit just
        // after that boundary and require a fresh frame, not queued history.
        wait_for(|| recording.video_units.load(Ordering::Relaxed) != 0);
        thread::sleep(Duration::from_millis(100));
        let media = captured(
            result(
                control
                    .submit_manual(ORIGIN, ManualCommand::Capture(ManualKind::Snapshot))
                    .unwrap(),
            )
            .unwrap(),
        );
        assert!(!take_media(&control, media, None).is_empty());
        service.shutdown().unwrap();
    }

    #[test]
    #[ignore = "requires FFmpeg and FFprobe"]
    fn manual_service_uses_synthetic_source_and_keeps_recording() {
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("synthetic-manual-{}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        let root = StateDir(path);
        let recording = Arc::new(Recording::default());
        let service = Service::start_synthetic(
            root.settings(true),
            Sink(Arc::clone(&recording), false),
            IdlePublication,
            SyntheticInput::default(),
        )
        .unwrap();
        let control = service.control();
        snapshot(&control, None);
        clip(&control, &root, ManualAudio::Synchronized);
        assert_eq!(status(&control).camera, TrackState::Stopped);
        assert_eq!(recording.writes.load(Ordering::Relaxed), 0);
        assert_eq!(
            result(control.submit(ORIGIN, Command::Arm).unwrap()),
            Reply::Acknowledged(DesiredState::Armed)
        );
        wait_for(|| status(&control).recording == RecordingStatus::Active);
        let writes = recording.writes.load(Ordering::Relaxed);
        snapshot(&control, Some(&recording));
        clip(&control, &root, ManualAudio::Synchronized);
        assert!(recording.writes.load(Ordering::Relaxed) > writes);
        assert_eq!(status(&control).recording, RecordingStatus::Active);
        service.shutdown().unwrap();

        // Start a fresh coordinator on the same SQLite intent with audio disabled.
        let service = Service::start_synthetic(
            root.settings(false),
            Sink(Arc::clone(&recording), false),
            IdlePublication,
            SyntheticInput::default(),
        )
        .unwrap();
        let control = service.control();
        wait_for(|| status(&control).recording == RecordingStatus::Active);
        clip(&control, &root, ManualAudio::Degraded);
        assert_eq!(
            result(control.submit(ORIGIN, Command::Disarm).unwrap()),
            Reply::Acknowledged(DesiredState::Disarmed)
        );
        wait_for(|| status(&control).camera == TrackState::Stopped);
        clip(&control, &root, ManualAudio::Degraded);
        service.shutdown().unwrap();
    }
}
