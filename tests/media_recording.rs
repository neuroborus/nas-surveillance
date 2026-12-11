use std::{
    fs,
    ops::Range,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use nas_surveillance::{
    camera::{
        Capture, Codec, EventKind, RandomAccess, Source, SyntheticInput, SyntheticTrack, UnitInfo,
    },
    config::Settings,
    detection::Transition,
    orchestrator::{DesiredState, MediaEffect, Orchestrator},
    recording::{LossReason, MonitorUpdate, RecordingMonitor},
};

#[path = "fixtures/media.rs"]
mod media;

use media::{read, seconds, settings, tool};

fn start(settings: &Settings, input: SyntheticInput) -> RecordingMonitor {
    let (_, Some(MediaEffect::Acquire(id))) = Orchestrator::new(DesiredState::Armed, &[]) else {
        panic!("armed startup must acquire");
    };
    let capture = Capture::new(settings).start_synthetic(input).unwrap();
    RecordingMonitor::new(id, capture, settings)
}

fn poll_until(
    monitor: &mut RecordingMonitor,
    mut ready: impl FnMut(&RecordingMonitor, MonitorUpdate) -> bool,
) {
    let deadline = Instant::now() + seconds(12.0);
    loop {
        let update = monitor.poll();
        if ready(monitor, update) {
            break;
        }
        assert!(Instant::now() < deadline, "recorder monitor timed out");
        thread::sleep(Duration::from_millis(5));
    }
}

fn span(unit: UnitInfo) -> Range<i64> {
    let start = unit.timing.presentation_ns;
    start..start + unit.timing.playable_duration.as_nanos() as i64
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn monitor_aligns_leases_and_reports_source_interruptions() {
    let settings = settings(&[
        ("output_fps = 15", "output_fps = 13"),
        ("fps = 5", "fps = 10"),
        ("confirmation_ms = 200", "confirmation_ms = 100"),
        ("pre_roll_seconds = 3", "pre_roll_seconds = 1"),
        ("startup_timeout_seconds = 3", "startup_timeout_seconds = 1"),
    ]);
    let mut monitor = start(
        &settings,
        SyntheticInput {
            video: SyntheticTrack {
                first_run: Some(seconds(5.36)),
                fail_reopens: true,
                ..SyntheticTrack::default()
            },
            audio: SyntheticTrack {
                start_delay: seconds(0.55),
                first_run: Some(seconds(2.33)),
                fail_reopens: true,
            },
            ..SyntheticInput::default()
        },
    );
    let mut events = Vec::new();
    let mut saw_expiry = false;
    let mut checked_codecs = false;
    let mut previous_settlement = i64::MIN;
    let mut session = None;
    let mut calibrated = false;
    let mut trigger = None;
    poll_until(&mut monitor, |monitor, update| {
        assert_eq!(*session.get_or_insert(update.session), update.session);
        assert!(update.settled_through_ns >= previous_settlement);
        previous_settlement = update.settled_through_ns;
        if let Some(sample) = update.observation {
            let detected = sample.detection.unwrap();
            if !calibrated {
                assert_eq!(detected.changed_pixels, 0);
                assert!(!detected.active);
                calibrated = true;
            }
            if detected.transition == Some(Transition::Activated) {
                assert!(update.active);
                assert!(trigger.replace(sample.at).is_none());
            }
        }
        events.extend(update.events);
        saw_expiry |= update
            .losses
            .iter()
            .any(|loss| loss.reason == LossReason::HistoryExpired);
        let mut previous = i64::MIN;
        for lease in monitor.units() {
            let pts = lease.info().timing.presentation_ns;
            assert!(pts >= previous);
            previous = pts;
        }
        if !checked_codecs {
            let video = monitor
                .units()
                .find(|lease| matches!(lease.info().codec, Codec::H264 { .. }));
            let audio = monitor
                .units()
                .find(|lease| matches!(lease.info().codec, Codec::AacLc { priming: 0, .. }));
            if let (Some(video), Some(audio)) = (video, audio) {
                let info = video.info();
                let Codec::H264 {
                    format,
                    boundary: RandomAccess::ClosedIdr,
                    frames,
                } = info.codec
                else {
                    unreachable!();
                };
                assert_eq!(format.frames_per_second, 13);
                assert_eq!(frames, 13);
                assert_eq!(info.timing.playable_duration, seconds(1.0));
                assert_eq!(info.timing.decode_ns, info.timing.presentation_ns);
                let video_bytes = read(video);
                let probe = tool(
                    "ffprobe",
                    &[
                        "-v",
                        "error",
                        "-f",
                        "mpegts",
                        "-show_entries",
                        "packet=flags",
                        "-of",
                        "csv=p=0",
                        "pipe:0",
                    ],
                    &video_bytes,
                );
                assert!(probe.starts_with(b"K"));
                tool(
                    "ffmpeg",
                    &[
                        "-v", "error", "-xerror", "-f", "mpegts", "-i", "pipe:0", "-f", "null", "-",
                    ],
                    &video_bytes,
                );
                let audio_bytes = read(audio);
                let decoded = tool(
                    "ffmpeg",
                    &[
                        "-v", "error", "-xerror", "-f", "aac", "-i", "pipe:0", "-f", "s16le",
                        "pipe:1",
                    ],
                    &audio_bytes,
                );
                assert_eq!(decoded.len(), 1024 * 2);
                assert!(monitor.units().any(|lease| matches!(
                    lease.info().codec,
                    Codec::AacLc { priming: 1024, .. }
                )
                    && lease.info().timing.playable_duration.is_zero()));
                checked_codecs = true;
            }
        }
        events
            .iter()
            .any(|event| event.source == Source::Camera && event.kind == EventKind::RetryExhausted)
    });
    let update = monitor.poll();
    assert!(calibrated && checked_codecs && saw_expiry && trigger.is_some());
    assert!(!update.active);
    assert!(events.iter().any(|event| event.source == Source::Camera && matches!(event.kind, EventKind::Lost(_))));
    assert!(events.iter().any(|event| event.source == Source::Microphone
        && matches!(event.kind, EventKind::Discontinuity(_))));
    let last_video = monitor
        .units()
        .filter(|lease| matches!(lease.info().codec, Codec::H264 { .. }))
        .last()
        .unwrap()
        .info();
    let window = span(last_video);
    assert!(window.end <= update.settled_through_ns);
    assert!(monitor.missing(Source::Camera, window.clone()).is_empty());
    assert_eq!(
        monitor.missing(Source::Microphone, window.clone()),
        vec![window]
    );
    assert_eq!(
        monitor.pre_roll_window(seconds(4.0)),
        3_000_000_000..4_000_000_000
    );
    monitor.stop_capture().unwrap();
}

#[test]
#[ignore = "requires FFmpeg"]
fn slow_video_settles_at_verified_cuts() {
    let settings = settings(&[
        ("input_fps = 30", "input_fps = 1"),
        ("output_fps = 15", "output_fps = 1"),
        ("fps = 5", "fps = 1"),
        ("confirmation_ms = 200", "confirmation_ms = 1000"),
        ("startup_timeout_seconds = 3", "startup_timeout_seconds = 1"),
        ("enabled = true", "enabled = false"),
    ]);
    let mut monitor = start(&settings, SyntheticInput::default());
    poll_until(&mut monitor, |monitor, update| {
        assert!(
            update
                .losses
                .iter()
                .all(|loss| loss.reason != LossReason::LateUnit)
        );
        monitor.units().count() >= 3
    });
    let mut units = monitor.units();
    let first = units.next().unwrap();
    let mut window = span(first.info());
    assert_eq!(window, 1_000_000_000..2_000_000_000);
    for next in units {
        let next = span(next.info());
        assert_eq!(window.end, next.start);
        window.end = next.end;
    }
    assert!(monitor.missing(Source::Camera, window).is_empty());
    tool(
        "ffmpeg",
        &[
            "-v", "error", "-xerror", "-f", "mpegts", "-i", "pipe:0", "-f", "null", "-",
        ],
        &read(first),
    );
    monitor.stop_capture().unwrap();
}

struct Archive(PathBuf);

impl Archive {
    fn new() -> Self {
        let archive = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("recording-monitor-{}", std::process::id()));
        fs::create_dir_all(archive.parent().unwrap()).unwrap();
        fs::create_dir(&archive).unwrap();
        Self(archive)
    }
}

impl Drop for Archive {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
#[ignore = "requires FFmpeg"]
fn idle_monitor_bounds_bytes_and_releases_revoked_history() {
    let archive = Archive::new();
    let settings = settings(&[
        (
            "archive_path = \"/data/recordings\"",
            &format!("archive_path = {:?}", archive.0),
        ),
        ("bitrate_kbps = 2000", "bitrate_kbps = 100"),
        ("max_segment_bytes = 1048576", "max_segment_bytes = 32768"),
        ("pre_roll_bytes = 4194304", "pre_roll_bytes = 32768"),
        ("confirmation_ms = 200", "confirmation_ms = 3000"),
    ]);
    let mut monitor = start(&settings, SyntheticInput::default());
    let mut evicted_audio = Vec::new();
    let mut covered = None;
    poll_until(&mut monitor, |monitor, update| {
        assert!(!update.active);
        assert!(monitor.retained_bytes() <= settings.recording().pre_roll_bytes);
        evicted_audio.extend(
            update
                .losses
                .into_iter()
                .filter(|loss| {
                    loss.reason == LossReason::HistoryBytes
                        && matches!(loss.unit.codec, Codec::AacLc { priming: 0, .. })
                })
                .map(|loss| span(loss.unit)),
        );
        let Some(video) = monitor
            .units()
            .find(|lease| matches!(lease.info().codec, Codec::H264 { .. }))
        else {
            return false;
        };
        let window = span(video.info());
        if window.end > update.settled_through_ns {
            return false;
        }
        let Some(audio) = evicted_audio
            .iter()
            .find(|audio| window.start <= audio.start && audio.end <= window.end)
        else {
            return false;
        };
        assert_eq!(
            monitor.missing(Source::Microphone, audio.clone()),
            vec![audio.clone()]
        );
        assert!(monitor.missing(Source::Camera, window.clone()).is_empty());
        assert!(!read(video).is_empty());
        covered = Some(window);
        true
    });
    let window = covered.unwrap();
    let retained = monitor.units().count();
    assert!(retained > 0);
    monitor.stop_capture().unwrap();
    assert_eq!(
        monitor.missing(Source::Camera, window.clone()),
        vec![window]
    );
    assert_eq!(monitor.retained_bytes(), 0);
    assert_eq!(monitor.units().count(), 0);
    let update = monitor.poll();
    assert_eq!(update.losses.len(), retained);
    assert!(
        update
            .losses
            .iter()
            .all(|loss| loss.reason == LossReason::Revoked)
    );
    assert_eq!(monitor.retained_bytes(), 0);
    assert_eq!(monitor.units().count(), 0);
    assert!(fs::read_dir(&archive.0).unwrap().next().is_none());
}
