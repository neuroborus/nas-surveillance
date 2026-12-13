use std::{
    fs,
    ops::Range,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nas_surveillance::{
    camera::{
        Capture, Codec, EventKind, RandomAccess, Source, SyntheticInput, SyntheticTrack, UnitInfo,
    },
    config::Settings,
    detection::Transition,
    orchestrator::{
        Command, ControlOrigin, ControlResult, DesiredState, EffectOutcome, IntentCompletion,
        MediaCompletion, MediaEffect, Orchestrator,
    },
    recording::{
        LossReason, MonitorUpdate, OriginalPublisher, PartReservation, PartStager, Publication,
        PublicationError, RecordingMonitor, StageError, StageLossReason,
    },
};

#[path = "fixtures/media.rs"]
mod media;

use media::{authorized_example, read, seconds, settings, tool};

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
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let archive = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "recording-monitor-{}-{}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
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

impl Archive {
    fn reserve_part(&self) -> PartReservation {
        reservation(self.0.clone())
    }
}

fn reservation(directory: PathBuf) -> PartReservation {
    PartReservation {
        incident_id: 17,
        part_id: 23,
        event_directory: directory,
        staging_name: "part-23.stage".into(),
        publication_name: "part-23.mp4".into(),
        staged_bytes: 2 * 1024 * 1024,
        publication_bytes: 2 * 1024 * 1024,
        fragment_limit: 512,
        queue_slots: 256,
    }
}

struct StagedFragment<'a> {
    codec: String,
    aac: Option<[i64; 4]>,
    generation: u64,
    presentation_ns: i64,
    duration_ns: i64,
    coverage: Range<i64>,
    bytes: &'a [u8],
}

fn committed_fragments<'a>(journal: &str, media: &'a [u8]) -> Vec<StagedFragment<'a>> {
    let mut records = journal.lines();
    assert!(records.next().unwrap().starts_with("part 1 17 23 "));
    let mut fragments = Vec::new();
    let mut next_offset = 0;
    while let Some(intent) = records.next() {
        let Some(commit) = records.next() else {
            break;
        };
        let fields: Vec<_> = intent.split_ascii_whitespace().collect();
        assert_eq!(fields[0], "intent");
        let offset: usize = fields[1].parse().unwrap();
        assert_eq!(offset, next_offset);
        assert_eq!(commit, format!("commit {offset}"));
        let len: usize = fields[2].parse().unwrap();
        let coverage = fields[7].parse().unwrap()..fields[8].parse().unwrap();
        next_offset += len;
        fragments.push(StagedFragment {
            codec: fields[9].to_owned(),
            aac: (fields[9] == "aac-lc")
                .then(|| std::array::from_fn(|index| fields[10 + index].parse().unwrap())),
            generation: fields[3].parse().unwrap(),
            presentation_ns: fields[4].parse().unwrap(),
            duration_ns: fields[6].parse().unwrap(),
            coverage,
            bytes: &media[offset..next_offset],
        });
    }
    fragments
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn stages_pre_roll_and_live_av_until_camera_loss() {
    let archive = Archive::new();
    let settings = settings(&[
        ("fps = 5", "fps = 10"),
        ("confirmation_ms = 200", "confirmation_ms = 100"),
        ("quiet_seconds = 10", "quiet_seconds = 1"),
    ]);
    let mut capture = Capture::new(&settings);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let input = SyntheticInput {
        video: SyntheticTrack {
            first_run: Some(seconds(5.36)),
            fail_reopens: true,
            ..SyntheticTrack::default()
        },
        ..SyntheticInput::default()
    };
    let mut monitor =
        RecordingMonitor::new(session, capture.start_synthetic(input).unwrap(), &settings);
    let mut ready = false;
    let mut trigger = None;
    let mut retry = None;
    poll_until(&mut monitor, |_, update| {
        if let Some(sample) = update.observation {
            if !ready {
                core.complete_media(MediaCompletion::Acquisition(
                    session,
                    EffectOutcome::Succeeded,
                ));
                ready = true;
            }
            let detection = sample.detection.unwrap();
            let start = core.detector_activity(update.session, update.active);
            if let Some(MediaEffect::StartRecording(recording)) = start {
                assert_eq!(detection.transition, Some(Transition::Activated));
                assert!(trigger.replace(sample.at).is_none());
                assert_eq!(
                    core.complete_media(MediaCompletion::RecordingCapacityRejected(recording)),
                    None
                );
            } else if trigger.is_some_and(|trigger| sample.at > trigger + seconds(1.0)) {
                assert!(update.active);
                assert_eq!(detection.transition, None);
                retry = core.recording_capacity_available(session);
                return true;
            }
        }
        false
    });
    let trigger = trigger.unwrap();
    let Some(MediaEffect::StartRecording(recording)) = retry else {
        panic!("admission must retry without a detector transition");
    };
    assert_eq!(fs::read_dir(&archive.0).unwrap().count(), 0);
    let mut invalid = archive.reserve_part();
    invalid.staging_name = "../outside".into();
    assert!(matches!(
        PartStager::start(recording, &monitor, trigger, invalid),
        Err(StageError::InvalidReservation)
    ));
    let mut stage =
        PartStager::start(recording, &monitor, trigger, archive.reserve_part()).unwrap();
    core.complete_media(MediaCompletion::RecordingStart(
        recording,
        EffectOutcome::Succeeded,
    ));

    let mut through = trigger;
    poll_until(&mut monitor, |monitor, update| {
        let camera_loss = update.events.iter().find(|notice| {
            notice.source == Source::Camera && notice.kind == EventKind::RetryExhausted
        });
        if let Some(notice) = camera_loss {
            through = notice.at;
        } else if let Some(sample) = update.observation {
            assert!(update.active);
            assert_ne!(
                sample.detection.unwrap().transition,
                Some(Transition::Stabilized)
            );
            through = sample.at;
        }
        assert_eq!(stage.collect(monitor, through).unwrap(), None);
        camera_loss.is_some()
    });
    assert_eq!(
        core.complete_media(MediaCompletion::SourceLost(session)),
        Some(MediaEffect::Finalize(recording))
    );
    let sealed = stage.seal_interrupted(through).unwrap();
    assert_eq!(sealed.loss, None);
    assert_eq!(sealed.selected_ns, 0..through.as_nanos() as i64);
    assert_eq!(
        core.complete_media(MediaCompletion::Finalization(
            recording,
            EffectOutcome::Succeeded
        )),
        Some(MediaEffect::Release(session))
    );
    monitor.stop_capture().unwrap();
    let Some(MediaEffect::ScheduleRetry { retry, .. }) =
        core.complete_media(MediaCompletion::Release(session, EffectOutcome::Succeeded))
    else {
        panic!("release must precede backoff");
    };
    let Some(MediaEffect::Acquire(replacement)) =
        core.complete_media(MediaCompletion::RetryElapsed(retry))
    else {
        panic!("backoff must precede replacement acquisition");
    };
    assert_ne!(replacement, session);
    assert_eq!(
        core.complete_media(MediaCompletion::SourceLost(session)),
        None
    );

    let stage_path = archive.0.join(&sealed.reservation.staging_name);
    let journal = fs::read_to_string(stage_path.join("journal")).unwrap();
    let bytes = fs::read(stage_path.join("media")).unwrap();
    let fragments = committed_fragments(&journal, &bytes);
    assert_eq!(
        fragments
            .iter()
            .map(|fragment| fragment.bytes.len())
            .sum::<usize>(),
        bytes.len()
    );
    let mut video = fragments
        .iter()
        .filter(|fragment| fragment.codec == "h264-idr");
    let pre_roll = video.next().unwrap();
    assert!(pre_roll.presentation_ns < trigger.as_nanos() as i64);
    let final_video = video.next_back().unwrap();
    assert!(final_video.presentation_ns > trigger.as_nanos() as i64);
    // Loss is explicit in the difference between the selected window and
    // the final committed video coverage.
    assert!(final_video.coverage.end < sealed.selected_ns.end);
    assert_eq!(
        fs::read_to_string(stage_path.join("seal")).unwrap(),
        format!("end {}\n", sealed.selected_ns.end)
    );
    assert!(
        !archive
            .0
            .join(&sealed.reservation.publication_name)
            .exists()
    );

    let keyframe = tool(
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
        pre_roll.bytes,
    );
    assert!(keyframe.starts_with(b"K"));
    tool(
        "ffmpeg",
        &[
            "-v", "error", "-xerror", "-f", "mpegts", "-i", "pipe:0", "-f", "null", "-",
        ],
        final_video.bytes,
    );
    let audio = fragments
        .iter()
        .find(|fragment| fragment.codec == "aac-lc" && fragment.duration_ns > 0)
        .unwrap();
    let pcm = tool(
        "ffmpeg",
        &[
            "-v", "error", "-xerror", "-f", "aac", "-i", "pipe:0", "-f", "s16le", "pipe:1",
        ],
        audio.bytes,
    );
    assert_eq!(pcm.len(), 2048);

    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let Publication::Ready(report) = publisher
        .submit(&sealed.reservation)
        .unwrap()
        .recv()
        .unwrap()
        .unwrap()
    else {
        panic!("sealed A/V prefix did not publish");
    };
    assert!(report.has_audio);
    assert!(!report.unknown_end);
    assert!(report.playable_ns.start < trigger.as_nanos() as i64);
    assert!(!report.missing_video_ns.is_empty());
    let bytes = fs::read(&report.path).unwrap();
    let _ = tool(
        "ffmpeg",
        &["-v", "error", "-xerror", "-i", "pipe:0", "-f", "null", "-"],
        &bytes,
    );
    drop(publisher);
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    assert_eq!(
        publisher
            .submit(&sealed.reservation)
            .unwrap()
            .recv()
            .unwrap()
            .unwrap(),
        Publication::Ready(report)
    );
    assert_eq!(
        publisher
            .acknowledge(&sealed.reservation)
            .unwrap()
            .recv()
            .unwrap()
            .unwrap(),
        Publication::Acknowledged
    );
    assert!(!stage_path.exists());
    assert_eq!(
        publisher
            .submit(&sealed.reservation)
            .unwrap()
            .recv()
            .unwrap()
            .unwrap(),
        Publication::Acknowledged
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn exhausted_staging_reservation_keeps_only_the_committed_prefix() {
    let archive = Archive::new();
    let settings = settings(&[("enabled = true", "enabled = false")]);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let capture = Capture::new(&settings)
        .start_synthetic(SyntheticInput::default())
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    let mut through = Duration::ZERO;
    poll_until(&mut monitor, |monitor, update| {
        if let Some(sample) = update.observation {
            through = sample.at;
        }
        monitor.units().count() >= 2 && through.as_nanos() as i64 >= update.settled_through_ns
    });
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected start");
    };
    let mut reservation = archive.reserve_part();
    reservation.staged_bytes = monitor.units().next().unwrap().info().bytes + 512;
    let bytes_reserved = reservation.staged_bytes;
    let mut stage = PartStager::start(recording, &monitor, through, reservation).unwrap();
    core.complete_media(MediaCompletion::RecordingStart(
        recording,
        EffectOutcome::Succeeded,
    ));
    let loss = stage.collect(&monitor, through).unwrap().unwrap();
    assert_eq!(loss.reason, StageLossReason::ReservationFull);

    poll_until(&mut monitor, |monitor, update| {
        if let Some(sample) = update.observation
            && sample.at > through
        {
            through = sample.at;
            assert_eq!(stage.collect(monitor, through).unwrap(), Some(loss));
            return true;
        }
        false
    });
    assert_eq!(
        core.stop_recording(),
        Some(MediaEffect::Finalize(recording))
    );
    let part = stage.seal().unwrap();
    assert_eq!(part.loss, Some(loss));
    assert_eq!(
        core.complete_media(MediaCompletion::Finalization(
            recording,
            EffectOutcome::Succeeded
        )),
        None
    );
    let stage_path = archive.0.join(&part.reservation.staging_name);
    let journal = fs::read_to_string(stage_path.join("journal")).unwrap();
    let bytes = fs::read(stage_path.join("media")).unwrap();
    let fragments = committed_fragments(&journal, &bytes);
    assert_eq!(fragments.len(), 1);
    assert_eq!(fragments[0].bytes.len(), bytes.len());
    assert_eq!(fragments[0].coverage.end, loss.unit.timing.presentation_ns);
    let seal = fs::read_to_string(stage_path.join("seal")).unwrap();
    let lost = span(loss.unit);
    assert_eq!(
        seal,
        format!(
            "end {}\nloss reservation-full video {} {}\n",
            part.selected_ns.end, lost.start, lost.end
        )
    );
    assert!((journal.len() + bytes.len() + seal.len()) as u64 <= bytes_reserved);
    monitor.stop_capture().unwrap();
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let Publication::Ready(report) = publisher
        .submit(&part.reservation)
        .unwrap()
        .recv()
        .unwrap()
        .unwrap()
    else {
        panic!("the original staging allowance must retain a playable GOP");
    };
    assert_eq!(decode_frames(&report.path).len(), 15 * 160 * 90);
    assert_eq!(
        report.staging_loss.unwrap().reason,
        StageLossReason::ReservationFull
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn renewed_activity_stays_in_one_original_until_stabilization() {
    let archive = Archive::new();
    let settings = settings(&[
        ("enabled = true", "enabled = false"),
        ("quiet_seconds = 10", "quiet_seconds = 1"),
        ("fps = 5", "fps = 10"),
    ]);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let capture = Capture::new(&settings)
        .start_synthetic(SyntheticInput {
            single_video_flash: true,
            second_video_flash_at: Some(seconds(1.95)),
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));

    let mut staging = None;
    let mut trigger = None;
    let mut endpoint = None;
    poll_until(&mut monitor, |monitor, update| {
        if let Some(end) = endpoint {
            let (_, stage): &mut (_, PartStager) = staging.as_mut().unwrap();
            assert_eq!(stage.collect(monitor, end).unwrap(), None);
            return stage.ready_to_seal();
        }
        let Some(sample) = update.observation else {
            return false;
        };
        let effect = core.detector_activity(session, update.active);
        if let Some(MediaEffect::StartRecording(recording)) = effect {
            assert!(trigger.replace(sample.at).is_none());
            let stage =
                PartStager::start(recording, monitor, sample.at, archive.reserve_part()).unwrap();
            assert!(staging.replace((recording, stage)).is_none());
            core.complete_media(MediaCompletion::RecordingStart(
                recording,
                EffectOutcome::Succeeded,
            ));
        }
        if let Some((recording, stage)) = &mut staging {
            assert_eq!(stage.collect(monitor, sample.at).unwrap(), None);
            if sample.detection.unwrap().transition == Some(Transition::Stabilized) {
                assert_eq!(effect, Some(MediaEffect::Finalize(*recording)));
                assert!(
                    !stage.ready_to_seal(),
                    "the closing GOP must still be pending"
                );
                endpoint = Some(sample.at);
            }
        }
        false
    });

    let (recording, stage) = staging.unwrap();
    let part = stage.seal().unwrap();
    assert_eq!(part.selected_ns.end, endpoint.unwrap().as_nanos() as i64);
    assert_eq!(
        core.complete_media(MediaCompletion::Finalization(
            recording,
            EffectOutcome::Succeeded
        )),
        None
    );
    let path = archive.0.join(&part.reservation.staging_name);
    let journal = fs::read_to_string(path.join("journal")).unwrap();
    let media = fs::read(path.join("media")).unwrap();
    let fragments = committed_fragments(&journal, &media);
    let final_gop = fragments.last().unwrap();
    assert!(final_gop.coverage.start < part.selected_ns.end);
    assert!(final_gop.coverage.end >= part.selected_ns.end);
    tool(
        "ffmpeg",
        &[
            "-v", "error", "-xerror", "-f", "mpegts", "-i", "pipe:0", "-f", "null", "-",
        ],
        final_gop.bytes,
    );
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let Publication::Ready(report) = publisher
        .submit(&part.reservation)
        .unwrap()
        .recv()
        .unwrap()
        .unwrap()
    else {
        panic!("normal stop did not publish");
    };
    let first = fragments.first().unwrap();
    assert_eq!(report.playable_ns.start, first.presentation_ns);
    assert!(report.playable_ns.start < trigger.unwrap().as_nanos() as i64);
    let end = endpoint.unwrap().as_nanos() as i64;
    assert!((0..=66_677_778).contains(&(end - report.playable_ns.end)));
    assert_eq!(report.excluded_tail_ns, None);
    assert!(!report.has_audio);
    assert!(!report.video_only_degraded);
    let packets = packet_times(&report.path, "v:0");
    assert_eq!(packets[0].0, 0);
    assert!(
        packets
            .windows(2)
            .all(|pair| pair[0].0 + pair[0].1 == pair[1].0)
    );
    let video = decode_frames(&report.path);
    assert_eq!(video.len(), packets.len() * 160 * 90);
    let mut bright = false;
    let mut edges = Vec::new();
    for (frame, &(pts, _)) in video.as_chunks::<{ 160 * 90 }>().0.iter().zip(&packets) {
        let next = frame[0] > 128;
        if next != bright {
            edges.push(pts);
            bright = next;
        }
    }
    let &[first_on, first_off, second_on, second_off] = edges.as_slice() else {
        panic!("expected two complete flashes, got {edges:?}");
    };
    assert!(first_on > 0);
    // Fixture flashes are 950 ms apart, with 400 ms of black in between.
    // Each edge can land between two 15 fps frames.
    assert!((second_on - first_on - 85_500).abs() <= 6_000);
    assert!((second_on - first_off - 36_000).abs() <= 6_000);
    let (last, duration) = packets.last().unwrap();
    assert!((84_000..=108_000).contains(&(last + duration - second_off)));
    monitor.stop_capture().unwrap();
}

fn packet_times(path: &std::path::Path, stream: &str) -> Vec<(i64, i64)> {
    let output = tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-select_streams",
            stream,
            "-show_entries",
            "packet=pts,duration",
            "-of",
            "csv=p=0",
            path.to_str().unwrap(),
        ],
        &[],
    );
    String::from_utf8(output)
        .unwrap()
        .lines()
        .map(|line| {
            let (pts, duration) = line.split_once(',').unwrap();
            (pts.parse().unwrap(), duration.parse().unwrap())
        })
        .collect()
}

fn decode_frames(path: &std::path::Path) -> Vec<u8> {
    tool(
        "ffmpeg",
        &[
            "-v",
            "error",
            "-xerror",
            "-i",
            path.to_str().unwrap(),
            "-map",
            "0:v:0",
            "-fps_mode",
            "passthrough",
            "-pix_fmt",
            "gray",
            "-f",
            "rawvideo",
            "pipe:1",
        ],
        &[],
    )
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn normal_profile_publishes_playable_1080p30() {
    let settings = Settings::parse(&authorized_example()).unwrap();
    let archive = Archive::new();
    let reservation = archive.reserve_part();
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let capture = Capture::new(&settings)
        .start_synthetic(SyntheticInput::default())
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected start");
    };
    let mut stage =
        PartStager::start(recording, &monitor, Duration::ZERO, reservation.clone()).unwrap();
    poll_until(&mut monitor, |monitor, _| {
        assert_eq!(stage.collect(monitor, seconds(2.0)).unwrap(), None);
        stage.ready_to_seal()
    });
    let (format, frames) = monitor
        .units()
        .find_map(|lease| match lease.info().codec {
            Codec::H264 { format, frames, .. } => Some((format, frames)),
            _ => None,
        })
        .unwrap();
    assert_eq!((format.width, format.height), (1920, 1080));
    assert_eq!((format.frames_per_second, frames), (30, 30));
    let _ = stage.seal().unwrap();
    monitor.stop_capture().unwrap();

    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let Publication::Ready(report) = publisher
        .submit(&reservation)
        .unwrap()
        .recv()
        .unwrap()
        .unwrap()
    else {
        panic!("expected a playable original");
    };
    let packets = packet_times(&report.path, "v:0");
    assert!(packets.len() >= 30);
    for (index, &(pts, duration)) in packets.iter().enumerate() {
        assert_eq!(duration, 3_000);
        assert_eq!(pts - packets[0].0, index as i64 * 3_000);
    }
    assert_eq!(
        decode_frames(&report.path).len(),
        packets.len() * 1920 * 1080
    );
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn original_keeps_source_audio_offset_gap_and_sample_tails() {
    const RATE: i64 = 16_000;
    const SAMPLES: i64 = 1024;
    const NS_PER_SAMPLE: i64 = 1_000_000_000 / RATE;
    let archive = Archive::new();
    let settings = settings(&[("output_fps = 15", "output_fps = 13")]);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let start_delay = seconds(0.35);
    let first_run = seconds(2.163);
    let capture = Capture::new(&settings)
        .start_synthetic(SyntheticInput {
            audio: SyntheticTrack {
                start_delay,
                first_run: Some(first_run),
                ..SyntheticTrack::default()
            },
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected start");
    };
    let reservation = archive.reserve_part();
    let mut stage =
        PartStager::start(recording, &monitor, Duration::ZERO, reservation.clone()).unwrap();
    // At 13 fps this stops after the frame from tick 401,538 to 408,462.
    // FFprobe 6.1.1 reports its nominal duration as 6,923 ticks.
    let endpoint = Duration::from_nanos(4_538_461_539);
    let mut reopen = None;
    poll_until(&mut monitor, |monitor, update| {
        for event in update.events {
            if event.source == Source::Microphone
                && event.kind == (EventKind::Reopening { attempt: 1 })
            {
                assert!(reopen.replace(event).is_none());
            }
        }
        assert_eq!(stage.collect(monitor, endpoint).unwrap(), None);
        update.settled_through_ns >= endpoint.as_nanos() as i64
    });
    let _ = stage.seal().unwrap();
    monitor.stop_capture().unwrap();

    let directory = archive.0.join(&reservation.staging_name);
    let journal = fs::read_to_string(directory.join("journal")).unwrap();
    let media = fs::read(directory.join("media")).unwrap();
    let fragments = committed_fragments(&journal, &media);
    let fixture_samples = first_run.as_nanos() as i64 / NS_PER_SAMPLE;
    let complete = fixture_samples / SAMPLES;
    let reopen = reopen.unwrap();
    let tail_samples = fixture_samples % SAMPLES;
    assert!(
        fragments.iter().any(|fragment| {
            fragment.generation < reopen.generation
                && fragment.aac == Some([RATE, SAMPLES, 0, SAMPLES - tail_samples])
                && fragment.duration_ns == tail_samples * NS_PER_SAMPLE
        }),
        "fixture must stage the padded boundary packet"
    );
    let reopened_input = fragments
        .iter()
        .filter(|fragment| {
            fragment.generation == reopen.generation
                && fragment.aac == Some([RATE, SAMPLES, 0, 0])
                && fragment.duration_ns == SAMPLES * NS_PER_SAMPLE
        })
        .map(|fragment| fragment.presentation_ns)
        .min()
        .expect("fixture must stage a fully playable reopened AAC unit");
    assert!(reopened_input >= reopen.at.as_nanos() as i64 - NS_PER_SAMPLE);

    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let Publication::Ready(report) = publisher
        .submit(&reservation)
        .unwrap()
        .recv()
        .unwrap()
        .unwrap()
    else {
        panic!("A/V staging did not publish");
    };
    let decoded_frames = tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-select_streams",
            "a:0",
            "-show_frames",
            "-show_entries",
            "frame=pts,nb_samples",
            "-of",
            "csv=p=0",
            report.path.to_str().unwrap(),
        ],
        &[],
    );
    let frames: Vec<(i64, i64)> = std::str::from_utf8(&decoded_frames)
        .unwrap()
        .lines()
        .map(|line| {
            let (pts, samples) = line.split_once(',').unwrap();
            (pts.parse().unwrap(), samples.parse().unwrap())
        })
        .collect();
    assert!(frames.iter().all(|&(_, samples)| samples == SAMPLES));
    let video = packet_times(&report.path, "v:0");
    assert_eq!(video[0].0, 0);
    assert!((0..=76_923_077).contains(&report.playable_ns.start));
    assert_eq!(decode_frames(&report.path).len(), video.len() * 160 * 90);

    let timestamp_ns = |pts| report.playable_ns.start + pts * NS_PER_SAMPLE;
    let first = frames[0].0;
    let first_ns = timestamp_ns(first);
    // The independently delayed audio source starts on the session clock.
    assert!(
        (start_delay.as_nanos() as i64 - NS_PER_SAMPLE
            ..=start_delay.as_nanos() as i64 + 100_000_000)
            .contains(&first_ns)
    );
    let reopened = frames[complete as usize].0;
    let first_end = first + complete * SAMPLES;
    let gap = timestamp_ns(first_end)..timestamp_ns(reopened);
    assert!(gap.end - gap.start >= 100_000_000);
    // Reopening starts the attempt. The first fully playable staged unit
    // anchors resumed audio after source setup and AAC priming.
    assert!((gap.end - reopened_input).abs() <= NS_PER_SAMPLE);
    assert!(report.missing_audio_ns.iter().any(|span| {
        (span.start - gap.start).abs() <= NS_PER_SAMPLE
            && (span.end - gap.end).abs() <= NS_PER_SAMPLE
    }));

    let endpoint_ns = endpoint.as_nanos() as i64;
    let reopened_units = (endpoint_ns - gap.end) / (NS_PER_SAMPLE * SAMPLES);
    let expected_pts = (0..complete)
        .map(|index| first + index * SAMPLES)
        .chain((0..reopened_units).map(|index| reopened + index * SAMPLES));
    assert!(frames.iter().map(|frame| frame.0).eq(expected_pts));
    let audio_end = timestamp_ns(reopened + reopened_units * SAMPLES);
    assert!(audio_end <= report.playable_ns.end);
    let origin = (report.playable_ns.start * 90_000 + 500_000_000) / 1_000_000_000;
    let &(last, _) = video.last().unwrap();
    assert_eq!(origin + last, 401_538);
    let video_end = report.playable_ns.start + ((last + 6924) * 1_000_000_000 + 89_999) / 90_000;
    assert_eq!(report.playable_ns.end, video_end.max(audio_end));
    assert!(endpoint_ns - audio_end < SAMPLES * NS_PER_SAMPLE);

    let pcm = tool(
        "ffmpeg",
        &[
            "-v",
            "error",
            "-xerror",
            "-i",
            report.path.to_str().unwrap(),
            "-map",
            "0:a:0",
            "-f",
            "s16le",
            "pipe:1",
        ],
        &[],
    );
    assert_eq!(pcm.len() as i64, (complete + reopened_units) * SAMPLES * 2);
    // The generated 1 kHz tone begins at each integer session second.
    // Verify its onset in untrimmed decoded PCM on both sides of the gap.
    let audible = frames
        .iter()
        .zip(pcm.as_chunks::<{ 2 * SAMPLES as usize }>().0)
        .flat_map(|(&(pts, _), pcm)| {
            pcm.as_chunks::<2>()
                .0
                .iter()
                .enumerate()
                .filter(|&(_, sample)| i16::from_le_bytes(*sample).unsigned_abs() > 4000)
                .map(move |(index, _)| timestamp_ns(pts + index as i64))
        })
        .collect::<Vec<_>>();
    for second in [1, 3] {
        let marker = second * 1_000_000_000;
        let onset = audible
            .iter()
            .copied()
            .find(|&at| at >= marker - 50_000_000)
            .unwrap();
        assert!((onset - marker).abs() <= 50_000_000, "{second}: {onset}");
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn killed_writer_and_mux_recover_only_the_committed_prefix() {
    const CHILD: &str = "RECORDER_CRASH_FIXTURE";
    const DIRECTORY: &str = "RECORDER_CRASH_DIRECTORY";
    let settings = settings(&[("enabled = true", "enabled = false")]);
    if let Some(role) = std::env::var_os(CHILD) {
        let directory = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
        let reservation = reservation(directory);
        if role == "stage" {
            crash_staging_writer(&settings, reservation);
        } else {
            // The first complete GOP is larger than this allowance. The
            // kernel interrupts the worker while writing its destination-local
            // temporary. The staging and intent records are unaffected.
            let publisher = OriginalPublisher::new(&settings, 1).unwrap();
            publisher.recover(&reservation).unwrap();
            terminate_on_file_size(1536);
            let result = publisher.submit(&reservation).unwrap().recv();
            panic!("mux was expected to terminate: {result:?}");
        }
        panic!("writer was expected to terminate");
    }
    let archive = Archive::new();
    let reservation = archive.reserve_part();
    let directory = archive.0.join(&reservation.staging_name);
    let terminate = |role| {
        use std::{os::unix::process::ExitStatusExt, process::Command};
        let result = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "killed_writer_and_mux_recover_only_the_committed_prefix",
                "--ignored",
                "--nocapture",
            ])
            .env(CHILD, role)
            .env(DIRECTORY, &archive.0)
            .output()
            .unwrap();
        assert_eq!(
            result.status.signal(),
            Some(libc::SIGXFSZ),
            "{role}: {}",
            String::from_utf8_lossy(&result.stdout)
        );
    };
    terminate("stage");
    assert!(!directory.join("seal").exists());
    let journal = fs::read_to_string(directory.join("journal")).unwrap();
    let media = fs::read(directory.join("media")).unwrap();
    let fragments = committed_fragments(&journal, &media);
    assert_eq!(fragments.len(), 1);
    assert_eq!(media.len(), fragments[0].bytes.len() + 128);
    let lost: Vec<_> = journal
        .lines()
        .last()
        .unwrap()
        .split_ascii_whitespace()
        .collect();
    assert_eq!(lost[0], "intent");
    let lost_start = lost[4].parse::<i64>().unwrap();
    let lost_end = lost_start + lost[6].parse::<i64>().unwrap();

    terminate("mux");
    assert!(directory.join("publish").is_file());
    assert_eq!(
        directory.join("original.tmp").metadata().unwrap().len(),
        1536
    );
    assert!(!directory.join("outcome").exists());
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let Publication::Ready(report) = publisher
        .submit(&reservation)
        .unwrap()
        .recv()
        .unwrap()
        .unwrap()
    else {
        panic!("interrupted GOP did not recover");
    };
    assert!(report.unknown_end);
    assert_eq!(report.interrupted_fragment_ns, Some(lost_start..lost_end));
    assert!(
        report
            .missing_video_ns
            .iter()
            .any(|gap| gap.start <= lost_start && gap.end >= lost_end)
    );
    assert_eq!(decode_frames(&report.path).len(), 15 * 160 * 90);
    assert!(report.playable_ns.end <= lost_start + 1);

    // Reconcile restart with validated media still at the temporary name.
    drop(publisher);
    fs::rename(&report.path, directory.join("original.tmp")).unwrap();
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let outcome = directory.join("outcome");
    let saved = fs::read_to_string(&outcome).unwrap();
    let mut fields: Vec<_> = saved.split_ascii_whitespace().collect();
    fields[6] = "0"; // The recorded cut no longer matches the staged selection.
    fs::write(&outcome, fields.join(" ") + "\n").unwrap();
    assert_eq!(
        publisher.submit(&reservation).unwrap().recv().unwrap(),
        Err(PublicationError::InvalidJournal)
    );
    assert!(!report.path.exists());
    fs::write(outcome, saved).unwrap();
    assert_eq!(
        publisher
            .submit(&reservation)
            .unwrap()
            .recv()
            .unwrap()
            .unwrap(),
        Publication::Ready(report.clone())
    );
    assert_eq!(decode_frames(&report.path).len(), 15 * 160 * 90);

    // Resume reclamation after the caller recorded its acknowledgement
    // and the worker detached the staging directory.
    drop(publisher);
    let reclaim = archive
        .0
        .join(format!(".reclaim~{}", reservation.staging_name));
    fs::rename(directory, &reclaim).unwrap();
    fs::File::open(&archive.0).unwrap().sync_all().unwrap();
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    assert_eq!(
        publisher
            .submit(&reservation)
            .unwrap()
            .recv()
            .unwrap()
            .unwrap(),
        Publication::Acknowledged
    );
    assert!(!reclaim.exists());
    assert!(report.path.is_file());
}

fn terminate_on_file_size(bytes: u64) {
    // SAFETY: this test is running in a disposable process. The signal
    // and resource limit apply to its threads and no other test.
    unsafe {
        libc::signal(libc::SIGXFSZ, libc::SIG_DFL);
        let limit = libc::rlimit {
            rlim_cur: bytes,
            rlim_max: bytes,
        };
        assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
    }
}

fn crash_staging_writer(settings: &Settings, reservation: PartReservation) {
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let capture = Capture::new(settings)
        .start_synthetic(SyntheticInput::default())
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected start");
    };
    let directory = reservation.event_directory.join(&reservation.staging_name);
    let mut stage = PartStager::start(recording, &monitor, Duration::ZERO, reservation).unwrap();
    poll_until(&mut monitor, |monitor, update| {
        if let Some(first) = monitor.units().next()
            && update.settled_through_ns >= span(first.info()).end
        {
            let end = Duration::from_nanos(span(first.info()).end as u64);
            stage.collect(monitor, end).unwrap();
        }
        fs::read_to_string(directory.join("journal"))
            .unwrap()
            .lines()
            .any(|line| line == "commit 0")
    });
    let bytes = directory.join("media").metadata().unwrap().len();
    terminate_on_file_size(bytes + 128);
    poll_until(&mut monitor, |monitor, _| {
        stage.collect(monitor, seconds(2.5)).unwrap();
        false
    });
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn saturated_writer_keeps_capture_and_lifecycle_independent_of_publication() {
    if let Some(directory) =
        pause_first_probe("saturated_writer_keeps_capture_and_lifecycle_independent_of_publication")
    {
        run_saturated_writer(&directory);
    }
}

fn pause_first_probe(test: &str) -> Option<PathBuf> {
    use std::{os::unix::fs::PermissionsExt, process::Command as ProcessCommand};

    const DIRECTORY: &str = "RECORDER_PAUSED_PROBE_DIRECTORY";
    let Some(directory) = std::env::var_os(DIRECTORY).map(PathBuf::from) else {
        // Isolate the probe wrapper to this fixture's process. Other media
        // tests continue to use FFprobe directly.
        let archive = Archive::new();
        let original_path = std::env::var_os("PATH").unwrap();
        let path = std::env::join_paths(
            std::iter::once(archive.0.clone()).chain(std::env::split_paths(&original_path)),
        )
        .unwrap();
        let probe = archive.0.join("ffprobe");
        fs::write(
            &probe,
            r#"#!/bin/sh
set -eu
: > "$RECORDER_PAUSED_PROBE_DIRECTORY/probing"
while [ ! -f "$RECORDER_PAUSED_PROBE_DIRECTORY/resume" ]; do sleep 0.02; done
PATH="$RECORDER_ORIGINAL_PATH" exec ffprobe "$@"
"#,
        )
        .unwrap();
        fs::set_permissions(probe, fs::Permissions::from_mode(0o700)).unwrap();
        let child = ProcessCommand::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--ignored", "--nocapture"])
            .env(DIRECTORY, &archive.0)
            .env("RECORDER_ORIGINAL_PATH", original_path)
            .env("PATH", path)
            .output()
            .unwrap();
        assert!(
            child.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        return None;
    };
    Some(directory)
}

fn run_saturated_writer(probe_directory: &std::path::Path) {
    let archive = Archive::new();
    let settings = settings(&[]);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, settings.control_origins())
    else {
        panic!("armed startup must acquire")
    };
    let capture = Capture::new(&settings)
        .start_synthetic(SyntheticInput::default())
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected start");
    };
    let mut reservation = archive.reserve_part();
    reservation.queue_slots = 24;
    let directory = archive.0.join(&reservation.staging_name);
    let (paused, waiting) = std::sync::mpsc::channel();
    let (resume, release) = std::sync::mpsc::channel();
    let mut pause_first_video = Some(paused);
    let mut stage = PartStager::start_with_commit_observer(
        recording,
        &monitor,
        Duration::ZERO,
        reservation.clone(),
        move |unit| {
            if matches!(unit.codec, Codec::H264 { .. })
                && let Some(paused) = pause_first_video.take()
            {
                paused.send(()).unwrap();
                release.recv_timeout(seconds(12.0)).unwrap();
            }
        },
    )
    .unwrap();
    core.complete_media(MediaCompletion::RecordingStart(
        recording,
        EffectOutcome::Succeeded,
    ));
    let mut last_settled = 0;
    let mut through = Duration::ZERO;
    poll_until(&mut monitor, |monitor, update| {
        if let Some(sample) = update.observation {
            through = sample.at;
        }
        assert_eq!(stage.collect(monitor, through).unwrap(), None);
        last_settled = update.settled_through_ns;
        waiting.try_recv().is_ok()
    });
    let pause_until = last_settled + 2_600_000_000;
    poll_until(&mut monitor, |_, update| {
        update.settled_through_ns >= pause_until
    });
    let elapsed = Duration::from_nanos(pause_until as u64);
    let loss = stage.collect(&monitor, elapsed).unwrap().unwrap();
    assert_eq!(loss.reason, StageLossReason::QueueFull);
    resume.send(()).unwrap();
    poll_until(&mut monitor, |monitor, update| {
        if let Some(sample) = update.observation.filter(|sample| sample.at > elapsed) {
            through = sample.at;
            assert_eq!(stage.collect(monitor, through).unwrap(), Some(loss));
            return true;
        }
        false
    });
    assert_eq!(
        core.stop_recording(),
        Some(MediaEffect::Finalize(recording))
    );
    let sealed = stage.seal().unwrap();
    assert_eq!(
        core.complete_media(MediaCompletion::Finalization(
            recording,
            EffectOutcome::Succeeded
        )),
        None
    );
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let pending = publisher.submit(&reservation).unwrap();
    poll_until(&mut monitor, |_, _| {
        probe_directory.join("probing").is_file()
    });
    let Some(MediaEffect::StartRecording(retriggered)) = core.detector_activity(session, true)
    else {
        panic!("new recording must start while publication is outstanding");
    };
    assert_ne!(recording, retriggered);
    let mut next = archive.reserve_part();
    next.incident_id += 1;
    next.part_id += 1;
    next.staging_name = "part-24.stage".into();
    next.publication_name = "part-24.mp4".into();
    let mut next = PartStager::start(retriggered, &monitor, through, next).unwrap();
    core.complete_media(MediaCompletion::RecordingStart(
        retriggered,
        EffectOutcome::Succeeded,
    ));
    poll_until(&mut monitor, |monitor, update| {
        let Some(sample) = update.observation.filter(|sample| sample.at > through) else {
            return false;
        };
        through = sample.at;
        assert_eq!(next.collect(monitor, through).unwrap(), None);
        true
    });
    let ControlResult::WriteIntent(intent) = core.request(
        ControlOrigin {
            actor: Some(settings.control_origins()[0].0),
            route: Some(settings.control_origins()[0].1),
        },
        Command::Disarm,
    ) else {
        panic!("disarm must persist intent")
    };
    assert_eq!(
        core.complete_intent(intent, EffectOutcome::Succeeded),
        Some(IntentCompletion::Acknowledged {
            desired: DesiredState::Disarmed,
            media: Some(MediaEffect::Finalize(retriggered))
        }),
    );
    next.seal_interrupted(through).unwrap();
    assert_eq!(
        core.complete_media(MediaCompletion::Finalization(
            retriggered,
            EffectOutcome::Succeeded
        )),
        Some(MediaEffect::Release(session)),
    );
    monitor.stop_capture().unwrap();
    core.complete_media(MediaCompletion::Release(session, EffectOutcome::Succeeded));
    assert_eq!(
        pending.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    );
    fs::write(probe_directory.join("resume"), []).unwrap();
    let Publication::Ready(report) = pending.recv().unwrap().unwrap() else {
        panic!("saturated staging lost its committed prefix");
    };
    assert_eq!(
        report.staging_loss.unwrap().reason,
        StageLossReason::QueueFull
    );
    let tail = report.missing_video_ns.last().unwrap();
    assert_eq!(tail.end, sealed.selected_ns.end);
    assert!(tail.start < elapsed.as_nanos() as i64);
    let packets = packet_times(&report.path, "v:0");
    let &(pts, duration) = packets.last().unwrap();
    let decoded_end = report.playable_ns.start + (pts + duration) * 1_000_000_000 / 90_000;
    assert!(decoded_end <= tail.start + 11_112);
    assert_eq!(decode_frames(&report.path).len(), packets.len() * 160 * 90);
    let total: u64 = fs::read_dir(&directory)
        .unwrap()
        .map(|file| file.unwrap().metadata().unwrap().len())
        .sum();
    assert!(total <= reservation.staged_bytes);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn original_cap_falls_back_to_a_closed_gop_and_counts_pre_roll() {
    check_original_cap(None);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn probed_video_tail_above_the_cap_retries_an_earlier_gop() {
    if let Some(directory) =
        pause_first_probe("probed_video_tail_above_the_cap_retries_an_earlier_gop")
    {
        check_original_cap(Some(&directory));
    }
}

fn check_original_cap(probe_directory: Option<&std::path::Path>) {
    let archive = Archive::new();
    let settings = settings(&[
        ("max_recording_seconds = 3600", "max_recording_seconds = 4"),
        ("pre_roll_seconds = 3", "pre_roll_seconds = 2"),
    ]);
    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("armed startup must acquire");
    };
    let capture = Capture::new(&settings)
        .start_synthetic(SyntheticInput {
            audio: SyntheticTrack {
                first_run: Some(seconds(0.05)),
                fail_reopens: true,
                ..SyntheticTrack::default()
            },
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected start");
    };
    let reservation = archive.reserve_part();
    let trigger = seconds(2.2);
    let endpoint = seconds(5.275);
    let mut stage = PartStager::start(recording, &monitor, trigger, reservation.clone()).unwrap();
    poll_until(&mut monitor, |monitor, _| {
        assert_eq!(stage.collect(monitor, endpoint).unwrap(), None);
        stage.ready_to_seal()
    });
    let _ = stage.seal().unwrap();
    monitor.stop_capture().unwrap();
    let publisher = OriginalPublisher::new(&settings, 1).unwrap();
    let pending = publisher.submit(&reservation).unwrap();
    let expected_seconds = if let Some(directory) = probe_directory {
        let deadline = Instant::now() + seconds(5.0);
        while !directory.join("probing").is_file() {
            assert!(
                Instant::now() < deadline,
                "publication did not reach FFprobe"
            );
            thread::sleep(Duration::from_millis(5));
        }
        let temporary = archive
            .0
            .join(&reservation.staging_name)
            .join("original.tmp");
        extend_last_video_sample(&temporary);
        fs::write(directory.join("resume"), []).unwrap();
        3
    } else {
        4
    };
    let Publication::Ready(report) = pending.recv().unwrap().unwrap() else {
        panic!("expected a capped playable prefix");
    };
    assert!(!report.has_audio);
    assert!(report.video_only_degraded);
    assert_eq!(report.missing_audio_ns, vec![report.selected_ns.clone()]);
    let playable = &report.playable_ns;
    assert!(playable.start < trigger.as_nanos() as i64);
    assert_eq!(
        playable.end - playable.start,
        expected_seconds * 1_000_000_000
    );
    let excluded = report.excluded_tail_ns.unwrap();
    assert!(excluded.start.abs_diff(playable.end) <= 1);
    assert_eq!(excluded.end, endpoint.as_nanos() as i64);
    let packets = packet_times(&report.path, "v:0");
    assert_eq!(packets.len() as i64, expected_seconds * 15);
    assert_eq!(
        packets.last().unwrap().0 + packets.last().unwrap().1,
        expected_seconds * 90_000
    );
    assert_eq!(decode_frames(&report.path).len(), packets.len() * 160 * 90);
}

fn extend_last_video_sample(path: &std::path::Path) {
    use std::os::unix::fs::FileExt;

    let data = fs::read(path).unwrap();
    // Increase the last sample's trun duration by one tick while leaving
    // the movie header and all packet presentation timestamps unchanged.
    let offsets: Vec<_> = data
        .windows(8)
        .enumerate()
        .filter_map(|(offset, header)| {
            (header == b"trun\0\0\x07\x01").then_some(offset + header.len())
        })
        .collect();
    assert_eq!(offsets.len(), 4);
    let offset = *offsets.last().unwrap();
    let count = u32::from_be_bytes(data[offset..offset + 4].try_into().unwrap()) as usize;
    assert_eq!(count, 15);
    let last_duration = offset + 8 + (count - 1) * 12;
    let ticks = u32::from_be_bytes(data[last_duration..last_duration + 4].try_into().unwrap());
    assert_eq!(ticks, 6_000);
    let file = fs::OpenOptions::new().write(true).open(path).unwrap();
    file.write_all_at(&(ticks + 1).to_be_bytes(), last_duration as u64)
        .unwrap();
    file.sync_all().unwrap();
}

fn stage_archive_prefix(
    settings: &Settings,
    producer: &nas_surveillance::storage::MediaProducer<'_>,
    interrupted: bool,
) -> nas_surveillance::storage::RecordingAllocation {
    use nas_surveillance::{
        recording::ArchiveStageRequest,
        storage::{RecordingLimits, RecordingStart},
    };

    let (mut core, Some(MediaEffect::Acquire(session))) =
        Orchestrator::new(DesiredState::Armed, &[])
    else {
        panic!("expected acquisition");
    };
    let capture = Capture::new(settings)
        .start_synthetic(SyntheticInput::default())
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));
    let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
        panic!("expected recording start");
    };
    let mut stager = PartStager::start_archive(
        recording,
        &monitor,
        Duration::ZERO,
        producer,
        ArchiveStageRequest {
            start: RecordingStart::Incident {
                triggered_at_ms: 100,
            },
            limits: RecordingLimits {
                source: 2 * 1024 * 1024,
                output: 2 * 1024 * 1024,
                journal_fragments: 256 * 1024,
                journal_terminal: 256,
            },
            now_ms: 100,
            queue_slots: 256,
        },
    )
    .unwrap();
    let allocation = stager.archive_allocation().unwrap();
    let endpoint = seconds(2.5);
    poll_until(&mut monitor, |monitor, _| {
        assert_eq!(stager.collect(monitor, endpoint).unwrap(), None);
        stager.ready_to_seal()
    });
    if interrupted {
        // Draining without a seal simulates interrupted staging. The
        // complete committed prefix remains available after reopen.
        drop(stager);
    } else {
        assert_eq!(stager.seal_archive(None).unwrap(), allocation);
    }
    monitor.stop_capture().unwrap();
    allocation
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn archive_handoff_decodes_sealed_av_and_reopened_interrupted_video() {
    use nas_surveillance::{
        recording::{ArchivePublication, publish_archive},
        storage::{MediaError, MediaProducer, MediaStorage},
    };
    use std::sync::Mutex;

    for (pending, edit_outcome) in [(0, false), (0, true), (1, false), (2, false), (3, false)] {
        let interrupted = pending != 0;
        let reset = pending == 2;
        let archive = Archive::new();
        let recording_path = archive.0.join("recordings");
        let state = archive.0.join("state");
        let spool = archive.0.join("spool");
        let configuration = |floor| {
            settings(&[
                ("/data/recordings", recording_path.to_str().unwrap()),
                ("/data/state", state.to_str().unwrap()),
                ("/data/spool", spool.to_str().unwrap()),
                ("10000000000", floor),
                (
                    "enabled = true",
                    if interrupted {
                        "enabled = false"
                    } else {
                        "enabled = true"
                    },
                ),
            ])
        };
        let settings = configuration("1");
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let producer = MediaProducer::new(&storage);
        let allocation = stage_archive_prefix(&settings, &producer, interrupted);
        assert_eq!(
            producer.publish(allocation.media, 200, &[]),
            Err(MediaError::Unavailable)
        );
        assert_eq!(
            storage.lock().unwrap().publish(allocation.media, 200, &[]),
            Err(MediaError::Unavailable)
        );
        drop(storage);

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let db_path = state.join("surveillance.db");
        let path = recording_path.join(allocation.part.archive_name());
        let db = rusqlite::Connection::open(&db_path).unwrap();
        if interrupted {
            // Recover only the checkpointed bytes after interrupted writeback.
            db.execute(
                "UPDATE media SET handoff_pending = ?1, handoff_guard_generation = output_generation",
                [pending],
            )
                .unwrap();
            use std::io::Write;
            fs::OpenOptions::new()
                .append(true)
                .open(recording_path.join("media-1.journal"))
                .unwrap()
                .write_all(b"end ")
                .unwrap();
        }
        if reset {
            // The output inode was already truncated when reset was interrupted.
            let output = recording_path.join("media-1.output");
            fs::OpenOptions::new()
                .write(true)
                .open(output)
                .unwrap()
                .set_len(0)
                .unwrap();
            fs::write(recording_path.join("media-1.output-1"), b"foreign").unwrap();
            fs::write(&path, b"foreign destination").unwrap();
            let pressure = configuration("9223372036854775807");
            let full = Mutex::new(MediaStorage::open(&pressure).unwrap());
            for _ in 0..10 {
                assert!(matches!(
                    publish_archive(&MediaProducer::new(&full), allocation.media, &pressure, now),
                    Err(
                        nas_surveillance::recording::ArchivePublicationError::Storage(
                            MediaError::Pressure
                        )
                    )
                ));
            }
            assert_eq!(
                full.lock().unwrap().writers_after(None).unwrap(),
                [allocation.media]
            );
            let (attempt, conflicts) = db.query_row(
                "SELECT replacement_attempt, (SELECT count(*) FROM recording_conflicts) FROM media",
                [], |row| Ok((row.get::<_, u8>(0)?, row.get::<_, u8>(1)?)),
            ).unwrap();
            assert!(attempt <= 1);
            assert_eq!(conflicts, 0);
        }
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        if !interrupted {
            // Fail the transaction after the outcome is synced but before
            // acceptance. Reopen through the public recorder on the same row.
            db.execute_batch(
                "CREATE TRIGGER stop_acceptance BEFORE UPDATE OF phase ON media
                 WHEN NEW.phase = 'publishing' BEGIN
                     SELECT raise(ABORT, 'acceptance fixture');
                 END;",
            )
            .unwrap();
        }

        assert_eq!(
            storage.lock().unwrap().writers_after(None).unwrap(),
            [allocation.media]
        );
        let first = publish_archive(
            &MediaProducer::new(&storage),
            allocation.media,
            &settings,
            now,
        );
        let binding = || {
            db.query_row(
                "SELECT generation, claim, bytes, closed_ms FROM recording_outcomes",
                [],
                |row| {
                    Ok((
                        row.get::<_, u64>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, u64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                },
            )
            .unwrap()
        };
        let accepted_binding = binding();
        if reset {
            assert!(matches!(
                first.unwrap(),
                ArchivePublication::Accepted { ready: false, .. }
            ));
            assert_eq!(fs::read(&path).unwrap(), b"foreign destination");
            assert_eq!(
                fs::read(recording_path.join("media-1.output-1")).unwrap(),
                b"foreign"
            );
            fs::remove_file(&path).unwrap();
        } else if interrupted {
            assert!(matches!(
                first.unwrap(),
                ArchivePublication::Accepted { ready: true, .. }
            ));
        } else {
            assert!(first.is_err());
            assert!(!path.exists());
            assert_eq!(
                db.query_row("SELECT count(*) FROM media_jobs", [], |row| row
                    .get::<_, u64>(0))
                    .unwrap(),
                0
            );
            assert!(
                publish_archive(
                    &MediaProducer::new(&storage),
                    allocation.media,
                    &settings,
                    now + 1
                )
                .is_err()
            );
            assert_eq!(binding(), accepted_binding);
            if edit_outcome {
                // A same-length change to the saved inode invalidates the outcome
                // even though the claim and length still match.
                use std::os::unix::fs::FileExt;
                fs::OpenOptions::new()
                    .write(true)
                    .open(recording_path.join("media-1.output"))
                    .unwrap()
                    .write_all_at(b"x", 4)
                    .unwrap();
            }
            db.execute_batch("DROP TRIGGER stop_acceptance").unwrap();
        }
        drop(storage);
        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        let result = publish_archive(
            &MediaProducer::new(&storage),
            allocation.media,
            &settings,
            now + 1,
        )
        .unwrap();
        let final_binding = binding();
        if edit_outcome {
            assert!(final_binding.0 > accepted_binding.0);
            assert_eq!(final_binding.1, accepted_binding.1);
            assert_eq!(final_binding.2, accepted_binding.2);
            assert_eq!(final_binding.3, accepted_binding.3);
        } else {
            assert_eq!(final_binding, accepted_binding);
        }
        drop(db);
        let ArchivePublication::Accepted {
            playable_ns,
            ready: true,
        } = &result
        else {
            panic!("expected ready archive, got {result:?}");
        };
        assert!(playable_ns.end > playable_ns.start);
        assert!(!decode_frames(&path).is_empty());
        let streams = tool(
            "ffprobe",
            &[
                "-v",
                "error",
                "-show_entries",
                "stream=codec_name",
                "-of",
                "csv=p=0",
                path.to_str().unwrap(),
            ],
            &[],
        );
        assert_eq!(
            streams,
            if interrupted {
                &b"h264\n"[..]
            } else {
                &b"h264\naac\n"[..]
            }
        );
        if !interrupted {
            let pcm = tool(
                "ffmpeg",
                &[
                    "-v",
                    "error",
                    "-xerror",
                    "-i",
                    path.to_str().unwrap(),
                    "-map",
                    "0:a:0",
                    "-f",
                    "s16le",
                    "pipe:1",
                ],
                &[],
            );
            assert!(!pcm.is_empty());
        }
        let mut store = storage.into_inner().unwrap();
        assert!(store.writers_after(None).unwrap().is_empty());
        assert!(
            store
                .automatic_jobs_after_at(allocation.media, None, now)
                .unwrap()
                .is_empty()
        );
        store.fail_preview(allocation.part.incident).unwrap();
        let jobs = store
            .automatic_jobs_after_at(allocation.media, None, now)
            .unwrap();
        assert_eq!(jobs.len(), 1);
        drop(store);

        let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
        assert_eq!(
            publish_archive(
                &MediaProducer::new(&storage),
                allocation.media,
                &settings,
                now + 1
            )
            .unwrap(),
            result
        );
        assert_eq!(
            storage
                .lock()
                .unwrap()
                .automatic_jobs_after_at(allocation.media, None, now)
                .unwrap(),
            jobs
        );
        let mut store = storage.into_inner().unwrap();
        let mut preparation = store.begin_delivery(jobs[0].0, now).unwrap();
        let bytes =
            std::io::copy(&mut preparation.source().unwrap(), &mut std::io::sink()).unwrap();
        assert_eq!(bytes, fs::metadata(path).unwrap().len());
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn archive_startup_retries_the_same_replacement_after_headroom_returns() {
    use nas_surveillance::{
        delivery::{
            DeliveryAdapter, DeliveryLoop, DeliveryNotice, Dispatch, NoticeOutcome, Operation,
            PartRequest, PayloadError, PayloadIo, PreparedPart, PreparedReader, SendOutcome,
            SourceReader,
        },
        storage::{
            MediaError, MediaProducer, MediaStorage, PreviewRecovery, RecoveryFailure,
            RecoveryTransition, StartupProgress, StorageError, StoragePreflight,
        },
    };
    use std::{
        mem::MaybeUninit,
        os::{fd::AsRawFd, unix::fs::MetadataExt},
        sync::Mutex,
    };

    struct HeldRoute;

    impl PayloadIo for HeldRoute {
        fn read(&mut self, _: &mut [u8], _: &Operation) -> std::io::Result<usize> {
            unreachable!()
        }

        fn seek(&mut self, _: std::io::SeekFrom, _: &Operation) -> std::io::Result<u64> {
            unreachable!()
        }
    }

    impl DeliveryAdapter for HeldRoute {
        type Payload = Self;

        fn prepare(
            &self,
            _: SourceReader<'_>,
            _: PartRequest,
            _: u64,
            _: &Operation,
        ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
            panic!("the unresolved preview holds the route")
        }

        fn send(
            &self,
            _: &mut Dispatch<PreparedReader<Self::Payload>>,
            _: &Operation,
        ) -> SendOutcome {
            panic!("the unresolved preview holds the route")
        }

        fn notify(&self, _: DeliveryNotice, _: &Operation) -> NoticeOutcome {
            panic!("no delivery notice is due")
        }
    }

    fn available(directory: &fs::File) -> u64 {
        let mut stat = MaybeUninit::<libc::statvfs>::uninit();
        // SAFETY: The directory descriptor and output buffer are live.
        assert_eq!(
            unsafe { libc::fstatvfs(directory.as_raw_fd(), stat.as_mut_ptr()) },
            0
        );
        // SAFETY: fstatvfs succeeded.
        let stat = unsafe { stat.assume_init() };
        stat.f_frsize * stat.f_bavail
    }

    let fixture = Archive::new();
    let scratch = fixture.0.join("scratch");
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new().mode(0o700).create(&scratch).unwrap();
    let archive_path = fixture.0.join("recordings");
    let state_path = fixture.0.join("state");
    let spool_path = fixture.0.join("spool");
    let config = |floor: &str| {
        settings(&[
            ("/data/recordings", archive_path.to_str().unwrap()),
            ("/data/state", state_path.to_str().unwrap()),
            ("/data/spool", spool_path.to_str().unwrap()),
            ("/run/surveillance/scratch", scratch.to_str().unwrap()),
            ("10000000000", floor),
            ("enabled = true", "enabled = false"),
        ])
    };
    let settings = config("1");
    let storage = Mutex::new(MediaStorage::open(&settings).unwrap());
    let allocation = stage_archive_prefix(&settings, &MediaProducer::new(&storage), true);
    let output = archive_path.join("media-1.output");
    let ready = archive_path.join(allocation.part.archive_name());
    drop(storage);

    // Model an interrupted output write with synced credit on the old inode.
    fs::write(&output, [0x5a; 128 * 1024]).unwrap();
    let old_output = fs::File::open(&output).unwrap();
    old_output.sync_all().unwrap();
    let placed = old_output.metadata().unwrap().blocks() * 512;
    assert!(placed > 0);
    drop(old_output);
    let db = rusqlite::Connection::open(state_path.join("surveillance.db")).unwrap();
    db.execute(
        "UPDATE media SET handoff_pending = 2, handoff_guard_generation = output_generation,
                          handoff_output_placed = ?",
        [placed],
    )
    .unwrap();
    let saved = || {
        db.query_row(
            "SELECT id, source_identity, journal_identity, prefix_digest, source_bytes,
                journal_fragment_bytes + journal_terminal_bytes, output_bytes
         FROM media WHERE phase = 'writing'",
            [],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, u64>(4)?,
                    row.get::<_, u64>(5)?,
                    row.get::<_, u64>(6)?,
                ))
            },
        )
        .unwrap()
    };
    let original = saved();
    let reserved = original.4 + original.5 + original.6;
    let replacement = || {
        db.query_row(
            "SELECT replacement_attempt, output_identity IS NULL, handoff_output_placed,
                (SELECT bytes FROM media_usage WHERE spool = 0), (SELECT count(*) FROM media_jobs),
                (SELECT count(*) FROM recording_conflicts)
         FROM media",
            [],
            |row| {
                Ok((
                    row.get::<_, u8>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, u64>(2)?,
                    row.get::<_, u64>(3)?,
                    row.get::<_, u64>(4)?,
                    row.get::<_, u64>(5)?,
                ))
            },
        )
        .unwrap()
    };

    // Leave room on both sides of the floor for concurrent fixtures sharing
    // the filesystem. Only the fixture's own file is allocated and released.
    const MIB: u64 = 1024 * 1024;
    let directory = fs::File::open(&archive_path).unwrap();
    let filler = fixture.0.join("reserved-blocks");
    let file = fs::File::create(&filler).unwrap();
    // SAFETY: The descriptor is writable and the bounded range starts at zero.
    assert_eq!(
        unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, (256 * MIB) as libc::off_t) },
        0
    );
    file.sync_all().unwrap();
    let floor = available(&directory) + 64 * MIB;
    let pressure = config(&floor.to_string());
    let prepare =
        || MediaStorage::prepare(&pressure, StoragePreflight::check(&pressure).unwrap()).unwrap();
    let mut startup = prepare().startup_replay();
    while startup.progress() != StartupProgress::Complete {
        startup
            .advance(|| false, |_, _| PreviewRecovery::Recoverable)
            .unwrap();
    }
    let storage = startup.delivery_storage().unwrap();
    {
        let store = storage.lock().unwrap();
        assert_eq!(store.writers_after(None).unwrap(), [allocation.media]);
        assert_eq!(
            store.recovery_failures(),
            [RecoveryFailure {
                media: allocation.media,
                transition: RecoveryTransition::Recording,
                error: MediaError::Pressure,
            }]
        );
    }
    assert!(!output.exists());
    assert!(!ready.exists());
    assert_eq!(saved(), original);
    assert_eq!(replacement(), (1, true, 0, reserved, 0, 0));

    file.set_len(0).unwrap();
    file.sync_all().unwrap();
    drop(file);
    fs::remove_file(filler).unwrap();
    let restored = available(&directory);
    assert!(
        restored > floor + reserved,
        "released archive headroom: {restored} available, floor {floor}, grant {reserved}"
    );

    let scheduler = DeliveryLoop::new(storage.clone(), HeldRoute).unwrap();
    let handle = scheduler.handle();
    let delivery = thread::spawn(move || scheduler.run());
    handle.wake();
    let deadline = Instant::now() + seconds(12.0);
    let published = loop {
        let state = storage.lock().unwrap().recording_state(allocation.media);
        match state {
            Ok(Some(state)) if state.published_ms.is_some() => break true,
            Ok(Some(_)) | Err(MediaError::State(StorageError::Busy))
                if Instant::now() < deadline => {}
            _ => break false,
        }
        thread::sleep(Duration::from_millis(5));
    };
    handle.stop();
    delivery.join().unwrap().unwrap();
    assert!(published, "archive retry did not settle");
    assert!(!decode_frames(&ready).is_empty());
    let mut store = storage.lock().unwrap();
    assert!(store.recovery_failures().is_empty());
    assert_eq!(
        store
            .recording_state(allocation.media)
            .unwrap()
            .unwrap()
            .allocation,
        allocation
    );
    store.fail_preview(allocation.part.incident).unwrap();
    let jobs = store.automatic_jobs_after(allocation.media, None).unwrap();
    assert_eq!(jobs.len(), 1);
    let (outcomes, jobs_count, conflicts): (u64, u64, u64) = db
        .query_row(
            "SELECT (SELECT count(*) FROM recording_outcomes), (SELECT count(*) FROM media_jobs),
                (SELECT count(*) FROM recording_conflicts)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!((outcomes, jobs_count, conflicts), (1, 1, 0));
    drop(store);
    drop(storage);
    drop(startup);
    drop(db);

    let mut startup = prepare().startup_replay();
    while startup.progress() != StartupProgress::Complete {
        startup
            .advance(|| false, |_, _| PreviewRecovery::Recoverable)
            .unwrap();
    }
    let storage = startup.delivery_storage().unwrap();
    let store = storage.lock().unwrap();
    assert_eq!(
        store.automatic_jobs_after(allocation.media, None).unwrap(),
        jobs
    );
    assert!(store.recovery_failures().is_empty());
}

#[path = "fixtures/preview.rs"]
mod preview;
