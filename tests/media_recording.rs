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
    orchestrator::{DesiredState, EffectOutcome, MediaCompletion, MediaEffect, Orchestrator},
    recording::{
        LossReason, MonitorUpdate, PartReservation, PartStager, RecordingMonitor, StageError,
        StageLossReason,
    },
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
        PartReservation {
            incident_id: 17,
            part_id: 23,
            event_directory: self.0.clone(),
            staging_name: "part-23.stage".into(),
            publication_name: "part-23.mp4".into(),
            staged_bytes: 2 * 1024 * 1024,
            publication_bytes: 2 * 1024 * 1024,
            fragment_limit: 512,
            queue_slots: 256,
        }
    }
}

struct StagedFragment<'a> {
    codec: String,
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

    let stage_path = archive.0.join(sealed.reservation.staging_name);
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
    assert!(!archive.0.join(sealed.reservation.publication_name).exists());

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
}

#[test]
#[ignore = "requires FFmpeg"]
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
    let stage_path = archive.0.join(part.reservation.staging_name);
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
}

#[test]
#[ignore = "requires FFmpeg"]
fn normal_stop_waits_for_the_gop_containing_stabilization() {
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
            ..SyntheticInput::default()
        })
        .unwrap();
    let mut monitor = RecordingMonitor::new(session, capture, &settings);
    core.complete_media(MediaCompletion::Acquisition(
        session,
        EffectOutcome::Succeeded,
    ));

    let mut staging = None;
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
    let path = archive.0.join(part.reservation.staging_name);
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
    monitor.stop_capture().unwrap();
}
