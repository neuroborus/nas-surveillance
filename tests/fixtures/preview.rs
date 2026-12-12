use std::{
    os::unix::{
        fs::PermissionsExt,
        process::{CommandExt, ExitStatusExt},
    },
    path::Path,
    process::Command as ProcessCommand,
};

use nas_surveillance::{
    orchestrator::{RecordingId, SessionId},
    recording::preview_engine::{PreviewFailure, Request},
    storage::Storage,
};

use super::*;

#[path = "preview_descriptor.rs"]
mod descriptor;

struct Fixture {
    directory: PathBuf,
    settings: Settings,
}

impl Fixture {
    fn new(directory: &Path, changes: &[(&str, &str)]) -> Self {
        let state = directory.join("state");
        let spool = directory.join("spool");
        fs::create_dir_all(&spool).unwrap();
        let paths = [
            ("/data/state", state.to_str().unwrap()),
            ("/data/spool", spool.to_str().unwrap()),
        ];
        let settings = settings(&[paths.as_slice(), changes].concat());
        Self {
            directory: directory.to_owned(),
            settings,
        }
    }

    fn session(&self, input: SyntheticInput) -> (Orchestrator<'_>, RecordingMonitor, RecordingId) {
        let (mut core, Some(MediaEffect::Acquire(session))) =
            Orchestrator::new(DesiredState::Armed, self.settings.control_origins())
        else {
            panic!("armed startup must acquire");
        };
        let capture = Capture::new(&self.settings).start_synthetic(input).unwrap();
        let monitor = RecordingMonitor::new(session, capture, &self.settings);
        core.complete_media(MediaCompletion::Acquisition(
            session,
            EffectOutcome::Succeeded,
        ));
        let Some(MediaEffect::StartRecording(recording)) = core.start_recording() else {
            panic!("ready session must start recording");
        };
        (core, monitor, recording)
    }

    fn request(&self, trigger: Duration, epoch: SessionId) -> Request {
        // Use the canonical part identity from the same fixture database on
        // both sides of a process interruption.
        let mut storage = Storage::open(&self.settings).unwrap();
        let part = match storage.recent_incidents().unwrap().as_slice() {
            [] => storage.start_incident(10).unwrap(),
            [incident] => storage.parts_after(incident.id, None).unwrap()[0],
            _ => panic!("expected one fixture incident"),
        };
        Request {
            part,
            epoch,
            trigger_ns: trigger.as_nanos() as i64,
            end_ns: (trigger + seconds(5.0)).as_nanos() as i64,
            source_bytes: 8 * 1024 * 1024,
            journal_bytes: 256 * 1024,
            output_bytes: 512 * 1024,
        }
    }

    fn spool(&self) -> PathBuf {
        self.directory.join("spool")
    }

    fn stage(&self) -> PathBuf {
        self.spool().join("input.stage")
    }

    fn stager(
        &self,
        recording: RecordingId,
        monitor: &RecordingMonitor,
        trigger: Duration,
    ) -> PartStager {
        PartStager::start(
            recording,
            monitor,
            trigger,
            PartReservation {
                staging_name: "input.stage".into(),
                publication_name: "unused.mp4".into(),
                staged_bytes: 8 * 1024 * 1024,
                publication_bytes: 512 * 1024,
                fragment_limit: 640,
                queue_slots: 128,
                ..reservation(self.spool())
            },
        )
        .unwrap()
    }
}

fn owned_round_trip(
    fixture: &Fixture,
    request: Request,
    coverage_end_ns: i64,
    interrupted: bool,
) -> PathBuf {
    use nas_surveillance::{
        delivery::{Receipt, SendOutcome, SourceSpan},
        orchestrator::RouteId,
        storage::{MediaError, MediaProducer, MediaStorage, OwnedPreviewRequest, PreviewCustody},
    };
    use std::{
        fs::File,
        io::{Cursor, Read, Write},
        sync::{Mutex, atomic::AtomicBool},
    };

    let state = fixture.directory.join("owned-state");
    let archive = fixture.directory.join("owned-recordings");
    let spool = fixture.directory.join("owned-spool");
    let configure = |cap: &str| {
        settings(&[
            ("/data/state", state.to_str().unwrap()),
            ("/data/recordings", archive.to_str().unwrap()),
            ("/data/spool", spool.to_str().unwrap()),
            ("10000000000", "1"),
            ("delivery_routes = [2]", "delivery_routes = [2, 3]"),
            ("536870912", cap),
        ])
    };
    let settings = configure("536870912");
    let now = 20_000;
    let mut store = MediaStorage::open_for_owned_previews(&settings).unwrap();
    let part = store
        .start_owned_preview_incident(OwnedPreviewRequest {
            epoch: request.epoch,
            trigger_ns: request.trigger_ns,
            end_ns: request.end_ns,
            clock_ns: request.trigger_ns,
            clock_ms: 10_000,
            source_bytes: request.source_bytes,
            journal_bytes: request.journal_bytes,
            output_bytes: request.output_bytes,
            custody: PreviewCustody::Independent,
        })
        .unwrap();
    if interrupted {
        store
            .close_owned_preview(part.incident, request.epoch, coverage_end_ns)
            .unwrap();
    }
    let archive_media = store.begin_archive(part).unwrap();
    let mut writer = store.grow(archive_media, 1, 4).unwrap().output.unwrap();
    writer.write_all(b"clip").unwrap();
    drop(writer);
    store.publish(archive_media, now, &[]).unwrap();
    assert!(
        store
            .automatic_jobs_after_at(archive_media, None, now)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.begin_preview(part.incident),
        Err(MediaError::Unavailable)
    );

    let storage = Mutex::new(store);
    let producer = MediaProducer::new(&storage);
    let source = File::open(fixture.stage().join("media")).unwrap();
    let journal = File::open(fixture.stage().join("journal")).unwrap();
    let (source_end, journal_records) =
        descriptor::checked_offsets(&fixture.stage().join("journal"));
    let produce = |producer: &MediaProducer<'_>, interrupted: bool, coverage_end_ns: i64| {
        producer.produce_owned_preview(
            part.incident,
            Some(nas_surveillance::storage::OwnedPreviewInput {
                request: Request { part, ..request },
                source: &source,
                journal: &journal,
                source_end,
                journal_records: journal_records.clone(),
                coverage_end_ns,
                interrupted,
            }),
            now,
            Instant::now() + seconds(30.0),
            &AtomicBool::new(false),
        )
    };
    let (storage, preview) = if interrupted {
        assert_eq!(
            produce(&producer, false, request.end_ns),
            Err(MediaError::Unavailable)
        );
        assert!(
            storage
                .lock()
                .unwrap()
                .writers_after(None)
                .unwrap()
                .is_empty()
        );
        let preview = produce(&producer, true, coverage_end_ns).unwrap();
        (storage, preview)
    } else {
        let db = rusqlite::Connection::open(state.join("surveillance.db")).unwrap();
        db.execute_batch(
            "CREATE TRIGGER stop_preview_acceptance BEFORE UPDATE OF phase ON media
             WHEN NEW.owned_preview = 1 AND NEW.phase = 'publishing'
             BEGIN SELECT raise(ABORT, 'fixture interruption'); END;",
        )
        .unwrap();
        assert!(produce(&producer, false, coverage_end_ns).is_err());
        assert_eq!(fs::read_dir(&spool).unwrap().count(), 3);
        let (generation, dirty): (u64, bool) = db
            .query_row(
                "SELECT output_generation, output_dirty FROM media WHERE owned_preview = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((generation, dirty), (1, true));
        let lower_cap = storage.lock().unwrap().owned_preview_spool_minimum() - 1;
        db.execute_batch("DROP TRIGGER stop_preview_acceptance")
            .unwrap();
        drop(storage);
        let lower = configure(&lower_cap.to_string());
        assert!(matches!(
            MediaStorage::open_for_owned_previews(&lower),
            Err(MediaError::Pressure)
        ));
        let storage = Mutex::new(MediaStorage::open(&lower).unwrap());
        let preview_id: i64 = db
            .query_row("SELECT id FROM media WHERE owned_preview = 1", [], |row| {
                row.get(0)
            })
            .unwrap();
        let foreign = spool.join(format!("preview-{preview_id}.mp4"));
        fs::write(&foreign, b"foreign").unwrap();
        let resume = |storage: &Mutex<MediaStorage>| {
            MediaProducer::new(storage).produce_owned_preview(
                part.incident,
                None,
                now,
                Instant::now() + seconds(30.0),
                &AtomicBool::new(false),
            )
        };
        assert_eq!(resume(&storage), Err(MediaError::Unavailable));
        let jobs_before: Vec<i64> = db
            .prepare("SELECT id FROM media_jobs WHERE kind = 'preview' ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(jobs_before.len(), 2);
        let output = spool.join(format!("media-{preview_id}.output-0"));
        let mut edited = fs::OpenOptions::new().write(true).open(output).unwrap();
        edited.write_all(b"corrupted").unwrap();
        edited.sync_all().unwrap();
        drop(storage);
        let storage = Mutex::new(MediaStorage::open(&lower).unwrap());
        assert_eq!(fs::read(&foreign).unwrap(), b"foreign");
        let preview = resume(&storage).unwrap();
        let jobs_after: Vec<i64> = db
            .prepare("SELECT id FROM media_jobs WHERE kind = 'preview' ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(jobs_after, jobs_before);
        assert_eq!(fs::read(&foreign).unwrap(), b"foreign");
        fs::remove_file(foreign).unwrap();
        let generation: u64 = db
            .query_row(
                "SELECT preview_final_generation FROM media WHERE owned_preview = 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(generation, 3);
        (storage, preview)
    };
    let producer = MediaProducer::new(&storage);
    assert_eq!(
        producer
            .produce_owned_preview(
                part.incident,
                None,
                now,
                Instant::now() + seconds(5.0),
                &AtomicBool::new(false),
            )
            .unwrap(),
        preview
    );
    assert_eq!(fs::read_dir(&spool).unwrap().count(), 1);
    drop(storage);
    let mut store = MediaStorage::open(&settings).unwrap();
    let jobs = store.automatic_jobs_after_at(preview, None, now).unwrap();
    assert_eq!(
        jobs.iter().map(|&(_, route)| route).collect::<Vec<_>>(),
        [RouteId(2), RouteId(3)]
    );
    let mut prep = store.begin_delivery(jobs[0].0, now).unwrap();
    let mut bytes = Vec::new();
    prep.source().unwrap().read_to_end(&mut bytes).unwrap();
    let leased = fixture.directory.join("leased-owned.mp4");
    fs::write(&leased, &bytes).unwrap();
    let span = SourceSpan {
        start: 0,
        end: bytes.len() as u64,
    };
    let description = prep.describe(span, true, &mut Cursor::new(&bytes)).unwrap();
    store
        .record_delivery_part(&mut prep, description, now)
        .unwrap();
    let payload = prep.verify(span, true, Cursor::new(&bytes)).unwrap();
    let mut dispatch = store.dispatch_delivery(&mut prep, payload, now).unwrap();
    let mut sent = Vec::new();
    dispatch.read_to_end(&mut sent).unwrap();
    assert_eq!(sent, bytes);
    store
        .finish_delivery(&dispatch.complete(
            SendOutcome::Accepted(Receipt::new("synthetic-preview".into()).unwrap()),
            now,
        ))
        .unwrap();
    let archives = store
        .automatic_jobs_after_at(archive_media, None, now)
        .unwrap();
    assert_eq!(archives.len(), 1);
    assert_eq!(archives[0].1, RouteId(2));
    assert!(!store.reclaim_preview(preview).unwrap());
    assert_eq!(
        store.automatic_jobs_after_at(preview, None, now).unwrap(),
        [jobs[1]]
    );
    let mut second = store.begin_delivery(jobs[1].0, now).unwrap();
    let description = second
        .describe(span, true, &mut Cursor::new(&bytes))
        .unwrap();
    store
        .record_delivery_part(&mut second, description, now)
        .unwrap();
    let payload = second.verify(span, true, Cursor::new(&bytes)).unwrap();
    let send = store.dispatch_delivery(&mut second, payload, now).unwrap();
    let terminal = send.complete(SendOutcome::Rejected, now);
    store.finish_delivery(&terminal).unwrap();
    assert_eq!(
        store
            .automatic_jobs_after_at(archive_media, None, now)
            .unwrap()
            .len(),
        2
    );
    assert!(!store.reclaim_preview(preview).unwrap());
    drop(terminal);
    assert!(store.reclaim_preview(preview).unwrap());
    assert!(!store.reclaim_preview(preview).unwrap());
    assert_eq!(fs::read_dir(spool).unwrap().count(), 0);
    leased
}

fn stream_timing(path: &Path, stream: &str, clock: &str) -> (i64, i64) {
    let output = tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-select_streams",
            stream,
            "-show_entries",
            "stream=time_base,start_pts,duration_ts",
            "-of",
            "csv=p=0",
            path.to_str().unwrap(),
        ],
        &[],
    );
    let row = std::str::from_utf8(&output).unwrap();
    let fields = row.trim().split(',').collect::<Vec<_>>();
    assert_eq!(fields[0], clock);
    (fields[1].parse().unwrap(), fields[2].parse().unwrap())
}

fn picture_timestamps(path: &Path) -> Vec<i64> {
    let output = tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "frame=pts",
            "-of",
            "csv=p=0",
            path.to_str().unwrap(),
        ],
        &[],
    );
    std::str::from_utf8(&output)
        .unwrap()
        .lines()
        .filter(|line| !line.is_empty())
        .map(|line| line.split(',').next().unwrap().parse().unwrap())
        .collect()
}

fn assert_prefix_timing(path: &Path, duration_ns: i64) {
    let (start, duration) = stream_timing(path, "v:0", "1/1000000");
    assert_eq!((start + duration) * 1_000, duration_ns);
    let pts = picture_timestamps(path);
    assert!(start > 0 && start <= pts[0] && pts.last().unwrap() < &(start + duration));
    assert_eq!(decode_frames(path).len(), pts.len() * 160 * 90);
}

fn pcm(path: &Path) -> Vec<i16> {
    tool(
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
    )
    .as_chunks::<2>()
    .0
    .iter()
    .map(|&pair| i16::from_le_bytes(pair))
    .collect()
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn trigger_window_is_ready_while_original_is_open_and_keeps_mic_gap() {
    let archive = Archive::new();
    let fixture = Fixture::new(&archive.0, &[]);
    let (mut core, mut monitor, recording) = fixture.session(SyntheticInput {
        audio: SyntheticTrack {
            first_run: Some(seconds(3.2)),
            ..SyntheticTrack::default()
        },
        audio_reopen_delay: seconds(1.35),
        ..SyntheticInput::default()
    });
    let trigger = Duration::from_nanos(1_137_531_250);
    poll_until(&mut monitor, |_, update| {
        update
            .observation
            .is_some_and(|sample| sample.at >= trigger)
    });
    let request = fixture.request(trigger, recording.session());
    let mut preview = fixture.stager(recording, &monitor, trigger);
    let mut original =
        PartStager::start(recording, &monitor, trigger, archive.reserve_part()).unwrap();
    core.complete_media(MediaCompletion::RecordingStart(
        recording,
        EffectOutcome::Succeeded,
    ));
    let end = trigger + seconds(5.0);
    let mut now = trigger;
    poll_until(&mut monitor, |monitor, update| {
        if let Some(sample) = update.observation {
            now = now.max(sample.at);
        }
        assert_eq!(original.collect(monitor, now).unwrap(), None);
        assert_eq!(preview.collect(monitor, end).unwrap(), None);
        preview.ready_to_seal()
    });
    preview.seal().unwrap();
    let claims = descriptor::Claims::new(&fixture, request);
    let prepared = claims.prepare().unwrap();
    assert_eq!(prepared.selected_ns, request.trigger_ns..request.end_ns);
    assert!(prepared.audio);
    assert!(!archive.0.join("part-23.stage/seal").exists());
    let owned = owned_round_trip(&fixture, request, request.end_ns, false);
    assert_eq!(decode_frames(&owned).len(), 75 * 160 * 90);
    let (first, length) = stream_timing(&owned, "v:0", "1/1000000");
    assert!((first - 62_469).abs() <= 1);
    assert_eq!(first + length, 5_000_000);
    assert_eq!(stream_timing(&owned, "a:0", "1/16000"), (0, 80_000));
    assert_eq!(pcm(&owned).len(), 80_000);
    let output = claims.output.clone();

    let frames = decode_frames(&output);
    assert_eq!(frames.len(), 75 * 160 * 90);
    let (frames, _) = frames.as_chunks::<{ 160 * 90 }>();
    let (video_start, video_duration) = stream_timing(&output, "v:0", "1/1000000");
    assert!((video_start - 62_469).abs() <= 1);
    assert_eq!(video_start + video_duration, 5_000_000);
    let (audio_start, audio_duration) = stream_timing(&output, "a:0", "1/16000");
    assert_eq!((audio_start, audio_duration), (0, 80_000));
    let video_pts = picture_timestamps(&output);
    assert_eq!(video_pts.len(), 75);
    for (index, pts) in video_pts.iter().enumerate() {
        let source_ns = (18 + index as i64) * 1_000_000_000 / 15;
        assert!((pts * 1_000 - (source_ns - trigger.as_nanos() as i64)).abs() <= 1_000);
    }

    // Compare every decoded picture against independently decoded staged
    // GOPs on the capture frame grid. The first GOP predates the trigger.
    let stage = fixture.stage();
    let journal = fs::read_to_string(stage.join("journal")).unwrap();
    let bytes = fs::read(stage.join("media")).unwrap();
    let fragments = committed_fragments(&journal, &bytes);
    let first_frame = 18;
    let mut expected = Vec::new();
    for fragment in fragments.iter().filter(|f| f.codec == "h264-idr") {
        let start = (fragment.presentation_ns * 15 + 500_000_000) / 1_000_000_000;
        let decoded = tool(
            "ffmpeg",
            &[
                "-v", "error", "-xerror", "-f", "mpegts", "-i", "pipe:0", "-pix_fmt", "gray", "-f",
                "rawvideo", "pipe:1",
            ],
            fragment.bytes,
        );
        let (decoded_frames, _) = decoded.as_chunks::<{ 160 * 90 }>();
        for (index, frame) in decoded_frames.iter().enumerate() {
            if (first_frame..first_frame + 75).contains(&(start + index as i64)) {
                expected.push(frame[0] > 128);
            }
        }
    }
    assert_eq!(
        frames.iter().map(|f| f[0] > 128).collect::<Vec<_>>(),
        expected
    );

    let samples = pcm(&output);
    assert_eq!(samples.len(), 80_000);
    // Decode the staged AAC independently. The selected half-sample edge
    // must round forward to sample 18,201, including the straddling packet.
    let lead_in = trigger.as_nanos() as i64 - 2 * 64_000_000;
    let mut leading_packets = fragments
        .iter()
        .filter(|fragment| {
            fragment.codec == "aac-lc"
                && fragment.presentation_ns >= lead_in
                && fragment.presentation_ns < 1_300_000_000
        })
        .peekable();
    let first_packet = leading_packets.peek().unwrap().presentation_ns;
    let first_sample = (first_packet * 16_000 + 500_000_000) / 1_000_000_000;
    let source = leading_packets
        .flat_map(|fragment| fragment.bytes.iter().copied())
        .collect::<Vec<_>>();
    let reference = tool(
        "ffmpeg",
        &[
            "-v", "error", "-f", "aac", "-i", "pipe:0", "-f", "s16le", "pipe:1",
        ],
        &source,
    );
    let reference = reference
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&pair| i16::from_le_bytes(pair))
        .collect::<Vec<_>>();
    let expected = 18_201 - first_sample;
    let best_offset = (-2..=2).min_by_key(|offset| {
        (64..900)
            .map(|index| {
                let from_capture = reference[(index + expected + offset) as usize];
                let from_preview = samples[index as usize];
                let error = i64::from(from_capture) - i64::from(from_preview);
                error * error
            })
            .sum::<i64>()
    });
    assert_eq!(best_offset, Some(0), "decoded AAC moved the trigger sample");
    let audible = |index: usize| samples[index].unsigned_abs() > 4000;
    assert!(
        (0..900).any(audible),
        "the trigger falls inside the first tone"
    );
    for second in [2, 3, 5, 6] {
        let at = (second * 16_000 - 18_201) as usize;
        let tone = (at - 320..at + 320)
            .find(|&index| audible(index))
            .unwrap_or_else(|| panic!("missing tone near session second {second}"));
        let flash = frames
            .iter()
            .zip(&video_pts)
            .find(|(frame, pts)| {
                frame[0] > 128 && (**pts - (second * 1_000_000 - 1_137_531)).abs() < 90_000
            })
            .map(|(_, pts)| *pts)
            .unwrap_or_else(|| panic!("missing flash near session second {second}"));
        assert!((flash - (audio_start + tone as i64) * 1_000_000 / 16_000).abs() <= 90_000);
    }
    let missing = &samples[35_000..52_000];
    assert!(missing.iter().all(|sample| sample.unsigned_abs() <= 2));

    descriptor::assert_faststart(&prepared);
    claims.assert_exact_ceiling(prepared.len());
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn trigger_window_survives_quiet_stop() {
    let archive = Archive::new();
    let fixture = Fixture::new(
        &archive.0,
        &[
            ("enabled = true", "enabled = false"),
            ("quiet_seconds = 10", "quiet_seconds = 1"),
            ("fps = 5", "fps = 10"),
        ],
    );
    let (mut core, mut monitor, recording) = fixture.session(SyntheticInput {
        single_video_flash: true,
        ..SyntheticInput::default()
    });
    let mut trigger = None;
    poll_until(&mut monitor, |_, update| {
        let Some(sample) = update.observation else {
            return false;
        };
        if sample.detection.unwrap().transition == Some(Transition::Activated) {
            trigger = Some(sample.at);
        }
        trigger.is_some()
    });
    let trigger = trigger.unwrap();
    let request = fixture.request(trigger, recording.session());
    let mut preview = fixture.stager(recording, &monitor, trigger);
    let mut original =
        PartStager::start(recording, &monitor, trigger, archive.reserve_part()).unwrap();
    core.complete_media(MediaCompletion::RecordingStart(
        recording,
        EffectOutcome::Succeeded,
    ));
    let end = trigger + seconds(5.0);
    let mut stop = None;
    poll_until(&mut monitor, |monitor, update| {
        if let Some(sample) = update.observation {
            if sample.detection.unwrap().transition == Some(Transition::Stabilized) {
                stop = Some(sample.at);
                assert_eq!(
                    core.stop_recording(),
                    Some(MediaEffect::Finalize(recording))
                );
            }
            assert_eq!(
                original
                    .collect(monitor, stop.unwrap_or(sample.at.max(trigger)))
                    .unwrap(),
                None
            );
        }
        assert_eq!(preview.collect(monitor, end).unwrap(), None);
        assert!(!preview.ready_to_seal());
        stop.is_some() && original.ready_to_seal()
    });
    assert!(stop.unwrap() < end);
    original.seal().unwrap();
    core.complete_media(MediaCompletion::Finalization(
        recording,
        EffectOutcome::Succeeded,
    ));
    poll_until(&mut monitor, |monitor, _| {
        assert_eq!(preview.collect(monitor, end).unwrap(), None);
        preview.ready_to_seal()
    });
    preview.seal().unwrap();
    let claims = descriptor::Claims::new(&fixture, request);
    let prepared = claims.prepare().unwrap();
    assert!(!prepared.audio);
    assert_eq!(prepared.selected_ns, request.trigger_ns..request.end_ns);
    assert_eq!(decode_frames(&claims.output).len(), 75 * 160 * 90);
}

#[test]
#[ignore = "requires FFmpeg, FFprobe and cc"]
fn trigger_window_recovers_capture_and_descriptor_interruptions() {
    const TEST: &str = "preview::trigger_window_recovers_capture_and_descriptor_interruptions";
    const ROLE: &str = "PREVIEW_CRASH_ROLE";
    const DIRECTORY: &str = "PREVIEW_CRASH_DIRECTORY";
    let trigger = seconds(1.137);
    if let Some(role) = std::env::var_os(ROLE) {
        let root = PathBuf::from(std::env::var_os(DIRECTORY).unwrap());
        let fixture = Fixture::new(&root, &[]);
        if role == "capture" {
            let (_, mut monitor, recording) = fixture.session(SyntheticInput::default());
            let request = fixture.request(trigger, recording.session());
            let mut capture = fixture.stager(recording, &monitor, trigger);
            let journal_path = fixture.stage().join("journal");
            poll_until(&mut monitor, |monitor, update| {
                assert_eq!(
                    capture.collect(monitor, trigger + seconds(5.0)).unwrap(),
                    None
                );
                let journal = fs::read_to_string(&journal_path).unwrap_or_default();
                let mut lines = journal.lines();
                lines.next();
                let mut closed_video = 0;
                while let (Some(intent), Some(commit)) = (lines.next(), lines.next()) {
                    if intent.contains(" h264-idr ") && commit.starts_with("commit ") {
                        closed_video += 1;
                    }
                }
                update.settled_through_ns >= 3_300_000_000 && closed_video >= 3
            });
            assert!(!capture.ready_to_seal());
            assert_eq!(request.epoch, recording.session());
            fs::write(root.join("captured"), "").unwrap();
            loop {
                thread::park();
            }
        }
        let role = role.to_str().unwrap().strip_prefix("descriptor-").unwrap();
        descriptor::interruptible_worker(
            &fixture,
            fixture.request(trigger, descriptor::epoch(&fixture)),
            role,
        );
        return;
    }

    let archive = Archive::new();
    let fixture = Fixture::new(&archive.0, &[]);
    let mut child = descriptor::FixtureChild::launch(TEST, ROLE, "capture", DIRECTORY, &archive.0);
    let deadline = Instant::now() + seconds(12.0);
    while !archive.0.join("captured").is_file() {
        assert!(child.worker.try_wait().unwrap().is_none());
        assert!(Instant::now() < deadline, "capture checkpoint timed out");
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        child.kill_and_reap_group().unwrap().signal(),
        Some(libc::SIGKILL)
    );
    assert!(!fixture.stage().join("seal").exists());
    let request = fixture.request(trigger, descriptor::epoch(&fixture));
    let duration = descriptor::exercise_recovery(&fixture, request, TEST, ROLE, DIRECTORY);
    assert!((1_500_000_000..4_000_000_000).contains(&duration));
    let owned = owned_round_trip(&fixture, request, request.trigger_ns + duration, true);
    assert_prefix_timing(&owned, duration);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn trigger_window_prepares_video_only_after_disarm_or_camera_loss() {
    for camera_loss in [false, true] {
        let archive = Archive::new();
        let fixture = Fixture::new(&archive.0, &[("enabled = true", "enabled = false")]);
        let (mut core, mut monitor, recording) = fixture.session(SyntheticInput {
            video: SyntheticTrack {
                first_run: camera_loss.then(|| seconds(3.2)),
                ..SyntheticTrack::default()
            },
            ..SyntheticInput::default()
        });
        let trigger = seconds(1.137);
        let request = fixture.request(trigger, recording.session());
        let mut preview = fixture.stager(recording, &monitor, trigger);
        core.complete_media(MediaCompletion::RecordingStart(
            recording,
            EffectOutcome::Succeeded,
        ));
        let mut cutoff = trigger;
        poll_until(&mut monitor, |monitor, update| {
            cutoff = cutoff.max(Duration::from_nanos(update.settled_through_ns.max(0) as u64));
            assert_eq!(preview.collect(monitor, cutoff).unwrap(), None);
            if camera_loss {
                update.events.iter().any(|event| {
                    event.source == Source::Camera && matches!(event.kind, EventKind::Lost(_))
                })
            } else {
                cutoff >= seconds(3.0)
            }
        });
        if !camera_loss {
            let &(actor, route) = fixture.settings.control_origins().first().unwrap();
            let ControlResult::WriteIntent(intent) = core.request(
                ControlOrigin {
                    actor: Some(actor),
                    route: Some(route),
                },
                Command::Disarm,
            ) else {
                panic!("disarm must persist intent")
            };
            let mut storage = Storage::open(&fixture.settings).unwrap();
            assert_eq!(
                storage.apply_intent(&mut core, intent).unwrap(),
                Some(IntentCompletion::Acknowledged {
                    desired: DesiredState::Disarmed,
                    media: Some(MediaEffect::Finalize(recording)),
                })
            );
        }
        preview.seal_interrupted(cutoff).unwrap();
        monitor.stop_capture().unwrap();
        let claims = descriptor::Claims::new(&fixture, request);
        let prepared = claims.prepare().unwrap();
        assert!(!prepared.audio);
        let duration_ns = prepared.selected_ns.end - prepared.selected_ns.start;
        assert!(
            (1_500_000_000..3_000_000_000).contains(&duration_ns),
            "camera loss={camera_loss}: {duration_ns}"
        );
        assert_prefix_timing(&claims.output, duration_ns);
    }
}
