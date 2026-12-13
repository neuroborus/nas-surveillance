use super::*;
use crate::{
    adapters::telegram::{
        Failure,
        runtime::bind,
        tests::{
            async_response, lookup_client, request_bytes, use_storage_policy, with_hosted_send,
        },
    },
    service::runtime::{CheckedArchiveRuntime, StartupCancellation},
};
use std::{io::Write, process::Command as Process};

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn checked_hosted_delivery_normalizes_recorder_rollover_and_retries_sealed_part() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = Settings::parse(
        &fixture
            .archive_settings_text(true, "2001", 6, 2)
            .replace("output_fps = 10", "output_fps = 15")
            .replace("quiet_seconds = 1", "quiet_seconds = 10")
            .replace("retry_initial_seconds = 5", "retry_initial_seconds = 1"),
    )
    .unwrap();
    let checked = runtime::checked(&settings);
    let replay = MediaStorage::prepare(&settings, checked)
        .unwrap()
        .startup_replay();
    let store = replay.shared_storage();
    let startup = StartupCancellation::default();
    startup.claim().unwrap();
    let detector = TestSource::new(Effects::default(), None);
    let (capture_started, capture_wait) = mpsc::channel();
    let (sent, received) = mpsc::channel();
    let database = fixture.0.join("state/surveillance.db");
    let runtime: CheckedArchiveRuntime = CheckedArchiveRuntime::start_replay(
        settings,
        replay,
        startup,
        (),
        {
            let detector = detector.clone();
            move |capture, mode, cancelled| {
                assert!(matches!(mode, SourceMode::Surveillance));
                let capture = capture.start_synthetic_surveillance(
                    SyntheticInput::default(),
                    Arc::clone(cancelled),
                )?;
                capture_started
                    .send(Instant::now() - capture.elapsed())
                    .unwrap();
                Ok(Box::new(GeneratedSource {
                    capture,
                    detector: detector.clone(),
                    use_capture_clock: true,
                }))
            }
        },
        move |settings, control, store| {
            let mut client = lookup_client(settings);
            use_storage_policy(&mut client, store);
            let (client, _) = with_hosted_send(client, move |request| {
                let database = database.clone();
                let sent = sent.clone();
                async move {
                    if request.url().path().ends_with("/getUpdates") {
                        tokio::time::sleep(Duration::from_secs(1)).await;
                        return Ok(async_response(200, r#"{"ok":true,"result":[]}"#));
                    }
                    if request.url().path().ends_with("/sendVideo") {
                        let (video, kind, _) =
                            match_automatic_video(request, &database, 2001).await?;
                        let (release, gate) = tokio::sync::oneshot::channel();
                        sent.send((video, kind, release)).unwrap();
                        if !gate.await.map_err(|_| Failure::Exchange)? {
                            return Err(Failure::Exchange);
                        }
                    } else {
                        assert!(request.url().path().ends_with("/sendMessage"));
                        let body: serde_json::Value =
                            serde_json::from_slice(&request_bytes(request).await?).unwrap();
                        assert_eq!(body["chat_id"], 2001);
                    }
                    Ok(async_response(
                        200,
                        r#"{"ok":true,"result":{"message_id":63,"chat":{"id":2001}}}"#,
                    ))
                }
            });
            bind(control, client, store)
        },
    )
    .unwrap();
    let transport = Transport(runtime.control());
    let control = |command, desired| {
        eventually(|| match transport.reply(ALICE, command) {
            Reply::Acknowledged(state) if state == desired => Some(()),
            Reply::WriteFailed(StorageError::Busy) | Reply::Busy => None,
            result => panic!("unexpected intent result {result:?}"),
        });
    };
    control(Command::Arm, DesiredState::Armed);
    let start = capture_wait.recv_timeout(ARCHIVE_WAIT).unwrap();
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    // Confirm just after a frame boundary to leave a long leading edit
    // and a very short last frame in the exact five-second preview.
    const TRIGGER_MS: u64 = 867;
    thread::sleep(Duration::from_millis(TRIGGER_MS - 200).saturating_sub(start.elapsed()));
    detector.gray(TRIGGER_MS - 200, 1, 100, true);
    detector.gray(TRIGGER_MS, 1, 100, true);
    transport.actual(ActualState::Recording);

    let observation_interval = Duration::from_millis(200);
    let feed = || {
        let elapsed = start.elapsed();
        if elapsed >= detector.elapsed() + observation_interval {
            detector.gray(elapsed.as_millis() as u64, 1, 100, true);
        }
    };
    let db = fixture.connect();
    let recording_end = start + Duration::from_millis(8_500);
    let preview_deadline = Instant::now() + ARCHIVE_WAIT;
    let early_preview = eventually_within(ARCHIVE_WAIT, || {
        if Instant::now() >= recording_end {
            return Some(None);
        }
        feed();
        match received.try_recv() {
            Ok(send) => Some(Some(send)),
            Err(mpsc::TryRecvError::Empty) => None,
            Err(error) => panic!("preview transport closed: {error}"),
        }
    });
    let disarmed = early_preview.is_none();
    let (preview, kind, release) = early_preview.unwrap_or_else(|| {
        control(Command::Disarm, DesiredState::Disarmed);
        received
            .recv_timeout(preview_deadline.saturating_duration_since(Instant::now()))
            .unwrap()
    });
    assert_eq!(kind, "preview");
    let preview_path = fixture
        .0
        .join("spool")
        .join(format!("preview-{}.mp4", preview.media));
    assert_eq!(fs::read(&preview_path).unwrap(), preview.payload);
    release.send(true).unwrap();

    if !disarmed {
        while Instant::now() < recording_end {
            feed();
            thread::sleep(POLL.min(recording_end.saturating_duration_since(Instant::now())));
        }
        control(Command::Disarm, DesiredState::Disarmed);
    }
    let (first, kind, release) = received.recv_timeout(ARCHIVE_WAIT).unwrap();
    assert_eq!(kind, "archive");
    assert_eq!(first.incident, preview.incident);
    let part_path = |send: &CapturedAutomaticSend| {
        let part: i64 = db
            .query_row("SELECT part FROM media WHERE id = ?", [send.media], |row| {
                row.get(0)
            })
            .unwrap();
        fixture
            .0
            .join("recordings")
            .join(format!("part-{part}.mp4"))
    };
    let first_path = part_path(&first);
    let first_bytes = fs::read(&first_path).unwrap();
    let spool = store.lock().unwrap().checked_transfer_spool();
    let reserve_archive =
        || spool.reserve_shared(crate::storage::TransferLane::Archive, Instant::now() + WAIT);
    assert!(matches!(
        reserve_archive(),
        Err(crate::storage::MediaError::Pressure)
    ));
    release.send(false).unwrap();

    let mut successor = None;
    let mut retried = false;
    for _ in 0..2 {
        let (send, kind, release) = received.recv_timeout(ARCHIVE_WAIT).unwrap();
        assert_eq!(kind, "archive");
        assert_eq!(send.incident, preview.incident);
        if send.job == first.job {
            assert!(!retried);
            assert_eq!((send.part, send.media), (first.part, first.media));
            assert_ne!(send.attempt, first.attempt);
            assert_eq!(send.payload, first.payload);
            retried = true;
        } else {
            assert!(successor.is_none());
            let path = part_path(&send);
            let bytes = fs::read(&path).unwrap();
            successor = Some((send, path, bytes));
        }
        release.send(true).unwrap();
    }
    assert!(retried);
    let (successor, second_path, second_bytes) = successor.unwrap();
    let rolled_to: i64 = db
        .query_row(
            "SELECT successor FROM recording_rollovers WHERE parent = ?",
            [first.media],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rolled_to, successor.media);
    for send in [&preview, &first, &successor] {
        eventually(|| {
            db.query_row(
            "SELECT j.confirmed AND j.retry_at_ms = 0 AND j.attempt_count = 0 AND p.receipt = '63'
             FROM media_jobs j JOIN delivery_parts p ON p.job = j.id
             WHERE j.id = ? AND p.ordinal = ? AND j.route = 2001",
            (send.job, send.part),
            |row| row.get::<_, bool>(0),
        ).unwrap().then_some(())
        });
    }
    assert_eq!(
        db.query_row(
            "SELECT outcome FROM delivery_attempts WHERE id = ?",
            [first.attempt],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "ambiguous"
    );
    drop(eventually(|| reserve_archive().ok()));

    // Register the exact same bytes through ordinary archive registration.
    // Generic preparation must stop before recording a dispatch or sending HTTP.
    let now = clock_ms();
    let generic_job = {
        let mut store = store.lock().unwrap();
        let event = store.start_incident(now).unwrap();
        store.fail_preview(event.incident).unwrap();
        let media = store.begin_archive(event).unwrap();
        let mut grant = store.grow(media, 1, first_bytes.len() as u64).unwrap();
        grant
            .output
            .as_mut()
            .unwrap()
            .write_all(&first_bytes)
            .unwrap();
        drop(grant);
        store.publish(media, now, &[]).unwrap();
        let [(job, _)] = store.automatic_jobs_after_at(media, None, now).unwrap()[..] else {
            panic!("expected one generic archive job");
        };
        job
    };
    eventually(|| {
        db.query_row(
            "SELECT EXISTS (SELECT 1 FROM delivery_attempts
             WHERE job = ? AND dispatched_ms IS NULL AND outcome = 'preparation_failed')",
            [generic_job.number()],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
        .then_some(())
    });
    assert!(received.try_recv().is_err());
    runtime.shutdown().unwrap();

    let preview_payload = fixture.0.join("preview-payload.mp4");
    fs::write(&preview_payload, &preview.payload).unwrap();
    let version = Process::new("ffprobe").arg("-version").output().unwrap();
    let frames = decoded_video_frames(&preview_payload);
    let version = String::from_utf8_lossy(&version.stdout);
    let ((video_start, video_end), tail) = decoded_video_span(&preview_payload, &frames);
    if version.starts_with("ffprobe version 6.1.1") {
        assert_eq!(tail, VideoTail::Missing);
    } else if version.starts_with("ffprobe version 8.0.1") {
        assert!(matches!(
            tail,
            VideoTail::Complete | VideoTail::EditShortened
        ));
        check_positive_shortened_tail(&fixture);
    }
    let (audio_start, audio_end) = decoded_audio_span(&preview_payload);
    assert!(video_start - audio_start > 0.040);
    assert!((video_end - 5.0).abs() < 0.002);
    assert!((audio_end - 5.0).abs() < 0.002);
    assert!(!is_fragmented(&preview.payload));
    for (send, path, original) in [
        (first, first_path, first_bytes),
        (successor, second_path, second_bytes),
    ] {
        assert!(is_fragmented(&original));
        assert_eq!(fs::read(&path).unwrap(), original);
        use sha2::{Digest, Sha256};
        let digest: Vec<u8> = db
            .query_row(
                "SELECT digest FROM recording_outcomes WHERE media = ?",
                [send.media],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(Sha256::digest(&original).as_slice(), digest);
        let source = decode_timing(&path);
        let payload = fixture.0.join(format!("sent-{}.mp4", send.job));
        fs::write(&payload, &send.payload).unwrap();
        assert!(!is_fragmented(&send.payload));
        let sent = decode_timing(&payload);
        let origin = source[0].0.min(source[1].0);
        for ((start, end), (sent_start, sent_end)) in source.into_iter().zip(sent) {
            assert!((sent_start - (start - origin)).abs() <= 0.002);
            assert!((sent_end - (end - origin)).abs() < 0.066);
        }
    }
}

fn field<'a>(line: &'a str, key: &str) -> &'a str {
    line.split('|')
        .filter_map(|field| field.split_once('='))
        .find_map(|(name, value)| (name == key).then_some(value))
        .unwrap()
}

fn seconds_field(line: &str, key: &str) -> f64 {
    field(line, key).parse().unwrap()
}

fn probe_text(path: &Path, args: &[&str]) -> String {
    let output = Process::new("ffprobe")
        .args(["-v", "error", "-err_detect", "explode"])
        .args(args)
        .arg(path)
        .output()
        .unwrap();
    assert!(
        output.status.success() && output.stderr.is_empty(),
        "{:?}",
        output
    );
    String::from_utf8(output.stdout).unwrap()
}

fn decoded_video_frames(path: &Path) -> String {
    probe_text(
        path,
        &[
            "-select_streams",
            "v:0",
            "-show_frames",
            "-show_entries",
            "frame=best_effort_timestamp_time,duration_time,pkt_duration_time",
            "-of",
            "compact",
        ],
    )
}

#[derive(Debug, PartialEq, Eq)]
enum VideoTail {
    Complete,
    EditShortened,
    Missing,
}

struct DecodedVideoTail {
    start: f64,
    pts: f64,
    duration: Option<f64>,
}

fn decoded_tail(frames: &str) -> DecodedVideoTail {
    let mut frames = frames.lines().filter(|line| line.starts_with("frame|"));
    let first = frames.next().expect("decoded a video frame");
    let last = frames.next_back().unwrap_or(first);
    let start = seconds_field(first, "best_effort_timestamp_time");
    let tail = seconds_field(last, "best_effort_timestamp_time");
    assert!(tail >= start);
    let duration = last
        .split('|')
        .filter_map(|field| field.split_once('='))
        .find_map(|(name, value)| {
            matches!(name, "duration_time" | "pkt_duration_time").then_some(value)
        })
        .filter(|&value| value != "N/A")
        .map(|value| value.parse::<f64>().unwrap());
    DecodedVideoTail {
        start,
        pts: tail,
        duration,
    }
}

fn decoded_video_span(path: &Path, frames: &str) -> ((f64, f64), VideoTail) {
    verify_decoded_video_span(path, decoded_tail(frames))
}

fn verify_decoded_video_span(
    path: &Path,
    DecodedVideoTail {
        start,
        pts: tail,
        duration,
    }: DecodedVideoTail,
) -> ((f64, f64), VideoTail) {
    let (declared_start, declared_end, _) = stream_window(path, "v:0");
    const TOLERANCE: f64 = 0.000002;
    let (edit_delay, tail_proof) = if let Some(duration) = duration {
        assert!(duration > 0.0);
        let deficit = declared_end - (tail + duration);
        if deficit.abs() <= TOLERANCE {
            return ((start, tail + duration), VideoTail::Complete);
        }
        // A leading edit can shorten the reported final sample by its delay.
        assert!(deficit > 0.0 && declared_start > 0.0);
        assert!((start - declared_start).abs() <= TOLERANCE);
        assert!((deficit - declared_start).abs() <= TOLERANCE);
        (declared_start, VideoTail::EditShortened)
    } else {
        (start, VideoTail::Missing)
    };

    let packets = probe_text(
        path,
        &[
            "-ignore_editlist",
            "1",
            "-select_streams",
            "v:0",
            "-show_packets",
            "-show_entries",
            "packet=pts_time,duration_time",
            "-of",
            "compact",
        ],
    );
    let packet = packets
        .lines()
        .rfind(|line| line.starts_with("packet|"))
        .unwrap();
    let edited_pts = seconds_field(packet, "pts_time") + edit_delay;
    let duration = seconds_field(packet, "duration_time");
    assert!(duration > 0.0);
    assert!((edited_pts - tail).abs() <= TOLERANCE);
    assert!((edited_pts + duration - declared_end).abs() <= TOLERANCE);
    assert!((tail + duration - declared_end).abs() <= TOLERANCE);
    ((start, tail + duration), tail_proof)
}

fn check_positive_shortened_tail(fixture: &Fixture) {
    let path = fixture.0.join("positive-shortened-tail.mp4");
    let output = Process::new("ffmpeg")
        .args([
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=128x96:rate=15",
            "-vf",
            "settb=1/1000000,setpts=floor(10000+N*1000000/15)",
            "-frames:v",
            "15",
            "-fps_mode",
            "passthrough",
            "-c:v",
            "libx264",
            "-bf",
            "0",
            "-threads",
            "2",
            "-enc_time_base:v",
            "1/1000000",
            "-movie_timescale",
            "1000000",
            "-video_track_timescale",
            "1000000",
        ])
        .arg(&path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let frames = decoded_video_frames(&path);
    let (complete, proof) = decoded_video_span(&path, &frames);
    assert_eq!(proof, VideoTail::Complete);
    let mut decoded = decoded_tail(&frames);
    assert!((decoded.start - 0.010).abs() <= 0.000002);
    // FFprobe 8 reports the complete tail for this fixture. Model the
    // edit-shortened observation while retaining the actual raw packets.
    let duration = decoded.duration.unwrap() - decoded.start;
    assert!(duration > 0.0);
    decoded.duration = Some(duration);
    let (recovered, proof) = verify_decoded_video_span(&path, decoded);
    assert_eq!(proof, VideoTail::EditShortened);
    assert!((recovered.1 - complete.1).abs() <= 0.000002);
}

fn stream_window(path: &Path, stream: &str) -> (f64, f64, Option<f64>) {
    let probe = probe_text(
        path,
        &[
            "-select_streams",
            stream,
            "-show_entries",
            "stream=start_time,duration,sample_rate",
            "-of",
            "json",
        ],
    );
    let data: serde_json::Value = serde_json::from_str(&probe).unwrap();
    let stream = &data["streams"][0];
    let number = |key| {
        stream[key]
            .as_str()
            .map(|value| value.parse::<f64>().unwrap())
    };
    let start = number("start_time").unwrap();
    (
        start,
        start + number("duration").unwrap(),
        number("sample_rate"),
    )
}

fn decoded_audio_span(path: &Path) -> (f64, f64) {
    let (window_start, window_end, rate) = stream_window(path, "a:0");
    let rate = rate.unwrap();
    let frames = probe_text(
        path,
        &[
            "-select_streams",
            "a:0",
            "-show_frames",
            "-show_entries",
            "frame=best_effort_timestamp_time,nb_samples",
            "-of",
            "compact",
        ],
    );
    let mut presented = frames
        .lines()
        .filter(|line| line.starts_with("frame|"))
        .filter_map(|frame| {
            let pts = seconds_field(frame, "best_effort_timestamp_time");
            let samples = seconds_field(frame, "nb_samples");
            assert!(samples > 0.0);
            // The presentation window can trim decoded priming and padding.
            let start = pts.max(window_start);
            let end = (pts + samples / rate).min(window_end);
            (end > start).then_some((start, end))
        });
    let first = presented.next().expect("decoded presented audio samples");
    (first.0, presented.next_back().unwrap_or(first).1)
}

fn decode_timing(path: &Path) -> [(f64, f64); 2] {
    [
        decoded_video_span(path, &decoded_video_frames(path)).0,
        decoded_audio_span(path),
    ]
}

fn is_fragmented(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let size = u32::from_be_bytes(bytes[..4].try_into().unwrap()) as usize;
        assert!(size >= 8 && size <= bytes.len());
        match &bytes[4..8] {
            b"moof" | b"mvex" => return true,
            b"moov" if is_fragmented(&bytes[8..size]) => return true,
            _ => {}
        }
        bytes = &bytes[size..];
    }
    false
}
