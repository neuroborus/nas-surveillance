mod application;

use std::process::Command as Process;

use super::*;
use crate::camera::{SyntheticInput, SyntheticTrack};

const WIDTH: usize = 160;
const HEIGHT: usize = 90;
const FPS: usize = 15;

const BOTH_REQUESTERS: &str = "[{ actor = 1001, route = 2001 }, { actor = 1002, route = 2002 }]";

fn media_settings(fixture: &Fixture, audio: bool, requesters: &str, routes: &str) -> Settings {
    let path = fixture.0.display();
    let settings = Settings::parse(
        &include_str!("../../../../config.example.toml")
            .replace("/data/", &format!("{path}/"))
            .replace("/run/surveillance/scratch", &format!("{path}/scratch"))
            .replace(
                "min_archive_free_bytes = 10000000000",
                "min_archive_free_bytes = 1",
            )
            .replace("control = []", &format!("control = {requesters}"))
            .replace(
                "delivery_routes = []",
                &format!("delivery_routes = {routes}"),
            )
            .replace("width = 1920", "width = 160")
            .replace("height = 1080", "height = 90")
            .replace("output_fps = 30", "output_fps = 15")
            .replace("width = 320", "width = 64")
            .replace("height = 180", "height = 36")
            .replace("min_changed_pixels = 1152", "min_changed_pixels = 40")
            .replace("\nfps = 5", "\nfps = 15")
            .replace("confirmation_ms = 200", "confirmation_ms = 80")
            .replace(
                "startup_timeout_seconds = 15",
                "startup_timeout_seconds = 5",
            )
            .replace("encoder = \"auto\"", "encoder = \"software\"")
            .replace("enabled = true", &format!("enabled = {audio}")),
    )
    .unwrap();
    assert_eq!(settings.camera().output_fps as usize, FPS);
    settings
}

fn run_tool(program: &str, args: &[&str]) -> Vec<u8> {
    let output = Process::new(program).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{program}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn decode(path: &str, kind: ManualKind, audio: ManualAudio) {
    let streams = run_tool(
        "ffprobe",
        &[
            "-v",
            "error",
            "-show_entries",
            "stream=codec_name,width,height,channels,start_time,duration",
            "-of",
            "json",
            path,
        ],
    );
    let probe: serde_json::Value = serde_json::from_slice(&streams).unwrap();
    let streams = probe["streams"].as_array().unwrap();
    let video = &streams[0];
    assert_eq!(video["width"], WIDTH);
    assert_eq!(video["height"], HEIGHT);
    let gray = decode_gray(path);
    let frames = gray.as_chunks::<{ WIDTH * HEIGHT }>();
    assert!(frames.1.is_empty());
    let frames = frames.0;
    if kind == ManualKind::Snapshot {
        assert_eq!(video["codec_name"], "mjpeg");
        assert_eq!(streams.len(), 1);
        assert_eq!(frames.len(), 1);
        return;
    }
    assert_eq!(video["codec_name"], "h264");
    assert_eq!(video["start_time"], "0.000000");
    assert_eq!(video["duration"], "5.000000");
    assert_eq!(frames.len(), FPS * 5);
    if audio == ManualAudio::Degraded {
        assert_eq!(streams.len(), 1);
        return;
    }
    assert_eq!(streams.len(), 2);
    let track = &streams[1];
    assert_eq!(track["codec_name"], "aac");
    assert_eq!(track["channels"], 1);
    assert_eq!(track["start_time"], "0.000000");
    let duration: f64 = track["duration"].as_str().unwrap().parse().unwrap();
    assert!((5.0..=5.065).contains(&duration), "{track}");
    let pcm = run_tool(
        "ffmpeg",
        &[
            "-v", "error", "-xerror", "-i", path, "-map", "0:a", "-ar", "16000", "-f", "s16le",
            "pipe:1",
        ],
    );
    let flashes = rising_edges(frames.iter().map(|frame| frame[0] > 180), FPS);
    const PCM_BYTES_PER_SECOND: usize = 16_000 * 2;
    let mut pcm = pcm[..5 * PCM_BYTES_PER_SECOND].to_vec();
    let interior: Vec<_> = flashes
        .into_iter()
        .filter(|time| (0.25..4.75).contains(time))
        .collect();
    // The short and long gaps identify corresponding markers independently
    // of where the five-second clip starts in the generated stream.
    assert!(interior.len() >= 3, "{interior:?}");
    assert!(
        interior.windows(2).any(|p| p[1] - p[0] < 0.8),
        "{interior:?}"
    );
    assert!(
        interior.windows(2).any(|p| p[1] - p[0] > 1.2),
        "{interior:?}"
    );
    let tones = tone_onsets(&pcm);
    assert!(
        markers_aligned(&interior, &tones),
        "{interior:?}, {tones:?}"
    );

    // Shift only the decoded audio content. Its length stays unchanged.
    pcm.rotate_right(PCM_BYTES_PER_SECOND);
    assert!(!markers_aligned(&interior, &tone_onsets(&pcm)));
}

fn tone_onsets(pcm: &[u8]) -> Vec<f64> {
    rising_edges(
        pcm.as_chunks::<320>().0.iter().map(|block| {
            block
                .as_chunks::<2>()
                .0
                .iter()
                .any(|&sample| i16::from_le_bytes(sample).unsigned_abs() > 3000)
        }),
        100,
    )
}

fn markers_aligned(flashes: &[f64], tones: &[f64]) -> bool {
    const TOLERANCE: f64 = 0.14;
    let first = flashes[0] - TOLERANCE;
    let last = flashes[flashes.len() - 1] + TOLERANCE;
    let mut tones = tones.iter().filter(|&&tone| (first..=last).contains(&tone));
    flashes.iter().all(|flash| {
        tones
            .next()
            .is_some_and(|tone| (flash - tone).abs() < TOLERANCE)
    }) && tones.next().is_none()
}

fn decode_gray(path: &str) -> Vec<u8> {
    run_tool(
        "ffmpeg",
        &[
            "-v", "error", "-xerror", "-i", path, "-map", "0:v", "-pix_fmt", "gray", "-threads",
            "1", "-f", "rawvideo", "pipe:1",
        ],
    )
}

fn rising_edges(active: impl Iterator<Item = bool>, rate: usize) -> Vec<f64> {
    let mut previous = false;
    active
        .enumerate()
        .filter_map(|(index, active)| {
            let rising = active && !previous;
            previous = active;
            rising.then_some(index as f64 / rate as f64)
        })
        .collect()
}

struct MediaPart {
    route: RouteId,
    kind: ManualKind,
    reply_to: i64,
    degraded: bool,
    bytes: Vec<u8>,
}

async fn captured_part(request: reqwest::Request) -> MediaPart {
    let (kind, field, filename, mime) = match request.url().path() {
        "/botsynthetic/sendPhoto" => (ManualKind::Snapshot, "photo", "photo.jpg", "image/jpeg"),
        "/botsynthetic/sendVideo" => (ManualKind::Clip, "video", "video.mp4", "video/mp4"),
        path => panic!("unexpected dispatch: {path}"),
    };
    let length = request.headers()["content-length"]
        .to_str()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let boundary = request.headers()["content-type"]
        .to_str()
        .unwrap()
        .strip_prefix("multipart/form-data; boundary=")
        .unwrap()
        .to_owned();
    let body = request_bytes(request).await.unwrap();
    assert_eq!(body.len(), length);
    let prefix =
        format!("--{boundary}\r\nContent-Disposition: form-data; name=\"chat_id\"\r\n\r\n");
    let caption_prefix =
        format!("--{boundary}\r\nContent-Disposition: form-data; name=\"caption\"\r\n\r\n");
    let parse_mode = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"parse_mode\"\r\n\r\nHTML\r\n"
    );
    let reply_prefix = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"reply_parameters\"\r\n\r\n"
    );
    let part = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"{field}\"; filename=\"{filename}\"\r\nContent-Type: {mime}\r\n\r\n"
    );
    let trailer = format!("\r\n--{boundary}--\r\n");
    let body = body.strip_prefix(prefix.as_bytes()).unwrap();
    let route_end = body.windows(2).position(|bytes| bytes == b"\r\n").unwrap();
    let route = RouteId(
        std::str::from_utf8(&body[..route_end])
            .unwrap()
            .parse()
            .unwrap(),
    );
    let body = &body[route_end + 2..];
    let body = body.strip_prefix(caption_prefix.as_bytes()).unwrap();
    let caption_end = body.windows(2).position(|bytes| bytes == b"\r\n").unwrap();
    let caption = std::str::from_utf8(&body[..caption_end]).unwrap();
    assert!(caption.len() <= 1024);
    let degraded = caption.ends_with("\n⚠️ <i>Audio is degraded.</i>");
    match kind {
        ManualKind::Snapshot => assert_eq!(caption, "📸 <b>Snapshot</b>"),
        ManualKind::Clip if degraded => {
            assert_eq!(
                caption,
                "🎥 <b>Video clip</b>\n⚠️ <i>Audio is degraded.</i>"
            );
        }
        ManualKind::Clip => assert_eq!(caption, "🎥 <b>Video clip</b>"),
    }
    let body = body[caption_end + 2..]
        .strip_prefix(parse_mode.as_bytes())
        .unwrap();
    let body = body.strip_prefix(reply_prefix.as_bytes()).unwrap();
    let reply_end = body.windows(2).position(|bytes| bytes == b"\r\n").unwrap();
    let reply: Value = serde_json::from_slice(&body[..reply_end]).unwrap();
    assert_eq!(reply["allow_sending_without_reply"], true);
    assert!(reply.get("chat_id").is_none());
    let payload = body[reply_end + 2..]
        .strip_prefix(part.as_bytes())
        .unwrap()
        .strip_suffix(trailer.as_bytes())
        .unwrap();
    MediaPart {
        route,
        kind,
        reply_to: reply["message_id"].as_i64().unwrap(),
        degraded,
        bytes: payload.to_vec(),
    }
}

fn await_capture(
    adapter: &mut Adapter,
    requester: ControlOrigin,
    action: &str,
    transport: &Transport,
) -> ManualMedia {
    let deadline = Instant::now() + Duration::from_secs(16);
    loop {
        if let Some(media) = adapter.ready_capture(requester) {
            return media;
        }
        // Only drain once the deadline expires. Draining earlier could hand a
        // newly completed capture to the worker before we inspect its handle.
        assert!(
            Instant::now() < deadline,
            "{action} did not yield media: {:?}, {:?}",
            transport.state(),
            adapter.take_outbound().map(|outbound| text(outbound).text)
        );
        thread::sleep(POLL);
    }
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn hosted_manual_media_decodes_commands_and_buttons() {
    for microphone_available in [true, false] {
        let fixture = Fixture::new();
        let settings = media_settings(&fixture, true, BOTH_REQUESTERS, "[2001, 2002]");
        let mut input = SyntheticInput {
            staggered_markers: true,
            ..Default::default()
        };
        if !microphone_available {
            input.audio = SyntheticTrack {
                first_run: Some(Duration::from_millis(100)),
                fail_reopens: true,
                ..SyntheticTrack::default()
            };
        }
        let archive = settings.storage().archive_path.clone();
        fs::create_dir(&archive).unwrap();
        let effects = Effects::default();
        let service = Service::start_synthetic(
            settings,
            TestRecorder {
                effects: effects.clone(),
                read: true,
                ..Default::default()
            },
            TestPublication::default(),
            input,
        )
        .unwrap();
        let transport = Transport(service.control());
        let (sent, received) = mpsc::channel();
        let control = service.control();
        let (mut client, calls) = mock_send(move |request| {
            let sent = sent.clone();
            let control = Transport(control.clone());
            async move {
                let state = control.state();
                let part = captured_part(request).await;
                let receipt = format!(
                    r#"{{"ok":true,"result":{{"message_id":46,"chat":{{"id":{}}}}}}}"#,
                    part.route.0
                );
                let (confirm, release) = tokio::sync::oneshot::channel();
                sent.send((state, part, confirm)).unwrap();
                release.await.unwrap();
                Ok(async_response(200, receipt))
            }
        });
        let jobs = observe_manual_jobs(&mut client);
        let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
            .unwrap()
            .with_manual_delivery()
            .unwrap();
        let mut id = 0;
        for armed in [false, true] {
            let desired = if armed {
                DesiredState::Armed
            } else {
                DesiredState::Disarmed
            };
            if armed {
                transport.intent(Command::Arm, desired);
                transport.wait_state(|s| s.recording == RecordingStatus::Active);
            }
            for (action, kind, expected_audio) in [
                ("snapshot", ManualKind::Snapshot, ManualAudio::NotRequested),
                (
                    "clip",
                    ManualKind::Clip,
                    if microphone_available {
                        ManualAudio::Synchronized
                    } else {
                        ManualAudio::Degraded
                    },
                ),
            ] {
                if !microphone_available && kind == ManualKind::Snapshot {
                    continue;
                }
                for callback in [false, true] {
                    id += 1;
                    let requester = if callback { BOB } else { ALICE };
                    assert_eq!(
                        Poller::batch([update(id, requester, action, callback)]).step(&mut adapter),
                        Step::Ready
                    );
                    if callback {
                        let ack = adapter.take_acknowledgement().unwrap();
                        assert_eq!(ack.id, format!("query-{id}"));
                        assert_eq!(ack.requester, requester);
                    }
                    assert!(adapter.take_acknowledgement().is_none());
                    if !armed && microphone_available && kind == ManualKind::Clip {
                        transport.wait_state(|s| {
                            s.camera == TrackState::Running && s.microphone == TrackState::Running
                        });
                    }
                    let media = await_capture(&mut adapter, requester, action, &transport);
                    assert_eq!(media.kind, kind);
                    assert_eq!(media.audio, expected_audio);
                    assert!(adapter.take_outbound().is_none());
                    let (state, part, confirm) = received.recv_timeout(WAIT).unwrap();
                    assert_eq!(part.route, requester.route.unwrap());
                    assert_eq!(part.reply_to, 40 + id);
                    assert_eq!(part.kind, kind);
                    assert_eq!(part.degraded, expected_audio == ManualAudio::Degraded);
                    assert_eq!(part.bytes.len() as u64, media.bytes);
                    assert_eq!(state.lifecycle.desired, desired);
                    if armed {
                        assert_eq!(state.camera, TrackState::Running);
                        assert_eq!(state.recording, RecordingStatus::Active);
                        // HTTP has consumed the body and is still awaiting
                        // its receipt. Require a later readable recorder unit.
                        let in_flight = effects.count("video_unit");
                        eventually(|| (effects.count("video_unit") > in_flight).then_some(()));
                    } else {
                        assert_eq!(state.camera, TrackState::Stopped);
                        assert_eq!(state.microphone, TrackState::Stopped);
                        assert_eq!(state.recording, RecordingStatus::Idle);
                        assert_eq!(effects.count("unit"), 0);
                    }
                    confirm.send(()).unwrap();
                    if armed {
                        assert_eq!(transport.state().recording, RecordingStatus::Active);
                        assert_eq!(effects.count("record"), 1);
                        assert_eq!(effects.count("seal"), 0);
                        assert_eq!(effects.count("release"), 0);
                    }
                    jobs.recv_timeout(WAIT).unwrap();
                    assert!(adapter.take_outbound().is_none());
                    assert!(matches!(
                        manual_call(&transport, requester, ManualCommand::Open(media.handle)),
                        Err(ManualError::StaleHandle)
                    ));
                    assert_eq!(calls.load(Ordering::Relaxed), id as usize);
                    let path = fixture.0.join(if kind == ManualKind::Snapshot {
                        "wire.jpg"
                    } else {
                        "wire.mp4"
                    });
                    fs::write(&path, part.bytes).unwrap();
                    decode(path.to_str().unwrap(), kind, expected_audio);
                    assert!(fs::read_dir(&archive).unwrap().next().is_none());
                }
            }
        }
        service.shutdown().unwrap();
    }
}

#[test]
#[ignore = "requires FFmpeg"]
fn hosted_manual_media_snapshot_decodes_first_frame_after_request() {
    use crate::camera::{Codec, RandomAccess, Timing, UnitInfo, VideoFormat};

    let fixture = Fixture::new();
    let scratch = manual_scratch(&fixture);
    let source = TestSource::new(Effects::default(), None);
    let camera = source.clone();
    let service = Service::start_with(
        media_settings(&fixture, false, BOTH_REQUESTERS, "[2001, 2002]"),
        TestRecorder::default(),
        TestPublication::default(),
        move |_, mode, _| {
            assert!(matches!(mode, SourceMode::Surveillance));
            Ok(Box::new(camera.clone()))
        },
        |storage, write| storage.commit_intent(write.desired()),
    )
    .unwrap();
    let transport = Transport(service.control());
    let generate = |filter| {
        run_tool(
            "ffmpeg",
            &[
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                filter,
                "-frames:v",
                "15",
                "-c:v",
                "libx264",
                "-threads",
                "1",
                "-g",
                "15",
                "-bf",
                "0",
                "-f",
                "mpegts",
                "pipe:1",
            ],
        )
    };
    let stale = generate("color=white:s=160x90:r=15");
    let ramp = generate("nullsrc=s=160x90:r=15,geq=lum='16+14*N':cb=128:cr=128");
    let input = fixture.0.join("ramp.ts");
    fs::write(&input, &ramp).unwrap();
    let reference = decode_gray(input.to_str().unwrap());
    assert_eq!(reference.len(), WIDTH * HEIGHT * FPS);
    let frame = |index: usize| reference[index * WIDTH * HEIGHT];
    assert!(frame(9) - frame(8) > 8);
    assert!(frame(8) - frame(7) > 8);

    let unit = |second: i64, data: &[u8]| {
        scratch.publish_fixture(
            UnitInfo {
                bytes: data.len() as u64,
                timing: Timing {
                    generation: 1,
                    presentation_ns: second * 1_000_000_000,
                    decode_ns: second * 1_000_000_000,
                    playable_duration: Duration::from_secs(1),
                },
                codec: Codec::H264 {
                    format: VideoFormat {
                        width: WIDTH as u32,
                        height: HEIGHT as u32,
                        frames_per_second: FPS as u32,
                    },
                    boundary: RandomAccess::ClosedIdr,
                    frames: FPS as u32,
                },
            },
            data,
        )
    };
    let (sent, received) = mpsc::channel();
    let (mut client, calls) = mock_send(move |request| {
        let sent = sent.clone();
        async move {
            sent.send(captured_part(request).await).unwrap();
            Ok(async_response(200, RECEIPT))
        }
    });
    let jobs = observe_manual_jobs(&mut client);
    let mut adapter = Adapter::new(service.control(), Arc::new(client), 1, None)
        .unwrap()
        .with_manual_delivery()
        .unwrap();
    transport.intent(Command::Arm, DesiredState::Armed);
    source.state.lock().unwrap().gray = Some(GraySample {
        generation: 1,
        timestamp: Duration::from_millis(100),
        width: 64,
        height: 36,
        pixels: vec![0; 64 * 36],
    });
    transport.actual(ActualState::Armed);

    source.state.lock().unwrap().time = Duration::from_millis(1500);
    assert_eq!(
        Poller::batch([update(1, ALICE, "snapshot", true)]).step(&mut adapter),
        Step::Ready
    );
    // Wait until the coordinator has processed the capture before feeding
    // both the stale GOP and the GOP that straddles the request time.
    transport.state();
    let units = [unit(0, &stale), unit(1, &ramp)];
    source.state.lock().unwrap().manual_units.extend(units);
    let media = await_capture(&mut adapter, ALICE, "snapshot", &transport);
    assert_eq!(media.kind, ManualKind::Snapshot);
    assert_eq!(adapter.take_acknowledgement().unwrap().requester, ALICE);
    assert!(adapter.take_outbound().is_none());
    let part = received.recv_timeout(WAIT).unwrap();
    assert_eq!(part.route, ALICE.route.unwrap());
    assert_eq!(part.kind, ManualKind::Snapshot);
    assert!(!part.degraded);
    assert_eq!(part.bytes.len() as u64, media.bytes);
    jobs.recv_timeout(WAIT).unwrap();
    assert!(adapter.take_outbound().is_none());
    let output = fixture.0.join("fresh.jpg");
    fs::write(&output, part.bytes).unwrap();
    let jpeg = decode_gray(output.to_str().unwrap());
    assert_eq!(jpeg.len(), WIDTH * HEIGHT);
    // At 15 fps the first frame after 1.500 s is frame 8 of the
    // second GOP. The neighboring luminance levels distinguish both
    // stale input and an off-by-one error from JPEG rounding.
    assert!(jpeg[0].abs_diff(frame(8)) <= 3, "{}, {}", jpeg[0], frame(8));
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    service.shutdown().unwrap();
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn hosted_manual_media_stall_allows_automatic_preview_and_recorder_status() {
    thread::scope(mixed_lanes);
}

fn seed_ready_preview(
    fixture: &Fixture,
    store: &mut MediaStorage,
    now: i64,
) -> (Vec<u8>, crate::delivery::TransferPartId) {
    use std::io::Write;

    use crate::delivery::TransferPartId;

    let preview_path = fixture.0.join("preview.mp4");
    run_tool(
        "ffmpeg",
        &[
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=160x90:rate=15",
            "-t",
            "1.2",
            "-c:v",
            "libx264",
            "-threads",
            "1",
            "-g",
            "15",
            "-bf",
            "0",
            "-movie_timescale",
            "1000000",
            preview_path.to_str().unwrap(),
        ],
    );
    let preview = fs::read(preview_path).unwrap();
    let event = store.start_incident(now).unwrap();
    let media = store.begin_preview(event.incident).unwrap();
    store
        .grow(media, preview.len() as u64, 0)
        .unwrap()
        .source
        .write_all(&preview)
        .unwrap();
    store.publish(media, now, &[]).unwrap();
    let jobs = store.automatic_jobs_after_at(media, None, now).unwrap();
    let [(job, _)] = jobs[..] else {
        panic!("expected one automatic preview job");
    };
    let part = TransferPartId { job, ordinal: 0 };
    (preview, part)
}

fn mixed_lanes<'scope>(scope: &'scope thread::Scope<'scope, '_>) {
    use crate::{
        adapters::telegram::{
            DeliveryVerifier, HostedDelivery, ManualDeliveryEvent, tests::polling_client,
        },
        delivery::{DeliveryHandle, DeliveryLoop},
        storage::MediaStorage,
    };

    struct StopDelivery(DeliveryHandle);

    impl Drop for StopDelivery {
        fn drop(&mut self) {
            self.0.stop();
        }
    }

    const CAROL: ControlOrigin = ControlOrigin {
        actor: Some(crate::orchestrator::ActorId(1003)),
        route: Some(RouteId(2003)),
    };
    const NOW: i64 = 1_000;
    const PREVIEW_RECEIPT: &str = r#"{"ok":true,"result":{"message_id":62,"chat":{"id":2002}}}"#;
    let fixture = Fixture::new();
    let settings = || {
        media_settings(
            &fixture,
            false,
            "[{ actor = 1001, route = 2001 }, { actor = 1003, route = 2003 }]",
            "[2002]",
        )
    };
    let mut store = MediaStorage::open(&settings()).unwrap();
    let (preview, part) = seed_ready_preview(&fixture, &mut store, NOW);
    let unavailable = store.start_incident(NOW).unwrap();
    store.fail_preview(unavailable.incident).unwrap();
    assert!(store.notice_authorized(BOB.route.unwrap()));
    for requester in [ALICE, CAROL] {
        assert!(!store.notice_authorized(requester.route.unwrap()));
    }

    let client = polling_client(
        &settings(),
        vec![
            vec![
                update_body(1, BOB, "snapshot", true),
                update_body(2, BOB, "clip", false),
            ],
            vec![update_body(3, ALICE, "snapshot", false)],
            vec![update_body(4, CAROL, "snapshot", false)],
        ],
        BOB.route.unwrap(),
    );
    let (photos, uploaded) = mpsc::channel();
    let (notices, sent_notices) = mpsc::channel();
    let (late, response) = tokio::sync::oneshot::channel::<&'static str>();
    let manual_response = Mutex::new(Some(response));
    let preview = Arc::new(preview);
    let (mut client, calls) = with_mock_send(client, move |request| {
        let photos = photos.clone();
        let notices = notices.clone();
        let preview = Arc::clone(&preview);
        let response = (request.url().path() == "/botsynthetic/sendPhoto")
            .then(|| manual_response.lock().unwrap().take())
            .flatten();
        async move {
            match request.url().path() {
                "/botsynthetic/sendPhoto" => {
                    let photo = captured_part(request).await;
                    let receipt = if response.is_some() {
                        assert_eq!(photo.route, ALICE.route.unwrap());
                        RECEIPT
                    } else {
                        assert_eq!(photo.route, CAROL.route.unwrap());
                        r#"{"ok":true,"result":{"message_id":63,"chat":{"id":2003}}}"#
                    };
                    photos.send(photo).unwrap();
                    Ok(async_response(
                        200,
                        match response {
                            Some(response) => response.await.unwrap(),
                            None => receipt,
                        },
                    ))
                }
                "/botsynthetic/sendVideo" => {
                    let boundary = request.headers()["content-type"]
                        .to_str()
                        .unwrap()
                        .strip_prefix("multipart/form-data; boundary=")
                        .unwrap()
                        .to_owned();
                    let body = request_bytes(request).await?;
                    let body = body
                        .strip_suffix(format!("\r\n--{boundary}--\r\n").as_bytes())
                        .unwrap();
                    let fields = body.strip_suffix(preview.as_slice()).unwrap();
                    let fields = std::str::from_utf8(fields).unwrap();
                    assert!(fields.contains("name=\"chat_id\"\r\n\r\n2002\r\n"));
                    assert!(fields.contains("name=\"parse_mode\"\r\n\r\nHTML\r\n"));
                    assert!(fields.contains(&format!(
                        "name=\"caption\"\r\n\r\n🎬 <b>Recording part</b> <code>{part}</code>\r\n"
                    )));
                    Ok(async_response(200, PREVIEW_RECEIPT))
                }
                "/botsynthetic/sendMessage" => {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    assert_eq!(body["chat_id"], 2002);
                    assert_eq!(body["parse_mode"], "HTML");
                    notices
                        .send(body["text"].as_str().unwrap().to_owned())
                        .unwrap();
                    Ok(async_response(200, PREVIEW_RECEIPT))
                }
                path => panic!("unexpected dispatch: {path}"),
            }
        }
    });
    use_storage_policy(&mut client, &store);

    let (probe, events) = mpsc::channel();
    let (resume, producer_gate) = mpsc::channel();
    let producer_gate = Mutex::new(Some(producer_gate));
    let producer_wait = Duration::from_secs(15);
    client.manual_delivery_probe = Some(Box::new(move |event| {
        let gate = if matches!(event, ManualDeliveryEvent::ProducerFinishing) {
            producer_gate.lock().unwrap().take()
        } else {
            None
        };
        probe.send(event).unwrap();
        if let Some(gate) = gate {
            gate.recv_timeout(producer_wait).unwrap();
        }
    }));

    let effects = Effects::default();
    let service = Service::start_synthetic(
        settings(),
        TestRecorder {
            effects: effects.clone(),
            read: true,
            ..Default::default()
        },
        TestPublication::default(),
        SyntheticInput {
            staggered_markers: true,
            ..Default::default()
        },
    )
    .unwrap();
    let transport = Transport(service.control());
    let control = service.control();
    let client = Arc::new(client);
    let hosted = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let delivery = DeliveryLoop::with_clock(Arc::clone(&store), hosted, || Ok(NOW)).unwrap();
    let stop = StopDelivery(delivery.handle());
    let mut adapter = Adapter::new(control.clone(), Arc::clone(&client), 1, None)
        .unwrap()
        .with_manual_delivery()
        .unwrap();
    let verifier = DeliveryVerifier::start(client, stop.0.clone()).unwrap();
    wait_for_proof(&verifier, BOB.route.unwrap());
    assert!(verifier.status(ALICE.route.unwrap()).is_none());
    assert!(control.authorize_requester(BOB).is_err());
    assert_eq!(adapter.step(Instant::now, || false), Step::Ready);
    assert_eq!(adapter.offset(), 3);
    let status = |actor| {
        let Reply::Status(status) = transport.reply(actor, Command::Status) else {
            panic!("expected recorder status");
        };
        status
    };
    assert_eq!(status(ALICE).camera, TrackState::Stopped);
    assert_eq!(effects.count("unit"), 0);
    assert!(adapter.take_acknowledgement().is_none());
    let startup_notice = next_text(&mut adapter);
    assert_eq!(startup_notice.destination, BOB.route.unwrap());
    assert_eq!(
        startup_notice.text,
        "ℹ️ <b>Surveillance service started</b> (1 occurrences)"
    );
    assert!(adapter.take_outbound().is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 0);

    transport.intent(Command::Arm, DesiredState::Armed);
    eventually(|| (status(ALICE).recording == RecordingStatus::Active).then_some(()));
    assert_eq!(adapter.step(Instant::now, || false), Step::Ready);
    let photo = eventually(|| {
        if let Some(outbound) = adapter.take_outbound() {
            let notice = text(outbound);
            assert_eq!(notice.destination, BOB.route.unwrap());
            adapter.send_text(notice).unwrap();
        }
        uploaded.try_recv().ok()
    });
    assert_eq!(photo.kind, ManualKind::Snapshot);
    assert!(!photo.degraded);
    let ManualDeliveryEvent::Attempt(attempt) = events.recv_timeout(WAIT).unwrap() else {
        panic!("expected the manual attempt reader");
    };
    let reader = attempt.upgrade().unwrap();
    let mut tail = [0];
    assert_eq!(
        reader
            .read_at(photo.bytes.len() as u64 - 1, &mut tail)
            .unwrap(),
        1
    );
    assert_eq!(tail[0], *photo.bytes.last().unwrap());
    assert_eq!(
        reader.read_at(photo.bytes.len() as u64, &mut tail).unwrap(),
        0
    );
    assert!(matches!(
        events.recv_timeout(WAIT).unwrap(),
        ManualDeliveryEvent::ProducerFinishing
    ));
    assert!(!late.is_closed());
    let recorder_units = effects.count("video_unit");
    assert_eq!(status(ALICE).recording, RecordingStatus::Active);
    eventually(|| (effects.count("video_unit") > recorder_units).then_some(()));

    let worker = scope.spawn(move || delivery.run());
    adapter.send_text(startup_notice).unwrap();
    let deadline = Instant::now() + WAIT;
    let mut notices = Vec::new();
    loop {
        while let Some(outbound) = adapter.take_outbound() {
            let notice = text(outbound);
            assert_eq!(notice.destination, BOB.route.unwrap());
            adapter.send_text(notice).unwrap();
        }
        let delivered = store
            .lock()
            .unwrap()
            .delivery_status(part.job)
            .unwrap()
            .confirmed;
        notices.extend(sent_notices.try_iter());
        if delivered
            && notices
                .iter()
                .any(|text| text.starts_with("⚠️ <b>Event preview unavailable</b>"))
            && notices
                .iter()
                .any(|text| text == "ℹ️ <b>Surveillance service started</b> (1 occurrences)")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "automatic work stalled behind manual HTTP"
        );
        thread::sleep(POLL);
    }
    assert_eq!(
        store
            .lock()
            .unwrap()
            .delivery_receipt(part)
            .unwrap()
            .unwrap()
            .as_str(),
        "62"
    );
    assert!(matches!(
        events.recv_timeout(WAIT).unwrap(),
        ManualDeliveryEvent::ProducerFinishing
    ));
    assert!(!late.is_closed());

    let calls_during_stall = calls.load(Ordering::Relaxed);
    assert!(adapter.revoke_requester(ALICE));
    let deadline = Instant::now() + WAIT;
    while !late.is_closed() {
        assert!(
            Instant::now() < deadline,
            "manual HTTP did not cancel after revocation"
        );
        thread::sleep(POLL);
    }
    assert!(late.send(RECEIPT).is_err());
    eventually(|| reader.released().then_some(()));
    assert_released(&reader);
    drop(reader);
    assert!(matches!(
        events.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    assert!(
        attempt.upgrade().is_some(),
        "manual worker returned before joining its producer"
    );
    resume.send(()).unwrap();
    assert!(matches!(
        events.recv_timeout(WAIT).unwrap(),
        ManualDeliveryEvent::JobFinished
    ));
    assert!(attempt.upgrade().is_none());

    assert_eq!(calls.load(Ordering::Relaxed), calls_during_stall);
    assert_eq!(adapter.step(Instant::now, || false), Step::Ready);
    assert_eq!(adapter.offset(), 5);
    let carol_photo = eventually(|| {
        assert!(adapter.take_outbound().is_none());
        uploaded.try_recv().ok()
    });
    assert_eq!(carol_photo.route, CAROL.route.unwrap());
    while !matches!(
        events.recv_timeout(WAIT).unwrap(),
        ManualDeliveryEvent::JobFinished
    ) {}
    assert!(uploaded.try_recv().is_err());
    assert!(adapter.take_outbound().is_none());
    assert_eq!(calls.load(Ordering::Relaxed), calls_during_stall + 1);

    let image = fixture.0.join("stalled.jpg");
    fs::write(&image, photo.bytes).unwrap();
    decode(
        image.to_str().unwrap(),
        ManualKind::Snapshot,
        ManualAudio::NotRequested,
    );
    stop.0.stop();
    worker.join().unwrap().unwrap();
    drop((adapter, verifier));
    service.shutdown().unwrap();
    drop(store);
    let reopened = MediaStorage::open(&settings()).unwrap();
    assert_eq!(
        reopened.delivery_receipt(part).unwrap().unwrap().as_str(),
        "62"
    );
}
