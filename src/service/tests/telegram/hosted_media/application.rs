use super::*;
use crate::{
    adapters::telegram::{
        ManualDeliveryEvent,
        runtime::bind,
        tests::{set_verifier_clock, verifier_panic_trigger, with_hosted_send},
    },
    config::{ConfigError, StartupConfig},
    orchestrator::AdapterAvailability,
    service::{
        runtime::{CheckedArchiveRuntime, RuntimeError, StartupCancellation},
        tests::{match_automatic_video, real_time_archive_fixture, runtime::checked},
    },
    storage::StoragePreflight,
};
use tokio::sync::oneshot;

const CALLBACK_OK: &str = r#"{"ok":true,"result":true}"#;
const PREVIEW_RECEIPT: &str = r#"{"ok":true,"result":{"message_id":62,"chat":{"id":2002}}}"#;
const TERMINAL_POLL: &str = r#"{"ok":false,"error_code":401}"#;

fn batch(updates: Vec<Value>) -> reqwest::Response {
    async_response(200, json!({"ok": true, "result": updates}).to_string())
}

async fn held<T>(observed: &mpsc::Sender<oneshot::Sender<T>>) -> T {
    let (release, response) = oneshot::channel();
    observed.send(release).unwrap();
    response.await.expect("release fake HTTP response")
}

#[track_caller]
fn pending<T>(rx: &Receiver<T>) -> T {
    rx.recv_timeout(WAIT).unwrap()
}

fn run(
    settings: Settings,
    preflight: StoragePreflight,
    mut client: BotClient,
) -> CheckedArchiveRuntime<()> {
    CheckedArchiveRuntime::start_composed(
        settings,
        preflight,
        StartupCancellation::default(),
        (),
        |_, _, _| panic!("unexpected source open"),
        move |_, control, store| {
            use_storage_policy(&mut client, store);
            bind(control, client, store)
        },
    )
    .unwrap()
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn hosted_application_routes_control_and_settles_media_after_poll_fault() {
    let _capture = real_time_archive_fixture();
    let fixture = Fixture::new();
    let settings = || fixture.archive_settings_with_routes(true, "2002");
    let preflight = checked(&settings());
    let mut store = MediaStorage::open(&settings()).unwrap();
    store
        .storage_mut()
        .commit_intent(DesiredState::Armed)
        .unwrap();
    let (preview, part) = seed_ready_preview(&fixture, &mut store, clock_ms());
    drop(store);
    let (polls, polled) = mpsc::channel();
    let (replies, replied) = mpsc::channel();
    let (reply_releases, held_replies) = mpsc::channel();
    let (acks, acked) = mpsc::channel();
    let (ack_releases, held_acks) = mpsc::channel();
    let (photos, photographed) = mpsc::channel();
    let (photo_releases, held_photos) = mpsc::channel();
    let (preview_releases, held_previews) = mpsc::channel();
    let preview = Arc::new(preview);
    let database = fixture.0.join("state/surveillance.db");
    let (mut client, _) = with_hosted_send(lookup_client(&settings()), move |request| {
        let polls = polls.clone();
        let replies = replies.clone();
        let reply_releases = reply_releases.clone();
        let acks = acks.clone();
        let ack_releases = ack_releases.clone();
        let photos = photos.clone();
        let photo_releases = photo_releases.clone();
        let preview_releases = preview_releases.clone();
        let preview = preview.clone();
        let database = database.clone();
        async move {
            match request.url().path() {
                "/botsynthetic/getUpdates" => {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    assert_eq!(body["timeout"], 5);
                    let (release, response) = oneshot::channel();
                    polls
                        .send((body["offset"].as_i64().unwrap(), release))
                        .unwrap();
                    Ok(response.await.unwrap())
                }
                "/botsynthetic/sendChatAction" => Ok(async_response(200, CALLBACK_OK)),
                "/botsynthetic/answerCallbackQuery" => {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    let id = body["callback_query_id"].as_str().unwrap();
                    assert!(matches!(id, "query-2" | "query-4"), "unexpected ack {id}");
                    acks.send(id.to_owned()).unwrap();
                    if id == "query-4" {
                        return Ok(held(&ack_releases).await);
                    }
                    Ok(async_response(200, CALLBACK_OK))
                }
                "/botsynthetic/sendMessage" => {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    let text = body["text"].as_str().unwrap();
                    if text.starts_with("<b>Surveillance status</b>")
                        || text.starts_with("<b>Available commands</b>")
                    {
                        assert_eq!(body["chat_id"], 2001);
                        assert_eq!(body["parse_mode"], "HTML");
                        let id = if text.starts_with("<b>Surveillance status</b>") {
                            41
                        } else {
                            47
                        };
                        assert_eq!(
                            body["reply_parameters"],
                            json!({"message_id": id, "allow_sending_without_reply": true})
                        );
                        replies.send(text.to_owned()).unwrap();
                        return Ok(held(&reply_releases).await);
                    }
                    assert_eq!(body["chat_id"], 2002);
                    assert_eq!(body["parse_mode"], "HTML");
                    assert!(body.get("reply_parameters").is_none());
                    Ok(async_response(200, PREVIEW_RECEIPT))
                }
                "/botsynthetic/sendPhoto" => {
                    let photo = captured_part(request).await;
                    assert_eq!(photo.route, ALICE.route.unwrap());
                    photos.send(photo).unwrap();
                    Ok(held(&photo_releases).await)
                }
                "/botsynthetic/sendVideo" => {
                    let (send, kind, preview_incident) =
                        match_automatic_video(request, &database, 2002).await?;
                    if send.job == part.job.number() {
                        assert_eq!(kind, "preview");
                        assert_eq!(send.part, i64::try_from(part.ordinal).unwrap());
                        assert_eq!(send.payload.as_slice(), preview.as_slice());
                        return Ok(held(&preview_releases).await);
                    }
                    match kind.as_str() {
                        "preview" => assert_eq!(preview_incident, Some(send.incident)),
                        "archive" => {}
                        _ => panic!("unexpected automatic video kind: {kind}"),
                    }
                    Ok(async_response(200, PREVIEW_RECEIPT))
                }
                path => panic!("unexpected dispatch: {path}"),
            }
        }
    });
    let (manual_finished, finished) = mpsc::channel();
    client.manual_delivery_probe = Some(Box::new(move |event| {
        if matches!(event, ManualDeliveryEvent::JobFinished) {
            manual_finished.send(()).unwrap();
        }
    }));
    let effects = Effects::default();
    let detector = TestSource::new(effects.clone(), None);
    let runtime = CheckedArchiveRuntime::start_composed(
        settings(),
        preflight,
        StartupCancellation::default(),
        (),
        {
            let detector = detector.clone();
            move |capture, mode, cancelled| {
                assert!(matches!(mode, SourceMode::Surveillance));
                let capture = capture
                    .start_synthetic_surveillance(SyntheticInput::default(), cancelled.clone())?;
                Ok(Box::new(GeneratedSource {
                    capture,
                    detector: detector.clone(),
                    use_capture_clock: false,
                }))
            }
        },
        move |_, control, store| {
            use_storage_policy(&mut client, store);
            bind(control, client, store)
        },
    )
    .unwrap();
    let transport = Transport(runtime.control());
    let local_status = || {
        let Reply::Status(status) = transport.reply(ALICE, Command::Status) else {
            panic!("expected local status");
        };
        status
    };
    let next_poll = |expected| {
        let (offset, complete) = pending(&polled);
        assert_eq!(offset, expected);
        complete
    };
    next_poll(0)
        .send(batch(vec![update_body(1, ALICE, "status", false)]))
        .unwrap();
    let callback_poll = next_poll(2);
    assert!(pending(&replied).contains("Desired state: armed"));
    let first_reply = pending(&held_replies);
    transport.wait_state(|status| status.camera == TrackState::Running);
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    effects.wait("capture-audio");
    assert_eq!(
        local_status().lifecycle.adapter,
        AdapterAvailability::Available
    );

    let wrong_pair = ControlOrigin {
        actor: ALICE.actor,
        route: BOB.route,
    };
    callback_poll
        .send(batch(vec![
            update_body(2, ALICE, "snapshot", true),
            update_body(3, wrong_pair, "disarm", true),
            update_body(4, BOB, "status", true),
        ]))
        .unwrap();
    let mut next = next_poll(5);
    assert_eq!(pending(&acked), "query-2");
    assert_eq!(pending(&acked), "query-4");
    let revoked_ack = pending(&held_acks);
    assert!(runtime.control().revoke_requester(BOB));
    eventually(|| revoked_ack.is_closed().then_some(()));
    assert_eq!(local_status().lifecycle.desired, DesiredState::Armed);

    let photo = photographed.recv_timeout(ARCHIVE_WAIT).unwrap();
    let first_photo = pending(&held_photos);
    assert_eq!(photo.kind, ManualKind::Snapshot);
    assert_eq!(photo.reply_to, 42);
    let path = fixture.0.join("hosted.jpg");
    fs::write(&path, photo.bytes).unwrap();
    assert_eq!(decode_gray(path.to_str().unwrap()).len(), 320 * 180);
    let automatic_receipt = held_previews.recv_timeout(ARCHIVE_WAIT).unwrap();

    let mut receipt = first_photo;
    for id in 5..=6 {
        receipt.send(async_response(200, RECEIPT)).unwrap();
        pending(&finished);
        next.send(batch(vec![update_body(id, ALICE, "snapshot", false)]))
            .unwrap();
        next = next_poll(id + 1);
        let photo = photographed.recv_timeout(ARCHIVE_WAIT).unwrap();
        assert_eq!(photo.route, ALICE.route.unwrap());
        assert_eq!(photo.reply_to, 40 + id);
        receipt = pending(&held_photos);
        assert!(!first_reply.is_closed());
    }
    let manual_receipt = receipt;
    next.send(batch(vec![update_body(7, ALICE, "help", false)]))
        .unwrap();
    let terminal = next_poll(8);
    first_reply.send(async_response(200, RECEIPT)).unwrap();
    assert!(pending(&replied).starts_with("<b>Available commands</b>"));
    let last_reply = pending(&held_replies);
    terminal.send(async_response(401, TERMINAL_POLL)).unwrap();
    let status = eventually(|| {
        let status = local_status();
        (status.lifecycle.adapter == AdapterAvailability::Unavailable).then_some(status)
    });
    assert_eq!(status.camera, TrackState::Running);
    assert_eq!(status.lifecycle.desired, DesiredState::Armed);
    automatic_receipt
        .send(async_response(200, PREVIEW_RECEIPT))
        .unwrap();

    let db = fixture.connect();
    eventually(|| {
        db.query_row(
            "SELECT p.receipt FROM media_jobs j JOIN delivery_parts p ON p.job = j.id
             WHERE j.id = ?1 AND p.ordinal = ?2 AND j.confirmed AND p.receipt = '62'",
            (part.job.number(), part.ordinal),
            |_| Ok(()),
        )
        .ok()
    });

    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= 2).then_some(())
    });
    detector.trigger(400, 1, 100);
    eventually(|| (local_status().lifecycle.actual == ActualState::Recording).then_some(()));
    eventually_within(ARCHIVE_WAIT, || {
        (effects.count("capture-video") >= 3 && effects.count("capture-audio") >= 42).then_some(())
    });
    for at in [800, 1000, 1200, 1400, 1600] {
        detector.gray(at, 1, 100, true);
    }
    let archive = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT part FROM media WHERE phase = 'ready' AND part IS NOT NULL",
            [],
            |row| row.get::<_, i64>(0),
        )
        .ok()
    });
    archived_file(&fixture, archive, true);
    assert!(matches!(polled.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert!(matches!(acked.try_recv(), Err(mpsc::TryRecvError::Empty)));
    assert!(!manual_receipt.is_closed());
    assert!(!last_reply.is_closed());
    let stop = Instant::now();
    runtime.shutdown().unwrap();
    assert!(stop.elapsed() < WAIT);
    assert!(manual_receipt.is_closed());
    assert!(last_reply.is_closed());
    assert_eq!(
        MediaStorage::open(&settings())
            .unwrap()
            .storage()
            .restore_intent()
            .unwrap(),
        DesiredState::Armed
    );
}

#[test]
fn hosted_typing_is_authorized_and_cancels_when_the_request_ends() {
    enum Stop {
        Answer,
        Revoke,
        Shutdown,
    }

    for stop in [Stop::Answer, Stop::Revoke, Stop::Shutdown] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings_with_routes(false, "2002");
        let preflight = checked(&settings);
        let (actions, action_started) =
            mpsc::channel::<(Instant, oneshot::Sender<reqwest::Response>)>();
        let (replies, reply_started) = mpsc::channel::<oneshot::Sender<reqwest::Response>>();
        let (client, _) = with_hosted_send(lookup_client(&settings), move |request| {
            let actions = actions.clone();
            let replies = replies.clone();
            async move {
                let path = request.url().path().to_owned();
                let timeout = request.timeout().copied();
                let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
                match path.as_str() {
                    "/botsynthetic/getUpdates" if body["offset"] == 0 => {
                        let denied = ControlOrigin {
                            actor: ALICE.actor,
                            route: BOB.route,
                        };
                        Ok(batch(vec![
                            update_body(1, denied, "status", true),
                            update_body(2, ALICE, "status", true),
                        ]))
                    }
                    "/botsynthetic/getUpdates" => std::future::pending().await,
                    "/botsynthetic/answerCallbackQuery" => {
                        assert_eq!(body["callback_query_id"], "query-2");
                        Ok(async_response(200, CALLBACK_OK))
                    }
                    "/botsynthetic/sendChatAction" => {
                        assert_eq!(body, json!({"chat_id": 2001, "action": "typing"}));
                        let (release, response) = oneshot::channel();
                        let deadline = Instant::now() + timeout.expect("bounded typing exchange");
                        actions.send((deadline, release)).unwrap();
                        Ok(response.await.unwrap())
                    }
                    "/botsynthetic/sendMessage" if body["chat_id"] == 2002 => {
                        Ok(async_response(200, PREVIEW_RECEIPT))
                    }
                    "/botsynthetic/sendMessage" => {
                        assert_eq!(body["chat_id"], 2001);
                        Ok(held(&replies).await)
                    }
                    _ => panic!("unexpected dispatch: {path}"),
                }
            }
        });
        let runtime = run(settings, preflight, client);
        let (deadline, action) = pending(&action_started);
        let reply = pending(&reply_started);
        match stop {
            Stop::Answer => assert!(
                reply
                    .send(async_response(
                        200,
                        r#"{"ok":true,"result":{"message_id":62,"chat":{"id":2001}}}"#,
                    ))
                    .is_ok()
            ),
            Stop::Revoke => assert!(runtime.control().revoke_requester(ALICE)),
            Stop::Shutdown => {
                runtime.shutdown().unwrap();
                assert!(action.is_closed());
                continue;
            }
        }
        eventually(|| action.is_closed().then_some(()));
        assert!(Instant::now() + Duration::from_secs(1) < deadline);
        assert!(matches!(
            action_started.recv_timeout(Duration::from_millis(4100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        runtime.shutdown().unwrap();
    }
}

#[test]
fn hosted_application_worker_panic_cancels_pending_reply() {
    worker_panic_cancels_pending_reply(false);
}

#[test]
fn hosted_application_verifier_poison_cancels_pending_reply() {
    worker_panic_cancels_pending_reply(true);
}

fn worker_panic_cancels_pending_reply(verifier_panics: bool) {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2002");
    let preflight = checked(&settings);
    let (panic_gate, panic_release) = mpsc::channel::<oneshot::Sender<()>>();
    let (reply_gate, reply_release) = mpsc::channel::<oneshot::Sender<reqwest::Response>>();
    let (notice_sent, notice_received) = mpsc::channel();
    let (mut client, _) = with_hosted_send(lookup_client(&settings), move |request| {
        let panic_gate = panic_gate.clone();
        let reply_gate = reply_gate.clone();
        let notice_sent = notice_sent.clone();
        async move {
            match request.url().path() {
                "/botsynthetic/getUpdates" => {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    if body["offset"] == 0 {
                        Ok(batch(vec![update_body(1, ALICE, "status", false)]))
                    } else {
                        held(&panic_gate).await;
                        panic!("injected poll worker failure");
                    }
                }
                "/botsynthetic/sendChatAction" => Ok(async_response(200, CALLBACK_OK)),
                "/botsynthetic/sendMessage" => {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    if body["chat_id"] == 2002 {
                        notice_sent.send(()).unwrap();
                        return Ok(async_response(200, PREVIEW_RECEIPT));
                    }
                    Ok(held(&reply_gate).await)
                }
                path => panic!("unexpected dispatch: {path}"),
            }
        }
    });
    let trigger = verifier_panic_trigger(&mut client);
    let runtime = run(settings, preflight, client);
    let control = runtime.control();
    let fault = pending(&panic_release);
    let reply = pending(&reply_release);
    pending(&notice_received);
    let start = Instant::now();
    let failed_worker = if verifier_panics {
        trigger();
        "telegram-verification"
    } else {
        fault.send(()).unwrap();
        "telegram-poll"
    };
    let Err(RuntimeError::Interface(error)) = runtime.join() else {
        panic!("expected a typed interface failure");
    };
    assert!(matches!(
        error.downcast_ref::<RuntimeError>(),
        Some(RuntimeError::WorkerStopped(name)) if *name == failed_worker
    ));
    assert!(control.is_shutting_down());
    assert!(reply.is_closed());
    assert!(start.elapsed() < WAIT);
}

#[test]
fn hosted_application_binding_poison_preserves_poll_identity() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2002");
    let preflight = checked(&settings);
    let (held, holding_binding) = mpsc::channel();
    let (release, panic_in_binding) = mpsc::channel();
    let panic_in_binding = Mutex::new(panic_in_binding);
    let (mut client, _) = with_hosted_send(lookup_client(&settings), |request| async move {
        assert_eq!(request.url().path(), "/botsynthetic/getUpdates");
        Ok(batch(vec![update_body(1, ALICE, "status", false)]))
    });
    client.poll_dispatch_probe = Some(Box::new(move || {
        held.send(()).unwrap();
        pending(&panic_in_binding.lock().unwrap());
        panic!("injected panic while holding the hosted binding");
    }));

    let runtime = run(settings, preflight, client);
    pending(&holding_binding);
    release.send(()).unwrap();
    let result = runtime.join();
    assert!(
        matches!(
            &result,
            Err(RuntimeError::Interface(error))
                if matches!(error.downcast_ref::<RuntimeError>(), Some(RuntimeError::WorkerStopped("telegram-poll")))
        ),
        "{result:?}"
    );
}

#[test]
fn hosted_application_lookup_poison_preserves_failure_during_shutdown() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "3001");
    let preflight = checked(&settings);
    let (begin, lookup_started) = mpsc::channel();
    let (release, panic_now) = mpsc::channel();
    let panic_now = Mutex::new(panic_now);
    let (client, lookup) = scripted_lookup(&settings);
    let (mut client, _) = with_hosted_send(client, |request| async move {
        assert_eq!(request.url().path(), "/botsynthetic/getUpdates");
        std::future::pending().await
    });
    set_verifier_clock(&mut client, move || {
        if thread::current().name() == Some("telegram-private-lookup") {
            begin.send(()).unwrap();
            pending(&panic_now.lock().unwrap());
            panic!("injected lookup failure while holding verifier state");
        }
        Instant::now()
    });

    let runtime = run(settings, preflight, client);
    pending(&lookup_started);
    let start = Instant::now();
    runtime.control().request_shutdown();
    release.send(()).unwrap();
    let Err(RuntimeError::Interface(error)) = runtime.join() else {
        panic!("expected a typed interface failure");
    };
    assert!(matches!(
        error.downcast_ref::<RuntimeError>(),
        Some(RuntimeError::WorkerStopped("telegram-private-lookup"))
    ));
    assert!(matches!(
        lookup.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    assert!(start.elapsed() < WAIT);
}

#[test]
fn hosted_application_shutdown_interrupts_retry_after() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2002");
    let preflight = checked(&settings);
    let (polls, polled) = mpsc::channel();
    let (client, _) = with_hosted_send(lookup_client(&settings), move |request| {
        let polls = polls.clone();
        async move {
            match request.url().path() {
                "/botsynthetic/getUpdates" => {
                    polls.send(()).unwrap();
                    Ok(async_response(
                        429,
                        r#"{"ok":false,"error_code":429,"parameters":{"retry_after":300}}"#,
                    ))
                }
                "/botsynthetic/sendMessage" => Ok(async_response(200, PREVIEW_RECEIPT)),
                path => panic!("unexpected dispatch: {path}"),
            }
        }
    });
    let runtime = run(settings, preflight, client);
    pending(&polled);
    assert_eq!(
        polled.recv_timeout(Duration::from_millis(100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    let stop = Instant::now();
    runtime.shutdown().unwrap();
    assert!(stop.elapsed() < WAIT);
    assert!(matches!(
        polled.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
}

#[test]
fn hosted_application_shutdown_returns_only_unstarted_notices() {
    for before_dispatch in [true, false] {
        let fixture = Fixture::new();
        let settings = fixture.archive_settings_with_routes(false, "2002");
        let preflight = checked(&settings);
        let (sent, sending) = mpsc::channel::<oneshot::Sender<reqwest::Response>>();
        let (polls, polling) = mpsc::channel::<oneshot::Sender<reqwest::Response>>();
        let (mut client, calls) = with_hosted_send(lookup_client(&settings), move |request| {
            let sent = sent.clone();
            let polls = polls.clone();
            async move {
                match request.url().path() {
                    "/botsynthetic/getUpdates" => Ok(held(&polls).await),
                    "/botsynthetic/sendMessage" => {
                        let body: Value =
                            serde_json::from_slice(&request_bytes(request).await?).unwrap();
                        assert_eq!(body["chat_id"], 2002);
                        assert_eq!(
                            body["text"],
                            "ℹ️ <b>Surveillance service started</b> (1 occurrences)"
                        );
                        Ok(held(&sent).await)
                    }
                    path => panic!("unexpected dispatch: {path}"),
                }
            }
        });
        let (handoff, handed_off) = mpsc::channel();
        let (resume, wait) = mpsc::channel();
        if before_dispatch {
            let wait = Mutex::new(wait);
            client.notice_handoff_probe = Some(Box::new(move || {
                handoff.send(()).unwrap();
                wait.lock().unwrap().recv_timeout(WAIT).unwrap();
            }));
        }
        let runtime = run(settings, preflight, client);
        let control = runtime.control();
        let poll = pending(&polling);
        let outbound = if before_dispatch {
            pending(&handed_off);
            None
        } else {
            Some(pending(&sending))
        };
        let start = Instant::now();
        control.request_shutdown();
        if before_dispatch {
            resume.send(()).unwrap();
        }
        runtime.join().unwrap();
        assert!(start.elapsed() < WAIT);
        assert!(poll.is_closed());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            if before_dispatch { 1 } else { 2 }
        );
        if let Some(outbound) = outbound {
            assert!(outbound.is_closed());
        }
        let mut startups = 0;
        while let Some(notice) = control.take_verified_notification(&[RouteId(2002)]) {
            if notice.notice == Notice::Started {
                startups += 1;
                assert_eq!(notice.occurrences, 1);
            }
        }
        assert_eq!(startups, usize::from(before_dispatch));
    }
}

#[test]
fn hosted_application_config_and_admission_fence_source_and_http() {
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2002");
    let malformed = fixture.0.join("malformed.toml");
    fs::write(&malformed, "[camera").unwrap();
    drop(checked(&settings));
    let mut store = MediaStorage::open(&settings).unwrap();
    store
        .storage_mut()
        .commit_intent(DesiredState::Armed)
        .unwrap();
    drop(store);

    for config in [
        StartupConfig::load(&malformed).map(|config| config.into_parts().0),
        Ok(fixture.archive_settings_with_routes(false, "2002")),
    ] {
        let config_failed = config.is_err();
        let (client, lookup) = scripted_lookup(&settings);
        let (client, calls) = with_mock_send(client, |_| async {
            panic!("unexpected HTTP");
        });
        let opens = Arc::new(AtomicUsize::new(0));
        let source_opens = opens.clone();
        let startup = StartupCancellation::default();
        let cancel = startup.clone();
        let (bound, at_bind) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let start = move || -> Result<_, Box<dyn std::error::Error>> {
            let settings = config?;
            let checked = StoragePreflight::check(&settings)?;
            let mut client = client;
            Ok(CheckedArchiveRuntime::start_composed(
                settings,
                checked,
                startup,
                (),
                move |_, _, _| {
                    source_opens.fetch_add(1, Ordering::Relaxed);
                    panic!("unexpected source open");
                },
                move |_, control, store| {
                    use_storage_policy(&mut client, store);
                    let bound_interface = bind(control, client, store)?;
                    bound.send(())?;
                    resume.recv_timeout(WAIT)?;
                    Ok(bound_interface)
                },
            )?)
        };
        if config_failed {
            let error = start().err().unwrap();
            assert_eq!(
                error.downcast_ref::<ConfigError>(),
                Some(&ConfigError::InvalidToml)
            );
            assert!(matches!(
                at_bind.try_recv(),
                Err(mpsc::TryRecvError::Disconnected)
            ));
        } else {
            thread::scope(|scope| {
                let starting = scope.spawn(move || {
                    let error = start().err().unwrap();
                    assert!(matches!(
                        error.downcast_ref::<RuntimeError>(),
                        Some(RuntimeError::Cancelled)
                    ));
                });
                pending(&at_bind);
                assert!(cancel.cancel());
                release.send(()).unwrap();
                starting.join().unwrap();
            });
        }
        assert_eq!(opens.load(Ordering::Relaxed), 0);
        assert!(matches!(
            lookup.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn hosted_application_paces_acknowledgements_replies_and_notices_after_rate_limits() {
    const SHORT: &str = r#"{"ok":false,"error_code":429,"parameters":{"retry_after":1}}"#;
    const LONG: &str = r#"{"ok":false,"error_code":429,"parameters":{"retry_after":300}}"#;
    let fixture = Fixture::new();
    let settings = fixture.archive_settings_with_routes(false, "2002");
    let preflight = checked(&settings);
    let (acks, acked) = mpsc::channel();
    let (replies, replied) = mpsc::channel();
    let (notices, notified) = mpsc::channel();
    let (client, _) = with_hosted_send(lookup_client(&settings), move |request| {
        let acks = acks.clone();
        let replies = replies.clone();
        let notices = notices.clone();
        async move {
            let path = request.url().path().to_owned();
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            let (lane, content, first) = match path.as_str() {
                "/botsynthetic/sendChatAction" => return Ok(async_response(200, CALLBACK_OK)),
                "/botsynthetic/getUpdates" => {
                    if body["offset"] == 0 {
                        return Ok(batch(vec![
                            update_body(1, ALICE, "start", true),
                            update_body(2, ALICE, "help", true),
                            update_body(3, ALICE, "status", true),
                        ]));
                    }
                    return std::future::pending().await;
                }
                "/botsynthetic/answerCallbackQuery" => {
                    let id = body["callback_query_id"].as_str().unwrap();
                    (acks, id, id == "query-1")
                }
                "/botsynthetic/sendMessage" => {
                    let text = body["text"].as_str().unwrap();
                    if body["chat_id"] == 2001 {
                        assert_eq!(body["parse_mode"], "HTML");
                        (replies, text, text == "<b>Surveillance controls</b>")
                    } else {
                        (
                            notices,
                            text,
                            text.starts_with("ℹ️ <b>Surveillance service started</b>"),
                        )
                    }
                }
                _ => panic!("unexpected dispatch: {path}"),
            };
            lane.send((Instant::now(), content.to_owned())).unwrap();
            Ok(async_response(429, if first { SHORT } else { LONG }))
        }
    });
    let runtime = run(settings, preflight, client);
    let (notice_start, first_notice) = pending(&notified);
    assert_eq!(
        first_notice,
        "ℹ️ <b>Surveillance service started</b> (1 occurrences)"
    );
    let control = runtime.control();
    control.signals.notify(Notice::PublicationFailed, 1);
    control.signals.notify(Notice::PublicationRecovered, 1);

    let (ack_start, first_ack) = pending(&acked);
    assert_eq!(first_ack, "query-1");
    let (reply_start, first_reply) = pending(&replied);
    assert_eq!(first_reply, "<b>Surveillance controls</b>");
    for (lane, first, second) in [
        (&acked, ack_start, "query-2"),
        (&replied, reply_start, "<b>Available commands</b>"),
        (
            &notified,
            notice_start,
            "⚠️ <b>Publication or delivery failed</b>",
        ),
    ] {
        let (sent, text) = pending(lane);
        assert!(sent.duration_since(first) >= Duration::from_secs(1));
        assert!(text.starts_with(second), "{text}");
        assert_eq!(
            lane.recv_timeout(Duration::from_millis(100)),
            Err(mpsc::RecvTimeoutError::Timeout)
        );
    }

    let stop = Instant::now();
    runtime.shutdown().unwrap();
    assert!(stop.elapsed() < WAIT);
}
