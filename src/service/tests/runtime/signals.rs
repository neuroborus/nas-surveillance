use super::*;
use crate::{
    adapters::telegram::{
        BotClient,
        runtime::bind,
        tests::{
            async_response, lookup_client, request_bytes, scripted_lookup, use_storage_policy,
            with_hosted_send, with_mock_send,
        },
    },
    cli::{
        NormalError, NormalExit, SignalError, StartupError, Termination, run_with_bridge,
        signals::disposition,
    },
    config::{ConfigError, StartupConfig},
};
use std::{
    env,
    os::unix::{fs::symlink, process::CommandExt},
    process::{Command as ChildCommand, Stdio},
};

const CHILD_CASE: &str = "NAS_SURVEILLANCE_TEST_NORMAL_LAUNCH";
const CHILD_WAIT: Duration = Duration::from_secs(30);

#[test]
fn normal_launch_signal_before_admission() {
    child(
        "admission",
        "normal_launch_signal_before_admission",
        false,
        || clean_stop("admission"),
    );
}

#[test]
fn normal_launch_signal_before_control_publication() {
    child(
        "publication",
        "normal_launch_signal_before_control_publication",
        false,
        || clean_stop("publication"),
    );
}

#[test]
fn normal_launch_signal_during_source_start() {
    child(
        "source-start",
        "normal_launch_signal_during_source_start",
        false,
        || clean_stop("source-start"),
    );
}

#[test]
fn normal_launch_signal_after_publication() {
    child(
        "running",
        "normal_launch_signal_after_publication",
        false,
        || clean_stop("running"),
    );
}

#[test]
#[ignore = "requires FFmpeg"]
fn normal_launch_signal_reaps_generated_source() {
    let _capture = real_time_archive_fixture();
    child(
        "ffmpeg",
        "normal_launch_signal_reaps_generated_source",
        true,
        || clean_stop("ffmpeg"),
    );
}

#[test]
fn normal_launch_signal_preserves_hosted_fault() {
    child(
        "hosted-fault",
        "normal_launch_signal_preserves_hosted_fault",
        false,
        || fatal_stop(false),
    );
}

#[test]
fn normal_launch_signal_preserves_coordinator_fault() {
    child(
        "coordinator-fault",
        "normal_launch_signal_preserves_coordinator_fault",
        false,
        || fatal_stop(true),
    );
}

#[test]
fn normal_launch_invalid_settings_leave_old_state_untouched() {
    child(
        "invalid",
        "normal_launch_invalid_settings_leave_old_state_untouched",
        false,
        invalid_settings,
    );
}

#[test]
fn normal_launch_signal_cancels_hosted_lookup() {
    child(
        "lookup",
        "normal_launch_signal_cancels_hosted_lookup",
        false,
        || {
            let fixture = Fixture::new();
            let (config, settings) = configure_with_routes(&fixture, false, "3001");
            let (lookup, started) = mpsc::channel();
            let (client, _) = with_mock_send(lookup_client(&settings), move |request| {
                let lookup = lookup.clone();
                async move {
                    match request.url().path() {
                        "/botsynthetic/getChat" => {
                            let body: serde_json::Value =
                                serde_json::from_slice(&request_bytes(request).await?).unwrap();
                            if body["chat_id"] == 3001 {
                                let (send, receive) = tokio::sync::oneshot::channel();
                                lookup.send(send).unwrap();
                                return Ok(receive.await.unwrap());
                            }
                            let response = serde_json::json!({
                                "ok": true,
                                "result": { "id": body["chat_id"], "type": "private" },
                            });
                            Ok(async_response(200, response.to_string()))
                        }
                        "/botsynthetic/setMyCommands" => {
                            Ok(async_response(200, r#"{"ok":true,"result":true}"#))
                        }
                        "/botsynthetic/getUpdates" => std::future::pending().await,
                        _ => panic!("unexpected Telegram request"),
                    }
                }
            });
            let result = thread::spawn(move || {
                run_with_bridge(
                    &config,
                    Termination::install().unwrap(),
                    |config, checked, startup| {
                        start_fake(
                            config,
                            checked,
                            startup,
                            |_, _, _| panic!("unexpected source"),
                            move |control, store| Ok(bind_fake(client, control, store)),
                        )
                    },
                )
            });
            let held = started.recv_timeout(WAIT).unwrap();
            send_signal(libc::SIGTERM);
            eventually(|| result.is_finished().then_some(()));
            assert!(matches!(result.join().unwrap(), Ok(NormalExit::Signal)));
            assert!(held.is_closed());
            assert!(matches!(
                started.try_recv(),
                Err(mpsc::TryRecvError::Disconnected)
            ));
        },
    );
}

#[test]
fn normal_launch_signal_ownership_and_rollback() {
    child(
        "ownership",
        "normal_launch_signal_ownership_and_rollback",
        false,
        signal_ownership,
    );
}

fn child(case: &str, test: &str, ignored: bool, run: impl FnOnce()) {
    if env::var(CHILD_CASE).as_deref() == Ok(case) {
        run();
        return;
    }
    let mut command = ChildCommand::new(env::current_exe().unwrap());
    command
        .args([
            "--exact",
            &format!("service::tests::runtime::signals::{test}"),
            "--nocapture",
        ])
        .env(CHILD_CASE, case)
        .env_remove("TELEGRAM_BOT_TOKEN_FILE")
        .env("TELEGRAM_BOT_TOKEN", "123456:synthetic_token_material")
        .process_group(0)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit());
    if ignored {
        command.arg("--ignored");
    }
    let mut child = command.spawn().unwrap();
    let deadline = Instant::now() + CHILD_WAIT;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success(), "{test} exited with {status}");
            return;
        }
        if Instant::now() >= deadline {
            // The test subprocess owns this process group, including FFmpeg.
            unsafe { libc::kill(-(child.id() as libc::pid_t), libc::SIGKILL) };
            child.wait().unwrap();
            panic!("{test} exceeded {CHILD_WAIT:?}");
        }
        thread::sleep(POLL);
    }
}

fn send_signal(signal: libc::c_int) {
    // All process-directed signals target only the isolated harness child.
    assert_eq!(unsafe { libc::kill(libc::getpid(), signal) }, 0);
}

fn configure(fixture: &Fixture, audio: bool) -> (PathBuf, Settings) {
    configure_with_routes(fixture, audio, "2001, 2002")
}

fn configure_with_routes(fixture: &Fixture, audio: bool, routes: &str) -> (PathBuf, Settings) {
    let text = fixture
        .settings_text(routes, 120)
        .replace(
            "min_archive_free_bytes = 10000000000",
            "min_archive_free_bytes = 1",
        )
        .replace("startup_timeout_seconds = 2", "startup_timeout_seconds = 5")
        .replace("width = 1920", "width = 320")
        .replace("height = 1080", "height = 180")
        .replace("encoder = \"auto\"", "encoder = \"software\"")
        .replace(
            "enabled = true",
            if audio {
                "enabled = true"
            } else {
                "enabled = false"
            },
        );
    configure_text(fixture, &text)
}

fn configure_text(fixture: &Fixture, text: &str) -> (PathBuf, Settings) {
    let config = fixture.0.join("settings.toml");
    fs::write(&config, text).unwrap();
    let settings = Settings::parse(text).unwrap();
    for role in ["recordings", "state", "spool", "scratch"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(fixture.0.join(role))
            .unwrap();
    }
    (config, settings)
}

fn armed(settings: &Settings) {
    MediaStorage::open(settings)
        .unwrap()
        .storage_mut()
        .commit_intent(DesiredState::Armed)
        .unwrap();
}

fn assert_armed(settings: &Settings) {
    assert_eq!(
        reopen(settings).unwrap().startup_replay().intent(),
        DesiredState::Armed
    );
}

fn start_fake(
    config: StartupConfig,
    checked: StoragePreflight,
    startup: StartupCancellation,
    open: impl FnMut(
        &mut Capture<'_>,
        SourceMode,
        &Arc<AtomicBool>,
    ) -> Result<Box<dyn SourceSession>, CaptureError>
    + Send
    + 'static,
    local_bind: impl FnOnce(
        Control,
        &MediaStorage,
    ) -> Result<BoundInterface, crate::service::runtime::InterfaceError>
    + Send
    + 'static,
) -> Result<ArchiveRuntime, RuntimeError> {
    let (settings, _) = config.into_parts();
    ArchiveRuntime::start_composed(
        settings,
        checked,
        startup,
        (),
        open,
        move |_, control, store| local_bind(control, store),
    )
}

fn bind_fake(mut client: BotClient, control: Control, store: &MediaStorage) -> BoundInterface {
    use_storage_policy(&mut client, store);
    bind(control, client, store).unwrap()
}

fn clean_stop(case: &'static str) {
    let fixture = Fixture::new();
    let media = case == "ffmpeg";
    let (config, settings) = configure(&fixture, media);
    armed(&settings);
    let effects = Effects::default();
    let source = TestSource::new(effects.clone(), None);
    if media {
        source.queue_gray(0, 1, 0, true);
    }
    let (release_worker, held_worker) = mpsc::channel();
    let (worker_entered, wait_worker) = mpsc::channel();
    let bridge = Termination::install_paused(move || {
        worker_entered.send(()).unwrap();
        held_worker.recv_timeout(WAIT).unwrap();
    })
    .unwrap();
    wait_worker.recv_timeout(WAIT).unwrap();
    if case != "admission" {
        release_worker.send(()).unwrap();
    }
    let probe = bridge.probe();
    let (ready, phase) = mpsc::channel::<Control>();
    let (release, resume) = mpsc::channel();
    let (opened, opening) = mpsc::channel();
    let (client, lookups) = scripted_lookup(&settings);
    let lookups = (case == "admission").then_some(lookups);
    let (client, calls) = if case == "admission" {
        with_mock_send(client, |_| async { panic!("unexpected outbound dispatch") })
    } else {
        with_hosted_send(client, |_| std::future::pending())
    };
    let signal = if matches!(case, "admission" | "running") {
        libc::SIGINT
    } else {
        libc::SIGTERM
    };

    thread::scope(|scope| {
        let result = scope.spawn(|| {
            run_with_bridge(&config, bridge, |config, checked, startup| {
                let ready_at_bind = ready.clone();
                let effects = effects.clone();
                let runtime = start_fake(
                    config,
                    checked,
                    startup,
                    move |capture, mode, cancelled| {
                        assert!(matches!(mode, SourceMode::Surveillance));
                        effects.add("open");
                        opened.send(()).unwrap();
                        if case == "source-start" {
                            eventually(|| cancelled.load(Ordering::Acquire).then_some(()));
                            effects.add("open-cancelled");
                            return Err(CaptureError::WorkerFailed);
                        }
                        if media {
                            let capture = capture.start_synthetic_surveillance(
                                SyntheticInput::default(),
                                cancelled.clone(),
                            )?;
                            return Ok(Box::new(GeneratedSource {
                                capture,
                                detector: source.clone(),
                                use_capture_clock: false,
                            }));
                        }
                        Ok(Box::new(source.clone()))
                    },
                    move |control, store| {
                        if case == "admission" {
                            ready_at_bind.send(control.clone()).unwrap();
                            resume.recv_timeout(WAIT).unwrap();
                        }
                        Ok(bind_fake(client, control, store))
                    },
                );
                if case != "admission" {
                    let runtime = runtime?;
                    ready.send(runtime.control()).unwrap();
                    if case == "publication" {
                        // The caller has a runtime, but launch has not published it.
                        eventually(|| probe().retained.then_some(()));
                    }
                    return Ok(runtime);
                }
                // Signal worker is still paused here. The owner had to
                // deny admission and return before it could be released.
                assert!(matches!(&runtime, Err(RuntimeError::Cancelled)));
                release_worker.send(()).unwrap();
                runtime
            })
        });
        let control = phase.recv_timeout(WAIT).unwrap();
        if !matches!(case, "admission" | "publication") {
            eventually(|| probe().published.then_some(()));
        }
        match case {
            "admission" => {
                send_signal(signal);
                eventually(|| probe().stopped.then_some(()));
                assert!(!probe().admitted && !probe().published);
                release.send(()).unwrap();
            }
            "publication" => {
                opening.recv_timeout(WAIT).unwrap();
                assert!(probe().admitted && !probe().stopped && !probe().published);
                assert!(!control.is_shutting_down());
                send_signal(signal);
            }
            "source-start" => {
                opening.recv_timeout(WAIT).unwrap();
                send_signal(signal);
            }
            "ffmpeg" => {
                eventually_within(Duration::from_secs(8), || {
                    (effects.count("capture-video") > 0 && effects.count("capture-audio") > 0)
                        .then_some(())
                });
                send_signal(signal);
            }
            _ => {
                opening.recv_timeout(WAIT).unwrap();
                send_signal(signal);
            }
        }
        eventually(|| result.is_finished().then_some(()));
        assert!(matches!(result.join().unwrap(), Ok(NormalExit::Signal)));
        assert!(control.is_shutting_down());
        assert_eq!(probe().delivered, case != "admission");
    });

    match case {
        "admission" => {
            assert_eq!(effects.count("open"), 0);
            assert_eq!(calls.load(Ordering::Acquire), 0);
            assert!(matches!(
                lookups.unwrap().try_recv(),
                Err(mpsc::TryRecvError::Disconnected)
            ));
        }
        "source-start" => assert_eq!(effects.count("open-cancelled"), 1),
        "ffmpeg" => {
            assert_eq!(effects.count("reaped"), 1);
            assert_eq!(effects.count("scratch-released"), 1);
            // This child contains no other subprocesses.
            assert_eq!(
                unsafe { libc::waitpid(-1, std::ptr::null_mut(), libc::WNOHANG) },
                -1
            );
            assert_eq!(
                io::Error::last_os_error().raw_os_error(),
                Some(libc::ECHILD)
            );
        }
        _ => assert_eq!(effects.count("stopped"), 1),
    }
    assert_armed(&settings);
}

fn fatal_stop(coordinator: bool) {
    let fixture = Fixture::new();
    let (config, settings) = configure(&fixture, false);
    let mut store = MediaStorage::open(&settings).unwrap();
    store
        .storage_mut()
        .commit_intent(DesiredState::Armed)
        .unwrap();
    seed_delivery(&mut store);
    drop(store);
    let effects = Effects::default();
    let fail = Arc::new(AtomicBool::new(false));
    let source = TestSource::new(effects.clone(), None);
    let (status_entered, status_blocked) = mpsc::channel();
    let (panic_capture, status_release) = mpsc::channel();
    let (dropping, capture_dropping) = mpsc::channel();
    let (drop_capture, capture_release) = mpsc::channel();
    let mut capture = Some(FailingCapture {
        source: source.clone(),
        fail: fail.clone(),
        status_gate: Some((status_entered, status_release)),
        dropping,
        cleanup: capture_release,
    });
    let (release_delivery, delivery_release) = mpsc::channel();
    let delivery = FakeDelivery {
        effects: effects.clone(),
        wait_for_stop: true,
        cleanup: Some(Mutex::new(delivery_release)),
        panic_on_cleanup: true,
        ..FakeDelivery::default()
    };

    let (poll_entered, poll_blocked) = mpsc::channel();
    let (panic_poll, poll_release) = mpsc::channel();
    let poll_release = Arc::new(Mutex::new(poll_release));
    let (client, _) = with_hosted_send(lookup_client(&settings), move |request| {
        let poll_entered = poll_entered.clone();
        let poll_release = poll_release.clone();
        async move {
            if request.url().path().ends_with("/getUpdates") && !coordinator {
                poll_entered.send(()).unwrap();
                poll_release.lock().unwrap().recv_timeout(WAIT).unwrap();
                panic!("fixture hosted poll failure");
            }
            std::future::pending().await
        }
    });

    let (ready, control) = mpsc::channel();
    let bridge = Termination::install().unwrap();
    let result = thread::spawn(move || {
        run_with_bridge(&config, bridge, |config, checked, startup| {
            let runtime = start_fake(
                config,
                checked,
                startup,
                move |_, _, _| Ok(Box::new(capture.take().unwrap())),
                move |control, store| Ok(bind_fake(client, control, store).with_delivery(delivery)),
            )?;
            ready.send(runtime.control()).unwrap();
            Ok(runtime)
        })
    });
    let control = control.recv_timeout(WAIT).unwrap();
    effects.wait("send");
    let transport = Transport(control.clone());
    transport.wait_state(|status| status.camera == TrackState::Running);
    if coordinator {
        fail.store(true, Ordering::Release);
        status_blocked.recv_timeout(WAIT).unwrap();
    } else {
        poll_blocked.recv_timeout(WAIT).unwrap();
    }
    send_signal(libc::SIGTERM);
    effects.wait("send-cancelled");
    if coordinator {
        panic_capture.send(()).unwrap();
        capture_dropping.recv_timeout(WAIT).unwrap();
    } else {
        panic_poll.send(()).unwrap();
    }
    let expected = |error: &RuntimeError| {
        if coordinator {
            matches!(error, RuntimeError::WorkerStopped("coordinator"))
        } else {
            matches!(error, RuntimeError::Interface(error)
                if matches!(error.downcast_ref::<RuntimeError>(), Some(RuntimeError::WorkerStopped("telegram-poll"))))
        }
    };
    eventually(|| {
        control
            .signals
            .failures
            .lock()
            .unwrap()
            .primary()
            .filter(|error| expected(error))
            .map(|_| ())
    });
    assert!(!result.is_finished());
    assert_eq!(unsafe { libc::raise(libc::SIGINT) }, 0);
    release_delivery.send(()).unwrap();
    if coordinator {
        // The coordinator is still unwinding when the earlier-joined
        // delivery lane reports its separate worker error.
        eventually(|| {
            control
                .signals
                .failures
                .lock()
                .unwrap()
                .has_cleanup()
                .then_some(())
        });
    }
    drop_capture.send(()).unwrap();
    eventually(|| result.is_finished().then_some(()));
    let result = result.join().unwrap();
    assert!(
        matches!(
            &result,
            Err(NormalError::Runtime(RuntimeError::Teardown { primary, cleanup }))
                if expected(primary) && matches!(**cleanup, RuntimeError::Delivery(MediaError::Unavailable))
        ),
        "{result:?}"
    );
    assert_armed(&settings);
}

fn invalid_settings() {
    for populated in [false, true] {
        let fixture = Fixture::new();
        let (config, settings) = configure(&fixture, false);
        let state = fixture.0.join("state");
        let database = state.join("surveillance.db");
        let bytes = populated.then(|| {
            let old = Connection::open(&database).unwrap();
            crate::storage::init_v1_fixture(&old);
            old.execute_batch(
                "UPDATE intent SET armed = 1;
                 INSERT INTO incidents VALUES (7, 9);
                 INSERT INTO event_parts VALUES (11, 7);",
            )
            .unwrap();
            drop(old);
            fs::read(&database).unwrap()
        });
        let valid = fs::read_to_string(&config).unwrap();
        let invalid = valid.replace("actor = 1001", "actor = 0");
        fs::write(&config, invalid).unwrap();
        assert!(matches!(
            crate::cli::run_normal(&config),
            Err(NormalError::Startup(StartupError::Config(_)))
        ));
        let result = run_with_bridge(&config, Termination::install().unwrap(), |_, _, _| {
            panic!("invalid settings reached SQLite, source or outbound startup");
        });
        assert!(
            matches!(
                result,
                Err(NormalError::Startup(StartupError::Config(
                    ConfigError::Invalid(_)
                )))
            ),
            "{result:?}"
        );
        fs::write(&config, valid).unwrap();
        let spool = fixture.0.join("spool");
        fs::remove_dir(&spool).unwrap();
        symlink("state", &spool).unwrap();
        let result = run_with_bridge(&config, Termination::install().unwrap(), |_, _, _| {
            panic!("invalid storage preflight reached runtime startup");
        });
        assert!(matches!(
            result,
            Err(NormalError::Startup(StartupError::Storage(_)))
        ));
        let names: Vec<_> = fs::read_dir(state)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        if let Some(bytes) = bytes {
            assert_eq!(names, ["surveillance.db"]);
            assert_eq!(fs::read(database).unwrap(), bytes);
            fs::remove_file(&spool).unwrap();
            fs::DirBuilder::new().mode(0o700).create(&spool).unwrap();
            assert_armed(&settings);
        } else {
            assert!(names.is_empty());
        }
    }
}

fn signal_ownership() {
    let dispositions = || [disposition(libc::SIGINT), disposition(libc::SIGTERM)];
    let prior = dispositions();
    assert!(matches!(
        Termination::fail_second_install(),
        Err(SignalError::Install(io::ErrorKind::PermissionDenied))
    ));
    assert_eq!(dispositions(), prior);
    let bridge = Termination::install().unwrap();
    let installed = dispositions();
    assert_ne!(installed, prior);
    assert!(matches!(Termination::install(), Err(SignalError::InUse)));
    assert_eq!(dispositions(), installed);
    send_signal(libc::SIGINT);
    eventually(|| bridge.probe()().stopped.then_some(()));
    // Deliver synchronously on this child thread before restoring SIGTERM.
    assert_eq!(unsafe { libc::raise(libc::SIGTERM) }, 0);
    assert!(bridge.finish().unwrap());
    assert_eq!(dispositions(), prior);
    assert!(!Termination::install().unwrap().finish().unwrap());
    assert_eq!(dispositions(), prior);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn normal_launch_signal_during_busy_rollover_stop() {
    let _capture = real_time_archive_fixture();
    child(
        "rollover-stop",
        "normal_launch_signal_during_busy_rollover_stop",
        true,
        busy_rollover_stop,
    );
}

fn busy_rollover_stop() {
    let fixture = Fixture::new();
    let (config, settings) = configure_text(
        &fixture,
        &fixture.archive_settings_text(true, "2001, 2002", 5, 1),
    );
    armed(&settings);
    let (sealing, seal_started) = mpsc::channel();
    let (finish_seal, seal_gate) = mpsc::channel();
    let (client, _) = with_mock_send(lookup_client(&settings), |_| std::future::pending());
    let detector = TestSource::new(Effects::default(), None);
    let (transport, run) = run_recording(
        config,
        detector.clone(),
        move |store| {
            store.stall_next_seal(move || {
                sealing.send(()).unwrap();
                seal_gate.recv_timeout(ARCHIVE_WAIT).unwrap();
            });
        },
        move |control, store| bind_fake(client, control, store),
    );
    for second in 1..=7 {
        archive_activity(&detector, &detector.effects, second);
    }
    seal_started.recv_timeout(ARCHIVE_WAIT).unwrap();

    let mut blocker = fixture.connect();
    let write_lock = blocker
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    detector.gray(8000, 1, 40, true);
    detector.gray(8500, 1, 40, true);
    eventually(|| {
        transport
            .notices()
            .iter()
            .any(|entry| {
                entry.notice == Notice::RecordingWriteFailed(RecordingWriteError::ArchiveWrite)
            })
            .then_some(())
    });
    let saved_stop = |db: &Connection| {
        db.query_row(
            "SELECT recording_stop_ns FROM media JOIN recording_rollovers
             ON media.id = recording_rollovers.parent WHERE media.id = 1",
            [],
            |row| row.get::<_, Option<i64>>(0),
        )
        .unwrap()
    };
    assert_eq!(saved_stop(&write_lock), None);

    send_signal(libc::SIGTERM);
    detector.effects.wait("reaped");
    assert_eq!(saved_stop(&write_lock), None);
    assert!(!run.is_finished());
    write_lock.commit().unwrap();
    eventually(|| saved_stop(&blocker));
    assert_eq!(saved_stop(&blocker), Some(8_500_000_000));
    finish_seal.send(()).unwrap();
    assert!(matches!(run.join().unwrap(), Ok(NormalExit::Signal)));
    assert_eq!(detector.effects.count("scratch-released"), 1);
    assert_armed(&settings);
}

#[test]
#[ignore = "requires FFmpeg and FFprobe"]
fn normal_launch_scheduler_panic_recovers_pending_recording() {
    let _capture = real_time_archive_fixture();
    child(
        "scheduler-recording",
        "normal_launch_scheduler_panic_recovers_pending_recording",
        true,
        scheduler_panic_recording,
    );
}

fn scheduler_panic_recording() {
    let fixture = Fixture::new();
    let (config, settings) = configure_text(
        &fixture,
        &fixture.archive_settings_text(false, "2001, 2002", 12, 1),
    );
    let mut store = MediaStorage::open(&settings).unwrap();
    store
        .storage_mut()
        .commit_intent(DesiredState::Armed)
        .unwrap();
    seed_delivery(&mut store);
    drop(store);

    let detector = TestSource::new(Effects::default(), None);
    let fail = Arc::new(AtomicBool::new(false));
    let effects = Effects::default();
    let (release_attempt, cleanup) = mpsc::channel();
    let delivery = FakeDelivery {
        effects: effects.clone(),
        panic_on_selection: fail.clone(),
        wait_for_stop: true,
        panic_on_cleanup: true,
        cleanup: Some(Mutex::new(cleanup)),
        ..FakeDelivery::default()
    };
    let (client, _) = with_mock_send(lookup_client(&settings), |_| std::future::pending());
    let (_, run) = run_recording(
        config,
        detector.clone(),
        |_| {},
        move |control, store| bind_fake(client, control, store).with_delivery(delivery),
    );
    effects.wait("send");
    for second in 1..=4 {
        archive_activity(&detector, &detector.effects, second);
    }
    let db = fixture.connect();
    let (media, part) = eventually_within(ARCHIVE_WAIT, || {
        db.query_row(
            "SELECT id, part FROM media WHERE handoff AND phase = 'writing'
             AND replay_source_bytes > 0",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .ok()
    });

    fail.store(true, Ordering::Release);
    effects.wait("send-cancelled");
    detector.effects.wait("reaped");
    assert!(!run.is_finished());
    release_attempt.send(()).unwrap();
    let result = run.join().unwrap();
    assert!(
        matches!(
            &result,
            Err(NormalError::Runtime(RuntimeError::Teardown { primary, cleanup }))
                if matches!(**primary, RuntimeError::WorkerStopped("delivery"))
                    && matches!(
                        cleanup.as_ref(),
                        RuntimeError::Teardown { primary, cleanup }
                            if matches!(**primary, RuntimeError::Delivery(MediaError::Unavailable))
                                && matches!(**cleanup, RuntimeError::WorkerStopped("coordinator"))
                    )
        ),
        "{result:?}"
    );
    let phase = || {
        db.query_row(
            "SELECT phase FROM media WHERE id = ?1 AND part = ?2",
            [media, part],
            |row| row.get::<_, String>(0),
        )
    };
    assert_eq!(phase().unwrap(), "writing");
    assert_armed(&settings);
    let preflight = StoragePreflight::check(&settings).unwrap();
    let recovered = ArchiveRuntime::start_composed(
        settings,
        preflight,
        StartupCancellation::default(),
        (),
        |_, _, _| Ok(Box::new(TestSource::new(Effects::default(), None))),
        |_, _, _| Ok(BoundInterface::default()),
    )
    .unwrap();
    eventually_within(ARCHIVE_WAIT, || {
        phase().ok().filter(|phase| phase == "ready")
    });
    archived_file(&fixture, part, false);
    recovered.shutdown().unwrap();
}

fn run_recording(
    config: PathBuf,
    detector: TestSource,
    setup: impl FnOnce(&mut MediaStorage) + Send + 'static,
    bind: impl FnOnce(Control, &MediaStorage) -> BoundInterface + Send + 'static,
) -> (Transport, JoinHandle<Result<NormalExit, NormalError>>) {
    let (ready, control) = mpsc::channel();
    let source = detector.clone();
    let run = thread::spawn(move || {
        run_with_bridge(
            &config,
            Termination::install().unwrap(),
            |config, checked, startup| {
                let (settings, _) = config.into_parts();
                startup.claim()?;
                let replay = MediaStorage::prepare(&settings, checked)
                    .map_err(RuntimeError::Prepare)?
                    .startup_replay();
                setup(&mut replay.shared_storage().lock().unwrap());
                let runtime = ArchiveRuntime::start_replay(
                    settings,
                    replay,
                    startup,
                    (),
                    move |capture, mode, cancelled| {
                        assert!(matches!(mode, SourceMode::Surveillance));
                        let capture = capture.start_synthetic_surveillance(
                            SyntheticInput::default(),
                            Arc::clone(cancelled),
                        )?;
                        source.effects.add("archive-open");
                        Ok(Box::new(GeneratedSource {
                            capture,
                            detector: source.clone(),
                            use_capture_clock: false,
                        }))
                    },
                    move |_, control, store| Ok(bind(control, store)),
                )?;
                ready.send(runtime.control()).unwrap();
                Ok(runtime)
            },
        )
    });
    let transport = Transport(control.recv_timeout(WAIT).unwrap());
    detector.effects.wait("archive-open");
    detector.gray(0, 1, 0, true);
    transport.actual(ActualState::Armed);
    detector.trigger(400, 1, 160);
    transport.actual(ActualState::Recording);
    (transport, run)
}
