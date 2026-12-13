use std::{
    ffi::CString,
    mem::offset_of,
    os::fd::{AsRawFd, FromRawFd},
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{Mutex, atomic::AtomicI64, mpsc},
    thread,
};

use sha2::{Digest, Sha256};

use super::*;
use crate::{
    config::HOSTED_VIDEO_LIMIT_BYTES,
    delivery::{Checkpoint, DeliveryFailure, DeliveryLoop, SourceSpan, TransferPartId},
    orchestrator::{ActorId, ControlOrigin, RouteId},
    storage::{EventPart, IncidentId, MediaError, MediaId, MediaJobId, MediaStorage, TransferLane},
    transfer::Cancellation,
};

const CEILING: u64 = 256_000;
const NOW: i64 = 1_000;
const EXPIRY: i64 = NOW + 30 * 24 * 60 * 60 * 1_000;
const WATCHDOG: Duration = Duration::from_secs(30);

impl Fixture {
    fn delivery_settings(&self, max_attempts: u32) -> Settings {
        self.delivery_settings_for_routes(max_attempts, "[2001]")
    }

    fn delivery_settings_for_routes(&self, max_attempts: u32, routes: &str) -> Settings {
        self.delivery_settings_with_ceiling(max_attempts, routes, CEILING)
    }

    fn delivery_settings_with_ceiling(
        &self,
        max_attempts: u32,
        routes: &str,
        ceiling: u64,
    ) -> Settings {
        Settings::parse(&self.delivery_settings_text(max_attempts, routes, ceiling)).unwrap()
    }

    fn delivery_settings_text(&self, max_attempts: u32, routes: &str, ceiling: u64) -> String {
        include_str!("../../../../config.example.toml")
            .replace("/data/", &format!("{}/", self.0.display()))
            .replace(
                "/run/surveillance/scratch",
                self.0.join("scratch").to_str().unwrap(),
            )
            .replace("control = []", "control = [{actor = 1, route = 2001}]")
            .replace(
                "delivery_routes = []",
                &format!("delivery_routes = {routes}"),
            )
            .replace(
                "min_archive_free_bytes = 10000000000",
                "min_archive_free_bytes = 1",
            )
            .replace(
                "video_max_bytes = 45000000",
                &format!("video_max_bytes = {ceiling}"),
            )
            .replace(
                "max_attempts = 12",
                &format!("max_attempts = {max_attempts}"),
            )
    }

    fn generate(&self, name: &str, size: &str, duration: &str) -> PathBuf {
        let path = self.0.join(name);
        run(ffmpeg()
            .args([
                "-f",
                "lavfi",
                "-i",
                &format!("testsrc2=size={size}:rate=25"),
            ])
            .args(["-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000"])
            .args(["-t", duration, "-c:v", "libx264", "-g", "16", "-bf", "0"])
            .args(["-threads", "2", "-crf", "6", "-sc_threshold", "0"])
            .args(["-c:a", "aac", "-b:a", "96k", "-movie_timescale", "1000000"])
            .arg(&path));
        path
    }

    fn manifest(&self, job: MediaJobId) -> Vec<ManifestPart> {
        let db = rusqlite::Connection::open_with_flags(
            self.0.join("state/surveillance.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let mut query = db
            .prepare(
                "SELECT ordinal, source_start, source_end, bytes, fingerprint, is_last, receipt
             FROM delivery_parts WHERE job = ? ORDER BY ordinal",
            )
            .unwrap();
        query
            .query_map([job.number()], |row| {
                Ok(ManifestPart {
                    id: TransferPartId {
                        job,
                        ordinal: row.get(0)?,
                    },
                    span: SourceSpan {
                        start: row.get(1)?,
                        end: row.get(2)?,
                    },
                    bytes: row.get(3)?,
                    hash: row.get(4)?,
                    last: row.get(5)?,
                    receipt: row.get(6)?,
                })
            })
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn workspaces(&self) -> usize {
        match fs::read_dir(self.0.join("spool/transfer-workspaces")) {
            Ok(entries) => entries.count(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
            Err(error) => panic!("read transfer workspaces: {error}"),
        }
    }

    fn attempts(&self, job: MediaJobId) -> u64 {
        rusqlite::Connection::open_with_flags(
            self.0.join("state/surveillance.db"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap()
        .query_row(
            "SELECT count(*) FROM delivery_attempts WHERE job = ?",
            [job.number()],
            |row| row.get(0),
        )
        .unwrap()
    }
}

fn publish_preview(store: &mut MediaStorage, incident: IncidentId, preview: &[u8]) -> MediaId {
    publish_preview_at(store, incident, preview, NOW)
}

fn publish_preview_at(
    store: &mut MediaStorage,
    incident: IncidentId,
    preview: &[u8],
    now: i64,
) -> MediaId {
    let id = store.begin_preview(incident).unwrap();
    store
        .grow(id, preview.len() as u64, 0)
        .unwrap()
        .source
        .write_all(preview)
        .unwrap();
    store.publish(id, now, &[]).unwrap();
    id
}

fn watch_open(path: &Path) -> File {
    let path = CString::new(path.as_os_str().as_encoded_bytes()).unwrap();
    // SAFETY: A successful init returns a new descriptor owned by this test.
    let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    assert!(fd >= 0, "inotify_init1: {}", io::Error::last_os_error());
    // SAFETY: fd is valid and ownership transfers to File exactly once.
    let watch = unsafe { File::from_raw_fd(fd) };
    // SAFETY: The descriptor is live and path is NUL-terminated.
    let id = unsafe { libc::inotify_add_watch(watch.as_raw_fd(), path.as_ptr(), libc::IN_OPEN) };
    assert!(id >= 0, "inotify_add_watch: {}", io::Error::last_os_error());
    watch
}

fn saw_open(mut watch: &File) -> bool {
    // A watch on the file itself has no filename field in its events.
    let mut event = [0; size_of::<libc::inotify_event>()];
    match watch.read(&mut event) {
        Ok(bytes) => {
            assert_eq!(bytes, event.len());
            let mask = offset_of!(libc::inotify_event, mask);
            let mask = u32::from_ne_bytes(event[mask..mask + size_of::<u32>()].try_into().unwrap());
            assert_eq!(mask, libc::IN_OPEN, "unexpected source watch event");
            true
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => false,
        Err(error) => panic!("read source watch: {error}"),
    }
}

fn publish_archive(store: &mut MediaStorage, event: EventPart, original: &[u8]) -> MediaId {
    let id = store.begin_archive(event).unwrap();
    let mut grant = store.grow(id, 1, original.len() as u64).unwrap();
    grant.output.as_mut().unwrap().write_all(original).unwrap();
    drop(grant);
    store.publish(id, NOW, &[]).unwrap();
    id
}

fn archive_without_preview(
    store: &mut MediaStorage,
    original: &[u8],
) -> (EventPart, MediaId, MediaJobId) {
    let event = store.start_incident(NOW).unwrap();
    store.fail_preview(event.incident).unwrap();
    let notice = store.select_notice(NOW, |_| true).unwrap().unwrap();
    assert!(store.finish_notice(notice, None).unwrap());
    let media = publish_archive(store, event, original);
    let [(job, _)] = store.automatic_jobs_after_at(media, None, NOW).unwrap()[..] else {
        panic!("expected one archive job")
    };
    (event, media, job)
}

fn ready_recorder_archive(
    fixture: &Fixture,
    store: &mut MediaStorage,
    bytes: &[u8],
) -> (PathBuf, MediaJobId) {
    let (event, media, job) = archive_without_preview(store, bytes);
    let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    // Model the durable proof left by a completed recorder publication.
    db.execute(
        "UPDATE media SET handoff = 1, output_generation = 1 WHERE id = ?",
        [media.revision()],
    )
    .unwrap();
    db.execute(
        "INSERT INTO recording_outcomes(media, claim, generation, bytes, digest,
                                         start_ns, end_ns, selection_limit, closed_ms)
         SELECT id, output_identity, output_generation, source_bytes, ?, 0, 1, 1, closed_ms
         FROM media WHERE id = ?",
        (Sha256::digest(bytes).as_slice(), media.revision()),
    )
    .unwrap();
    (fixture.0.join("recordings").join(event.archive_name()), job)
}

fn begin_delivery_with_write_contention(
    fixture: &Fixture,
    store: &mut MediaStorage,
    job: MediaJobId,
    now_ms: i64,
    while_waiting: impl FnOnce() + 'static,
) -> Option<MediaError> {
    use std::cell::RefCell;

    thread_local! {
        static ON_BUSY: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    let writer = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    ON_BUSY.with(|callback| {
        callback.replace(Some(Box::new(move || {
            while_waiting();
            writer.execute_batch("ROLLBACK").unwrap();
        })));
    });
    store.set_test_busy_handler(|_| {
        let callback = ON_BUSY.with(|callback| callback.take());
        if let Some(callback) = callback {
            callback();
            true
        } else {
            false
        }
    });

    let error = store.begin_delivery(job, now_ms).err();
    assert!(ON_BUSY.with(|callback| callback.take().is_none()));
    error
}

fn assert_no_attempt(fixture: &Fixture, job: MediaJobId) {
    assert_eq!(fixture.attempts(job), 0);
    let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    let count: u32 = db
        .query_row(
            "SELECT attempt_count FROM media_jobs WHERE id = ?",
            [job.number()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn recorder_archive_mutation_while_waiting_for_write_lock_does_not_charge() {
    let fixture = Fixture::new();
    let mut store = MediaStorage::open(&fixture.delivery_settings(1)).unwrap();
    let (path, job) = ready_recorder_archive(&fixture, &mut store, b"recorded");
    assert_eq!(
        begin_delivery_with_write_contention(&fixture, &mut store, job, NOW, move || {
            let mut file = fs::OpenOptions::new().write(true).open(path).unwrap();
            let modified = file.metadata().unwrap().modified().unwrap();
            file.write_all(b"modified").unwrap();
            file.set_modified(modified - Duration::from_secs(2))
                .unwrap();
        }),
        Some(MediaError::Unavailable)
    );
    assert_no_attempt(&fixture, job);
}

#[test]
fn recorder_archive_expiry_while_waiting_for_write_lock_leaves_job_pending() {
    const REMAINING_MS: u64 = 250;
    for missing in [false, true] {
        let fixture = Fixture::new();
        let mut store = MediaStorage::open(&fixture.delivery_settings(1)).unwrap();
        let (path, job) = ready_recorder_archive(&fixture, &mut store, b"recorded");
        if missing {
            fs::remove_file(path).unwrap();
        }
        let error = begin_delivery_with_write_contention(
            &fixture,
            &mut store,
            job,
            EXPIRY - REMAINING_MS as i64,
            || thread::sleep(Duration::from_millis(REMAINING_MS)),
        );
        assert_eq!(error, Some(MediaError::Unavailable));
        assert_no_attempt(&fixture, job);
        let status = store.delivery_status(job).unwrap();
        assert_eq!(status.failure, None);
        assert!(!status.failure_notice_pending);
    }
}

#[test]
fn missing_recorder_archive_settles_with_occupied_workspace() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(1);
    let mut store = MediaStorage::open(&settings).unwrap();
    let (path, job) = ready_recorder_archive(&fixture, &mut store, b"recorded");
    fs::write(path, b"modified").unwrap();
    let spool = store.transfer_spool();
    let _occupied = spool
        .reserve_shared(TransferLane::Archive, Instant::now() + WATCHDOG)
        .unwrap();
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (client, _) = with_mock_send(client, |request| async move {
        assert!(request.url().path().ends_with("/sendMessage"));
        Ok(async_response(200, ACK))
    });
    let store = deliver_until(store, client, NOW, |store| {
        store.delivery_status(job).unwrap().failure == Some(DeliveryFailure::Missing)
    });
    assert_eq!(fixture.attempts(job), 0);
    assert!(fixture.manifest(job).is_empty());
    assert_eq!(fixture.workspaces(), 1);
    drop(store);
}

fn drive_until(delivery: &mut DeliveryLoop<HostedDelivery>, finished: impl Fn() -> bool) {
    let deadline = Instant::now() + WATCHDOG;
    while !finished() {
        assert!(
            Instant::now() < deadline,
            "delivery did not reach the expected state"
        );
        delivery.tick().unwrap();
        thread::sleep(Duration::from_millis(10));
    }
}

fn ffmpeg() -> Command {
    let mut command = Command::new("ffmpeg");
    command.args(["-nostdin", "-v", "error", "-xerror"]);
    command
}

fn run(command: &mut Command) -> Output {
    let result = command.output().unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    result
}

#[derive(Debug, PartialEq, Eq)]
struct ManifestPart {
    id: TransferPartId,
    span: SourceSpan,
    bytes: u64,
    hash: [u8; 32],
    last: bool,
    receipt: Option<String>,
}

struct Upload {
    caption: String,
    duration: u64,
    video: Vec<u8>,
}

impl Upload {
    async fn capture(request: reqwest::Request) -> Result<Self, Failure> {
        assert_eq!(
            request.url().as_str(),
            "https://api.telegram.org/botsynthetic/sendVideo"
        );
        assert_eq!(request.method(), reqwest::Method::POST);
        let length: usize = request.headers()["content-length"]
            .to_str()
            .unwrap()
            .parse()
            .unwrap();
        let boundary = request.headers()["content-type"]
            .to_str()
            .unwrap()
            .strip_prefix("multipart/form-data; boundary=")
            .unwrap();
        let tail = format!("\r\n--{boundary}--\r\n");
        let bytes = request_bytes(request).await?;
        assert_eq!(bytes.len(), length);
        let bytes = bytes.strip_suffix(tail.as_bytes()).unwrap();
        let (header, video) = split_at(bytes, b"name=\"video\"");
        let (file_header, video) = split_at(video, b"\r\n\r\n");
        assert!(
            std::str::from_utf8(file_header)
                .unwrap()
                .contains("Content-Type: video/mp4")
        );
        let header = std::str::from_utf8(header).unwrap();
        let field = |name| {
            header
                .split_once(&format!("name=\"{name}\"\r\n\r\n"))
                .unwrap()
                .1
                .lines()
                .next()
                .unwrap()
        };
        assert_eq!(field("chat_id"), CHAT.0.to_string());
        assert_eq!(field("parse_mode"), "HTML");
        assert!(field("caption").len() <= 1024);
        assert!((1..CEILING).contains(&(video.len() as u64)));
        assert!((video.len() as u64) < HOSTED_VIDEO_LIMIT_BYTES);
        Ok(Self {
            caption: field("caption").to_owned(),
            duration: field("duration").parse().unwrap(),
            video: video.to_owned(),
        })
    }

    fn verify(&self, part: &ManifestPart, path: &Path) {
        assert_eq!(
            self.caption,
            format!("🎬 <b>Recording part</b> <code>{}</code>", part.id)
        );
        assert_eq!(self.video.len() as u64, part.bytes);
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&self.video)), part.hash);
        let micros = part.span.end - part.span.start;
        assert_eq!(self.duration, micros.div_ceil(1_000_000));
        fs::write(path, &self.video).unwrap();
        let video = run(ffmpeg().arg("-i").arg(path).args([
            "-map",
            "0:v:0",
            "-vf",
            "scale=16:16,format=gray",
            "-threads",
            "1",
            "-fps_mode",
            "passthrough",
            "-f",
            "rawvideo",
            "pipe:1",
        ]));
        assert_eq!(video.stdout.len() as u64, micros / 40_000 * 256);
        let audio = run(ffmpeg().arg("-i").arg(path).args([
            "-map",
            "0:a:0",
            "-t",
            &format!("{}.{:06}", micros / 1_000_000, micros % 1_000_000),
            "-ar",
            "48000",
            "-ac",
            "1",
            "-f",
            "s16le",
            "pipe:1",
        ]));
        assert_eq!(audio.stdout.len() as u64, micros * 48_000 / 1_000_000 * 2);
        assert!(audio.stdout.iter().any(|&byte| byte != 0));
    }
}

fn split_at<'a>(bytes: &'a [u8], marker: &[u8]) -> (&'a [u8], &'a [u8]) {
    let offset = bytes
        .windows(marker.len())
        .position(|window| window == marker)
        .unwrap();
    (&bytes[..offset], &bytes[offset + marker.len()..])
}

fn deliver_until(
    store: MediaStorage,
    client: BotClient,
    now: i64,
    finished: impl Fn(&MediaStorage) -> bool,
) -> MediaStorage {
    let mut client = client;
    client.delivery_policy = store.delivery_route_policy();
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || Ok(now)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    run_until(delivery, &store, finished);
    Arc::try_unwrap(store).ok().unwrap().into_inner().unwrap()
}

fn run_until(
    delivery: DeliveryLoop<HostedDelivery>,
    store: &Mutex<MediaStorage>,
    finished: impl Fn(&MediaStorage) -> bool,
) {
    let handle = delivery.handle();
    let worker = thread::spawn(move || delivery.run());
    let deadline = Instant::now() + Duration::from_secs(60);
    let complete = loop {
        if finished(&store.lock().unwrap()) {
            break true;
        }
        if worker.is_finished() || Instant::now() >= deadline {
            break false;
        }
        thread::sleep(Duration::from_millis(10));
    };
    handle.stop();
    worker.join().unwrap().unwrap();
    assert!(
        complete,
        "the expected durable delivery state was not reached"
    );
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn prepared_v9_recovers_workspace_and_delivers_replayed_archive() {
    use std::os::{fd::AsRawFd, unix::fs::DirBuilderExt};

    use crate::storage::{
        MediaError, MediaProducer, RecordingLimits, RecordingStart, RecoveryTransition,
        StorageError, StoragePreflight, TransferLane,
    };
    use crate::transfer::Cancellation;

    let fixture = Fixture::new();
    let before = fixture.delivery_settings_for_routes(12, "[2001, 2002]");
    let settings = fixture.delivery_settings(12);
    let source = fixture.generate("archive.mp4", "160x90", "1.2");
    let bytes = fs::read(&source).unwrap();
    assert!(bytes.len() < CEILING as usize);
    run(ffmpeg().arg("-i").arg(source).args(["-f", "null", "-"]));

    let store = Mutex::new(MediaStorage::open(&before).unwrap());
    let producer = MediaProducer::new(&store);
    let allocation = producer
        .reserve_handoff(
            RecordingStart::Incident {
                triggered_at_ms: NOW,
            },
            RecordingLimits {
                source: 16,
                output: bytes.len() as u64,
                journal_fragments: 512,
                journal_terminal: 256,
            },
            NOW,
        )
        .unwrap();
    let mut grant = producer.open_handoff_writer(allocation.media).unwrap();
    let (source, _, journal) = grant.files();
    source.write_all(b"input").unwrap();
    journal.write_all(b"prefix").unwrap();
    grant.commit_prefixes().unwrap();
    drop(grant);

    let mut handoff = producer.begin_handoff(allocation.media).unwrap();
    assert!(handoff.inputs().unwrap().is_some());
    let span = 0..1_200_000_000;
    handoff.publication_intent(span.end, NOW).unwrap();
    let mut output = handoff.reset_output().unwrap();
    output.write_all(&bytes).unwrap();
    output.sync_all().unwrap();
    drop(output);
    let output = handoff.output().unwrap();
    let size = bytes.len() as u64;
    let digest = handoff.output_digest(&output, size).unwrap();
    let outcome = handoff
        .save_outcome(&output, size, span.clone(), span.end, NOW, digest)
        .unwrap();
    let archive_path = settings
        .storage()
        .archive_path
        .join(allocation.part.archive_name());
    // Interrupt installation after acceptance creates stable route jobs.
    fs::write(&archive_path, b"occupied").unwrap();
    assert!(!handoff.accept(&output, &outcome).unwrap());
    drop(output);
    assert_eq!(fs::read(&archive_path).unwrap(), b"occupied");
    fs::remove_file(&archive_path).unwrap();

    let origin = ControlOrigin {
        actor: Some(ActorId(1)),
        route: Some(LOOKUP_ROUTE),
    };
    let store = store.into_inner().unwrap();
    let jobs = store.delivery_status_after(origin, None).unwrap();
    let [(job, route, _), (revoked_job, _, _)] = jobs.as_slice() else {
        panic!("one accepted archive obligation per route");
    };
    assert_eq!(*route, LOOKUP_ROUTE);
    let (job, revoked_job) = (*job, *revoked_job);
    drop(store);

    let root = settings.storage().spool_path.join("transfer-workspaces");
    let slot = root.join("slot-1");
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&slot)
        .unwrap();
    let locked = File::open(&slot).unwrap();
    // SAFETY: the live directory descriptor stays locked until it is dropped.
    assert_eq!(
        unsafe { libc::flock(locked.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&settings.storage().scratch_path)
        .unwrap();

    let checked = StoragePreflight::check(&settings).unwrap();
    let (mut store, _) = MediaStorage::prepare(&settings, checked)
        .unwrap()
        .into_parts();
    let read = rusqlite::Connection::open_with_flags(
        settings.storage().state_path.join("surveillance.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let route_allowed = || {
        read.query_row(
            "SELECT allowed FROM delivery_route_policy WHERE route = 2002",
            [],
            |row| row.get::<_, bool>(0),
        )
        .unwrap()
    };
    assert!(route_allowed());
    assert_eq!(
        store.pending_recovery_after(None).unwrap(),
        [(allocation.media, RecoveryTransition::Publication)]
    );
    assert!(!archive_path.exists());
    assert!(slot.is_dir());
    let spool = store.transfer_spool();
    let reserve = || {
        spool.reserve(
            TransferLane::Archive,
            Instant::now() + Duration::from_secs(30),
            Cancellation::default(),
        )
    };
    assert_eq!(reserve().err(), Some(MediaError::Unavailable));
    assert_eq!(
        store.recover_transfer_workspaces(),
        Err(MediaError::State(StorageError::Busy))
    );
    assert!(slot.is_dir());
    assert_eq!(reserve().err(), Some(MediaError::Unavailable));
    drop(locked);
    fs::remove_dir(&slot).unwrap();
    fs::write(&slot, b"foreign").unwrap();
    assert_eq!(store.recover_transfer_workspaces(), Err(MediaError::File));
    assert_eq!(fs::read(&slot).unwrap(), b"foreign");
    assert_eq!(reserve().err(), Some(MediaError::Unavailable));
    assert!(route_allowed());
    assert!(!archive_path.exists());

    fs::remove_file(&slot).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&slot).unwrap();
    store.recover_transfer_workspaces().unwrap();
    assert!(!slot.exists());
    let recovered = reserve().unwrap();
    assert!(slot.is_dir());
    drop(recovered);
    assert!(!slot.exists());
    drop(spool);
    store.replace_delivery_authorization(&settings).unwrap();
    assert!(!route_allowed());
    drop(read);
    store.fail_preview(allocation.part.incident).unwrap();

    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (client, _) = with_mock_send(client, {
        let slot = slot.clone();
        let bytes = bytes.clone();
        move |request| {
            let slot = slot.clone();
            let bytes = bytes.clone();
            async move {
                if request.url().path().ends_with("/sendVideo") {
                    assert!(!slot.exists());
                    let upload = Upload::capture(request).await?;
                    assert_eq!(upload.video, bytes);
                    assert_eq!(
                        upload.caption,
                        format!(
                            "🎬 <b>Recording part</b> <code>{}</code>",
                            TransferPartId { job, ordinal: 0 }
                        )
                    );
                } else {
                    assert!(request.url().path().ends_with("/sendMessage"));
                }
                Ok(async_response(200, ACK))
            }
        }
    });
    let store = deliver_until(store, client, NOW, |store| {
        store.delivery_status(job).unwrap().confirmed
    });
    assert!(!store.delivery_status(revoked_job).unwrap().confirmed);
    assert!(store.pending_recovery_after(None).unwrap().is_empty());
    assert_eq!(fs::read(archive_path).unwrap(), bytes);
    drop(store);

    let parts = fixture.manifest(job);
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].receipt.as_deref(), Some("46"));
    assert!(fixture.manifest(revoked_job).is_empty());
    assert!(!slot.exists());
}

#[test]
fn shared_workspace_revalidates_expiry_route_and_shutdown_after_reserving() {
    enum Stop {
        Expiry,
        Revocation,
        Shutdown,
    }

    for stop in [Stop::Expiry, Stop::Revocation, Stop::Shutdown] {
        let fixture = Fixture::new();
        let settings = fixture.delivery_settings(1);
        let mut store = MediaStorage::open(&settings).unwrap();
        // These bytes require workspace before a materialization open.
        let (event, _, job) = archive_without_preview(&mut store, &vec![0; CEILING as usize]);
        let source = watch_open(&fixture.0.join("recordings").join(event.archive_name()));
        let spool = store.transfer_spool();
        let (client, _) = mock_with_settings(&settings, private_lookup);
        let (mut client, calls) = with_mock_send(client, |_| async {
            panic!("a cancelled selection started a send")
        });
        use_storage_policy(&mut client, &store);
        let client = Arc::new(client);
        let adapter = HostedDelivery::new(Arc::clone(&client), spool.clone());
        let store = Arc::new(Mutex::new(store));
        let clock = Arc::new(AtomicI64::new(NOW));
        let worker_clock = Arc::clone(&clock);
        let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || {
            Ok(worker_clock.load(Ordering::SeqCst))
        })
        .unwrap();
        let handle = delivery.handle();
        let verifier = DeliveryVerifier::start(client, handle.clone()).unwrap();
        wait_for_proof(&verifier, LOOKUP_ROUTE);
        let (stage, reached) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        delivery.set_checkpoint_hook(move |checkpoint| {
            if checkpoint == Checkpoint::AfterWorkspace {
                stage.send(()).unwrap();
                gate.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
            }
        });
        delivery.tick().unwrap();
        reached.recv_timeout(WATCHDOG).unwrap();
        assert_eq!(fixture.workspaces(), 1);
        assert_eq!(fixture.attempts(job), 0);
        match stop {
            Stop::Expiry => clock.store(EXPIRY, Ordering::SeqCst),
            Stop::Revocation => store
                .lock()
                .unwrap()
                .replace_delivery_authorization(&fixture.delivery_settings_for_routes(1, "[2002]"))
                .unwrap(),
            Stop::Shutdown => handle.stop(),
        }
        release.send(()).unwrap();
        let deadline = Instant::now() + WATCHDOG;
        while spool.reserved_filesystem_bytes() != 0 {
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        drop(delivery);
        assert_eq!(fixture.workspaces(), 0);
        assert_eq!(fixture.attempts(job), 0);
        assert!(fixture.manifest(job).is_empty());
        assert!(!saw_open(&source));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn direct_preview_retries_busy_admission_without_repreparing() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(1);
    let bytes = fs::read(fixture.generate("direct-preview.mp4", "160x90", "1.2")).unwrap();
    assert!(bytes.len() < CEILING as usize);
    let mut store = MediaStorage::open(&settings).unwrap();
    let incident = store.start_incident(NOW).unwrap().incident;
    let media = publish_preview(&mut store, incident, &bytes);
    let job = store.automatic_jobs_after_at(media, None, NOW).unwrap()[0].0;

    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (mut client, calls) = with_mock_send(client, move |request| {
        let bytes = bytes.clone();
        async move {
            assert_eq!(Upload::capture(request).await?.video, bytes);
            Ok(async_response(200, ACK))
        }
    });
    use_storage_policy(&mut client, &store);
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    let (stage, reached) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    delivery.set_checkpoint_hook(move |checkpoint| {
        if matches!(
            checkpoint,
            Checkpoint::BeforeDirectAdmission | Checkpoint::DirectAdmissionBusy
        ) {
            stage.send(checkpoint).unwrap();
            gate.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
        }
    });

    delivery.tick().unwrap();
    assert_eq!(
        reached.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::BeforeDirectAdmission
    );
    let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    resume.send(()).unwrap();
    assert_eq!(
        reached.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::DirectAdmissionBusy
    );
    assert_eq!(fixture.attempts(job), 0);
    assert_eq!(fixture.workspaces(), 0);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    db.execute_batch("ROLLBACK").unwrap();
    resume.send(()).unwrap();

    drive_until(&mut delivery, || {
        store
            .lock()
            .unwrap()
            .delivery_status(job)
            .unwrap()
            .confirmed
    });
    assert!(reached.try_recv().is_err());
    assert_eq!(fixture.attempts(job), 1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.workspaces(), 0);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn shared_workspace_wait_preserves_preview_progress_and_receipt_charge() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(1);
    let original = fs::read(fixture.generate("large.mp4", "640x360", "3.2")).unwrap();
    let preview = fs::read(fixture.generate("small.mp4", "160x90", "1.2")).unwrap();
    assert!(original.len() > CEILING as usize);
    assert!(preview.len() < CEILING as usize);

    let mut store = MediaStorage::open(&settings).unwrap();
    let (event, _, archive_job) = archive_without_preview(&mut store, &original);
    let (other, _, next_archive) = archive_without_preview(&mut store, &original);
    let incident = store.start_incident(NOW).unwrap().incident;
    let preview_id = publish_preview(&mut store, incident, &preview);
    let preview_job = store
        .automatic_jobs_after_at(preview_id, None, NOW)
        .unwrap()[0]
        .0;
    let source = watch_open(&fixture.0.join("recordings").join(event.archive_name()));
    let other_source = watch_open(&fixture.0.join("recordings").join(other.archive_name()));
    let spool = store.transfer_spool();
    let workspace = spool
        .reserve(
            TransferLane::Archive,
            Instant::now() + WATCHDOG,
            Cancellation::default(),
        )
        .unwrap();

    let archive_captions = [archive_job, next_archive].map(|job| {
        format!(
            "🎬 <b>Recording part</b> <code>{}</code>",
            TransferPartId { job, ordinal: 0 }
        )
    });
    let sent_archive = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&sent_archive);
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (mut client, calls) = with_mock_send(client, move |request| {
        let preview = preview.clone();
        let observed = Arc::clone(&observed);
        let archive_captions = archive_captions.clone();
        async move {
            let upload = Upload::capture(request).await?;
            if archive_captions.contains(&upload.caption) {
                observed.store(true, Ordering::SeqCst);
            } else {
                assert_eq!(upload.video, preview);
            }
            Ok(async_response(200, ACK))
        }
    });
    use_storage_policy(&mut client, &store);
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), spool.clone());
    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    let (stage, reached) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    delivery.set_checkpoint_hook(move |checkpoint| {
        if matches!(
            checkpoint,
            Checkpoint::BeforeWorkspace
                | Checkpoint::WorkspaceAdmissionBusy
                | Checkpoint::ReceiptBusy
        ) || (checkpoint == Checkpoint::BeforeReceipt && sent_archive.load(Ordering::SeqCst))
        {
            stage.send(checkpoint).unwrap();
            gate.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
        }
    });

    delivery.tick().unwrap();
    assert_eq!(
        reached.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::BeforeWorkspace
    );
    drive_until(&mut delivery, || {
        store
            .lock()
            .unwrap()
            .delivery_status(preview_job)
            .unwrap()
            .confirmed
    });
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.workspaces(), 1);
    assert_eq!(fixture.attempts(archive_job), 0);
    assert_eq!(fixture.attempts(next_archive), 0);
    assert!(!saw_open(&source));
    assert!(!saw_open(&other_source));

    // The occupied workspace refuses the selected archive with no attempt.
    // The next provisional selection still owns the one archive lane.
    release.send(()).unwrap();
    let await_workspace = |delivery: &mut DeliveryLoop<HostedDelivery>| {
        drive_until(delivery, || match reached.try_recv() {
            Ok(checkpoint) => {
                assert_eq!(checkpoint, Checkpoint::BeforeWorkspace);
                true
            }
            Err(mpsc::TryRecvError::Empty) => false,
            Err(error) => panic!("workspace worker exited: {error}"),
        });
    };
    await_workspace(&mut delivery);
    assert_eq!(fixture.attempts(archive_job), 0);
    assert_eq!(fixture.attempts(next_archive), 0);
    assert!(!saw_open(&source));
    assert!(!saw_open(&other_source));
    drop(workspace);
    spool.fail_next_workspace_open();
    release.send(()).unwrap();
    await_workspace(&mut delivery);
    assert_eq!(fixture.workspaces(), 0);
    assert_eq!(
        fixture.attempts(archive_job) + fixture.attempts(next_archive),
        0
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    // Reuse the preview lane after the failed archive setup and before retry.
    let bytes = fs::read(fixture.0.join("small.mp4")).unwrap();
    let unrelated = {
        let mut store = store.lock().unwrap();
        let incident = store.start_incident(NOW).unwrap().incident;
        let preview = publish_preview(&mut store, incident, &bytes);
        store.automatic_jobs_after_at(preview, None, NOW).unwrap()[0].0
    };
    drive_until(&mut delivery, || {
        store
            .lock()
            .unwrap()
            .delivery_status(unrelated)
            .unwrap()
            .confirmed
    });
    assert_eq!(calls.load(Ordering::Relaxed), 2);

    // Block the attempt transaction after workspace admission.
    let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    release.send(()).unwrap();
    assert_eq!(
        reached.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::WorkspaceAdmissionBusy
    );
    assert_eq!(fixture.workspaces(), 0);
    assert_eq!(fixture.attempts(archive_job), 0);
    assert_eq!(fixture.attempts(next_archive), 0);
    assert!(!saw_open(&source));
    assert!(!saw_open(&other_source));
    db.execute_batch("ROLLBACK").unwrap();
    release.send(()).unwrap();
    await_workspace(&mut delivery);
    release.send(()).unwrap();
    assert_eq!(
        reached.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::BeforeReceipt
    );
    assert_eq!(fixture.workspaces(), 1);
    let charged = spool.reserved_filesystem_bytes();
    assert!(charged > 0);
    db.execute_batch("BEGIN").unwrap();
    db.query_row("SELECT id FROM media_jobs LIMIT 1", [], |row| {
        row.get::<_, i64>(0)
    })
    .unwrap();
    release.send(()).unwrap();
    assert_eq!(
        reached.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::ReceiptBusy
    );
    assert_eq!(fixture.workspaces(), 1);
    assert_eq!(spool.reserved_filesystem_bytes(), charged);
    assert!(
        fixture
            .manifest(archive_job)
            .iter()
            .chain(&fixture.manifest(next_archive))
            .all(|part| part.receipt.is_none())
    );
    db.execute_batch("ROLLBACK").unwrap();
    release.send(()).unwrap();
    // The worker settles independently. Avoid selecting further parts.
    let deadline = Instant::now() + WATCHDOG;
    while fixture.workspaces() != 0 {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    drop(delivery);
    assert_eq!(spool.reserved_filesystem_bytes(), 0);
    assert_eq!(
        fixture.attempts(archive_job) + fixture.attempts(next_archive),
        1
    );
    assert_eq!(
        fixture
            .manifest(archive_job)
            .iter()
            .chain(&fixture.manifest(next_archive))
            .filter(|part| part.receipt.as_deref() == Some("46"))
            .count(),
        1
    );
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn shared_workspace_scheduler_preserves_preview_at_exact_capacity() {
    let fixture = Fixture::new();
    let preview = fs::read(fixture.generate("large-preview.mp4", "640x360", "1.2")).unwrap();
    assert!(preview.len() >= CEILING as usize);
    let initial = fixture.delivery_settings(1);
    let capture = initial.recording().preview_source_bytes();
    let cap = capture + preview.len() as u64 + 2 * (CEILING - 1);
    let settings = Settings::parse(
        &fixture
            .delivery_settings_text(1, "[2001]", CEILING)
            .replace("spool_bytes = 536870912", &format!("spool_bytes = {cap}")),
    )
    .unwrap();
    assert_eq!(settings.storage().spool_bytes, cap);
    let mut store = MediaStorage::open(&settings).unwrap();
    let (_, _, stalled_archive) = archive_without_preview(&mut store, &preview);
    let (_, _, queued_archive) = archive_without_preview(&mut store, &preview);

    let expired = store.start_incident(0).unwrap();
    let expired_media = store.begin_archive(expired).unwrap();
    let mut grant = store.grow(expired_media, 1, 3).unwrap();
    grant.output.as_mut().unwrap().write_all(b"old").unwrap();
    drop(grant);
    store.publish(expired_media, 0, &[]).unwrap();
    let expired_path = fixture.0.join("recordings").join(expired.archive_name());
    assert!(expired_path.exists());

    let recording = store.start_incident(NOW).unwrap().incident;
    let producer_id = store.begin_preview(recording).unwrap();
    let mut producer = store.grow(producer_id, capture, 0).unwrap();
    producer.source.write_all(b"capture").unwrap();
    producer.source.sync_all().unwrap();

    let spool = store.transfer_spool();
    let workspace = fixture.0.join("spool/transfer-workspaces/slot-0");
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (mut client, calls) = with_mock_send(client, move |request| {
        let workspace = workspace.clone();
        async move {
            assert!(workspace.is_dir());
            assert!((Upload::capture(request).await?.video.len() as u64) < CEILING);
            Ok(async_response(200, ACK))
        }
    });
    use_storage_policy(&mut client, &store);
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), spool.clone());
    let store = Arc::new(Mutex::new(store));
    let now = Arc::new(AtomicI64::new(NOW));
    let clock = Arc::clone(&now);
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || {
        Ok(clock.load(Ordering::SeqCst))
    })
    .unwrap();
    let handle = delivery.handle();
    let verifier = DeliveryVerifier::start(client, handle.clone()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    let (occupied, entered) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let first = AtomicBool::new(true);
    let selections = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&selections);
    delivery.set_checkpoint_hook(move |checkpoint| {
        if checkpoint == Checkpoint::BeforeWorkspace {
            observed.fetch_add(1, Ordering::SeqCst);
        }
        if checkpoint == Checkpoint::AfterWorkspace && first.swap(false, Ordering::SeqCst) {
            occupied.send(()).unwrap();
            gate.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
        }
    });
    delivery.tick().unwrap();
    entered.recv_timeout(WATCHDOG).unwrap();
    assert_eq!(fixture.workspaces(), 1);
    assert_eq!(fixture.attempts(stalled_archive), 0);

    let (preview_job, preview_media, held_archive_media, event, revision) = {
        let mut store = store.lock().unwrap();
        let event = store.start_incident(NOW).unwrap();
        let media = publish_preview(&mut store, event.incident, &preview);
        let held = publish_archive(&mut store, event, &preview);
        let job = store.automatic_jobs_after_at(media, None, NOW).unwrap()[0].0;
        let ready = store
            .event_ready_media(event.incident, None)
            .unwrap()
            .into_iter()
            .find(|media| media.preview)
            .unwrap();
        (job, media, held, event.incident, ready.revision())
    };
    let publisher = crate::storage::MediaProducer::new(&store);
    let mut playback = publisher
        .open_event_playback(event, revision, true, &AtomicBool::new(false))
        .unwrap()
        .unwrap();
    let preview_path = fixture
        .0
        .join("spool")
        .join(format!("media-{revision}.stage"));
    let watch = watch_open(&preview_path);

    let (exact, unit) = spool.workspace_filesystem_boundary();
    spool.set_workspace_available(exact - unit);
    let before = store.lock().unwrap().delivery_status(preview_job).unwrap();
    // Expire only the older, unrelated original while the archive lane is stalled.
    now.store(EXPIRY - 500, Ordering::SeqCst);
    drive_until(&mut delivery, || {
        !expired_path.exists() && selections.load(Ordering::SeqCst) >= 3
    });
    assert_eq!(fixture.workspaces(), 1);
    assert_eq!(fixture.attempts(preview_job), 0);
    assert_eq!(fixture.attempts(queued_archive), 0);
    assert!(fixture.manifest(preview_job).is_empty());
    assert!(!saw_open(&watch));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    {
        let store = store.lock().unwrap();
        assert_eq!(store.delivery_status(preview_job).unwrap(), before);
        assert!(
            store
                .automatic_jobs_after_at(held_archive_media, None, EXPIRY - 500)
                .unwrap()
                .is_empty()
        );
    }

    spool.set_workspace_available(exact);
    drive_until(&mut delivery, || {
        store
            .lock()
            .unwrap()
            .delivery_status(preview_job)
            .unwrap()
            .confirmed
    });
    assert_eq!(fixture.attempts(preview_job), 1);
    assert_eq!(fixture.attempts(queued_archive), 0);
    assert_eq!(
        fixture.manifest(preview_job)[0].receipt.as_deref(),
        Some("46")
    );
    let mut bytes = Vec::new();
    playback.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, preview);
    assert_eq!(producer.source.limit(), capture);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    handle.stop();
    resume.send(()).unwrap();
    drop(delivery);
    assert_eq!(fixture.workspaces(), 0);
    // Isolate the logical cap from filesystem headroom and drive the same
    // deletion transition used by scheduler maintenance.
    spool.set_workspace_available(u64::MAX);
    assert!(!publisher.reclaim_preview(preview_media).unwrap());
    assert!(preview_path.exists());
    assert!(
        publisher
            .open_event_playback(event, revision, true, &AtomicBool::new(false))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        publisher.grow(producer_id, 1, 0).err(),
        Some(MediaError::Pressure)
    );
    drop(playback);
    assert!(publisher.reclaim_preview(preview_media).unwrap());
    assert!(!preview_path.exists());
    assert!(publisher.grow(producer_id, 1, 0).is_ok());
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn shared_workspace_regenerates_sealed_preview_when_original_would_now_fit() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(3);
    let source = fs::read(fixture.generate("large-preview.mp4", "640x360", "1.2")).unwrap();
    let raised_ceiling = 4_000_000;
    assert!((CEILING..raised_ceiling).contains(&(source.len() as u64)));
    let mut store = MediaStorage::open(&settings).unwrap();
    let incident = store.start_incident(NOW).unwrap().incident;
    let media = publish_preview(&mut store, incident, &source);
    let job = store.automatic_jobs_after_at(media, None, NOW).unwrap()[0].0;

    let first = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&first);
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (client, calls) = with_mock_send(client, move |request| {
        let recorded = Arc::clone(&recorded);
        async move {
            *recorded.lock().unwrap() = Upload::capture(request).await?.video;
            Ok(async_response(
                429,
                r#"{"ok":false,"error_code":429,"parameters":{"retry_after":20}}"#,
            ))
        }
    });
    let store = deliver_until(store, client, NOW, |store| {
        store.delivery_status(job).unwrap().retry_at_ms.is_some()
    });
    let retry = store.delivery_status(job).unwrap().retry_at_ms.unwrap();
    let sealed = fixture.manifest(job);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(sealed.len(), 1);
    assert!(sealed[0].last);
    assert_eq!(sealed[0].receipt, None);
    let expected = Arc::try_unwrap(first).unwrap().into_inner().unwrap();
    assert_ne!(expected, source);
    assert_eq!(sealed[0].hash, <[u8; 32]>::from(Sha256::digest(&expected)));
    drop(store);

    let settings = fixture.delivery_settings_with_ceiling(3, "[2001]", raised_ceiling);
    let store = MediaStorage::open(&settings).unwrap();
    let workspace = fixture.0.join("spool/transfer-workspaces/slot-0");
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (client, calls) = with_mock_send(client, move |request| {
        let workspace = workspace.clone();
        let expected = expected.clone();
        async move {
            assert!(workspace.is_dir());
            assert_eq!(Upload::capture(request).await?.video, expected);
            Ok(async_response(200, ACK))
        }
    });
    let store = deliver_until(store, client, retry, |store| {
        store.delivery_status(job).unwrap().confirmed
    });
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.attempts(job), 2);
    let confirmed = fixture.manifest(job);
    assert_eq!(confirmed[0].span, sealed[0].span);
    assert_eq!(confirmed[0].hash, sealed[0].hash);
    assert_eq!(confirmed[0].receipt.as_deref(), Some("46"));
    assert_eq!(fixture.workspaces(), 0);
    drop(store);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn hosted_loop_sends_whole_preview_and_resumes_split_archive() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let preview = fs::read(fixture.generate("preview.mp4", "160x90", "1.2")).unwrap();
    let original = fs::read(fixture.generate("original.mp4", "640x360", "3.2")).unwrap();
    assert!(preview.len() < CEILING as usize);
    assert!(original.len() > CEILING as usize);
    let initial_hash = Sha256::digest(&original);

    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    let preview_id = publish_preview(&mut store, event.incident, &preview);
    let preview_job = store
        .automatic_jobs_after_at(preview_id, None, NOW)
        .unwrap()[0]
        .0;
    let archive_id = publish_archive(&mut store, event, &original);
    let original_path = fixture.0.join("recordings").join(event.archive_name());
    let origin = ControlOrigin {
        actor: Some(ActorId(1)),
        route: Some(RouteId(2001)),
    };
    let archive_job = store
        .delivery_status_after(origin, Some(preview_job))
        .unwrap()[0]
        .0;
    let uploads = Arc::new(Mutex::new(Vec::new()));
    let second_part = format!(
        "🎬 <b>Recording part</b> <code>{}</code>",
        TransferPartId {
            job: archive_job,
            ordinal: 1
        }
    );
    let fake_client = |settings, pause_after_first_part| {
        let observed = Arc::clone(&uploads);
        let second_part = second_part.clone();
        let (client, _) = mock_with_settings(settings, private_lookup);
        with_mock_send(client, move |request| {
            let observed = Arc::clone(&observed);
            let second_part = second_part.clone();
            async move {
                let upload = Upload::capture(request).await?;
                let pause = pause_after_first_part && upload.caption == second_part;
                observed.lock().unwrap().push(upload);
                Ok(if pause {
                    async_response(
                        429,
                        r#"{"ok":false,"error_code":429,"parameters":{"retry_after":20}}"#,
                    )
                } else {
                    async_response(200, ACK)
                })
            }
        })
    };

    let (client, first_calls) = fake_client(&settings, true);
    let store = deliver_until(store, client, NOW, |store| {
        store
            .delivery_status(archive_job)
            .unwrap()
            .retry_at_ms
            .is_some()
    });
    let retry = store
        .delivery_status(archive_job)
        .unwrap()
        .retry_at_ms
        .unwrap();
    assert_eq!(retry, NOW + 20_000);
    assert!(
        store
            .automatic_jobs_after_at(archive_id, None, retry - 1)
            .unwrap()
            .is_empty()
    );
    assert!(store.delivery_status(preview_job).unwrap().confirmed);
    assert!(!store.delivery_status(archive_job).unwrap().confirmed);
    assert_eq!(first_calls.load(Ordering::Relaxed), 3);
    let first_manifest = fixture.manifest(archive_job);
    assert!(first_manifest.len() > 1);
    assert_eq!(first_manifest[0].receipt.as_deref(), Some("46"));
    assert!(
        first_manifest[1..]
            .iter()
            .all(|part| part.receipt.is_none())
    );
    drop(store);

    let settings = fixture.delivery_settings_with_ceiling(12, "[2001]", 4_000_000);
    assert!(original.len() < settings.delivery().video_max_bytes as usize);
    let store = MediaStorage::open(&settings).unwrap();
    let before = store.delivery_status(archive_job).unwrap();
    let attempts = fixture.attempts(archive_job);
    let db = rusqlite::Connection::open_with_flags(
        settings.storage().state_path.join("surveillance.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let checkpoint = || {
        db.query_row(
        "SELECT next_transfer_part, manifest_sealed, attempt_count FROM media_jobs WHERE id = ?",
        [archive_job.number()],
        |row| Ok((row.get::<_, u64>(0)?, row.get::<_, bool>(1)?, row.get::<_, u64>(2)?)),
    ).unwrap()
    };
    let before_checkpoint = checkpoint();
    assert_eq!((before_checkpoint.0, before_checkpoint.1), (1, true));
    let watch = watch_open(&original_path);
    let spool = store.transfer_spool();
    let occupied = spool
        .reserve(
            TransferLane::Archive,
            Instant::now() + WATCHDOG,
            Cancellation::default(),
        )
        .unwrap();
    let (mut client, later_calls) = fake_client(&settings, false);
    use_storage_policy(&mut client, &store);
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), spool);
    let store = Arc::new(Mutex::new(store));
    let mut delivery =
        DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || Ok(retry)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    let refusals = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&refusals);
    delivery.set_checkpoint_hook(move |checkpoint| {
        if checkpoint == Checkpoint::BeforeWorkspace {
            observed.fetch_add(1, Ordering::SeqCst);
        }
    });
    // The second workspace request proves the first was refused and its
    // provisional selection released. The original was probed under its lease.
    drive_until(&mut delivery, || refusals.load(Ordering::SeqCst) >= 2);
    assert!(saw_open(&watch));
    assert_eq!(fixture.attempts(archive_job), attempts);
    assert_eq!(checkpoint(), before_checkpoint);
    assert_eq!(fixture.manifest(archive_job), first_manifest);
    assert_eq!(
        store.lock().unwrap().delivery_status(archive_job).unwrap(),
        before
    );
    assert!(
        store
            .lock()
            .unwrap()
            .delivery_status(preview_job)
            .unwrap()
            .confirmed
    );
    assert_eq!(later_calls.load(Ordering::Relaxed), 0);
    drop(occupied);
    run_until(delivery, &store, |store| {
        store.delivery_status(archive_job).unwrap().confirmed
    });
    let store = Arc::try_unwrap(store).ok().unwrap().into_inner().unwrap();
    let manifest = fixture.manifest(archive_job);
    assert_eq!(manifest.len(), first_manifest.len());
    assert_eq!(later_calls.load(Ordering::Relaxed), manifest.len() - 1);
    assert!(
        manifest
            .iter()
            .all(|part| part.receipt.as_deref() == Some("46"))
    );
    let uploads = uploads.lock().unwrap();
    let preview_manifest = fixture.manifest(preview_job);
    let [whole] = preview_manifest.as_slice() else {
        panic!("expected one whole preview")
    };
    assert!(whole.last);
    assert_eq!(
        whole.span,
        SourceSpan {
            start: 0,
            end: 1_200_000
        }
    );
    assert_eq!(uploads[0].video, preview);
    uploads[0].verify(whole, &fixture.0.join("sent-preview.mp4"));
    assert_eq!(uploads[2].video, uploads[3].video);
    let mut end = 0;
    for (ordinal, (part, previous)) in manifest.iter().zip(&first_manifest).enumerate() {
        assert_eq!(part.id.ordinal, ordinal as u64);
        assert_eq!(part.span, previous.span);
        assert_eq!(part.hash, previous.hash);
        assert_eq!(part.span.start, end);
        end = part.span.end;
        assert_eq!(part.last, ordinal + 1 == manifest.len());
        let wire_index = if ordinal == 0 { 1 } else { ordinal + 2 };
        uploads[wire_index].verify(part, &fixture.0.join(format!("sent-archive-{ordinal}.mp4")));
    }
    assert_eq!(end, 3_200_000);
    assert_eq!(
        Sha256::digest(fs::read(original_path).unwrap()),
        initial_hash
    );
    assert_eq!(fixture.workspaces(), 0);
    drop(store);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn preview_waits_for_verification_without_spending_its_only_attempt() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(1);
    let preview = fs::read(fixture.generate("preview.mp4", "160x90", "1.2")).unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    let preview_id = publish_preview(&mut store, event.incident, &preview);
    let sources: Vec<_> = fs::read_dir(fixture.0.join("spool"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "stage"))
        .collect();
    let [source] = sources.as_slice() else {
        panic!("expected exactly one published preview source");
    };
    let source_watch = watch_open(source);
    let jobs = store
        .automatic_jobs_after_at(preview_id, None, NOW)
        .unwrap();
    let job = jobs[0].0;
    let other_route = RouteId(1999);
    // Add the second lookup route after publication so it has no preview job.
    store
        .replace_delivery_authorization(&fixture.delivery_settings_for_routes(1, "[1999, 2001]"))
        .unwrap();
    let (refreshing, refresh_started) = mpsc::channel();
    let (release, refresh_gate) = mpsc::channel();
    let refresh_gate = Mutex::new(refresh_gate);
    let lookups = AtomicUsize::new(0);
    let (client, lookup_and_poll) = mock_with_settings(&settings, move |method, body, timeout| {
        if method == Method::GetUpdates {
            assert_eq!(timeout, Duration::from_secs(10));
            return Ok(response(
                200,
                r#"{"ok":true,"result":[{"update_id":40,"message":{
                "message_id":1,"date":100,"from":{"id":2001},
                "chat":{"id":2001,"type":"private"}}}]}"#,
            ));
        }
        let RequestBody::Json(ref request) = body else {
            panic!("expected numeric lookup request");
        };
        if request["chat_id"] == LOOKUP_ROUTE.0 && lookups.fetch_add(1, Ordering::Relaxed) == 1 {
            refreshing.send(()).map_err(|_| Failure::Exchange)?;
            refresh_gate
                .lock()
                .unwrap()
                .recv_timeout(timeout)
                .map_err(|_| Failure::Exchange)?;
        }
        private_lookup(method, body, timeout)
    });
    let (mut client, calls) = with_mock_send(client, move |request| {
        let expected = preview.clone();
        async move {
            assert_eq!(Upload::capture(request).await?.video, expected);
            Ok(async_response(200, ACK))
        }
    });
    use_storage_policy(&mut client, &store);
    let clock = TestClock::install(&mut client);
    let mut client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let mut poll = PollSession::new(40, None).unwrap();
    let (tx, _) = std::sync::mpsc::sync_channel(1);
    assert_eq!(
        poll.step(
            &mut client,
            Instant::now,
            || false,
            |_, _| panic!("no command"),
            &tx
        ),
        Step::Ready
    );
    assert_eq!(poll.offset(), 41);
    assert_eq!(lookup_and_poll.load(Ordering::Relaxed), 1);

    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let assert_unstarted = |delivery: &mut DeliveryLoop<HostedDelivery>| {
        delivery.tick().unwrap();
        assert!(!saw_open(&source_watch), "ineligible preview source opened");
        assert_eq!(fixture.attempts(job), 0);
        assert_eq!(fixture.workspaces(), 0);
        assert_eq!(
            store
                .lock()
                .unwrap()
                .automatic_jobs_after_at(preview_id, None, NOW)
                .unwrap(),
            jobs
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    };
    // A private poll update, an unrelated proof and an expired proof each
    // leave the attempt unstarted.
    assert_unstarted(&mut delivery);
    let verifier = DeliveryVerifier::start(Arc::clone(&client), delivery.handle()).unwrap();
    wait_for_proof(&verifier, other_route);
    assert_eq!(lookup_and_poll.load(Ordering::Relaxed), 2);
    assert_unstarted(&mut delivery);
    clock.advance_to(&client, Duration::from_secs(1));
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    store
        .lock()
        .unwrap()
        .replace_delivery_authorization(&settings)
        .unwrap();
    assert_eq!(lookup_and_poll.load(Ordering::Relaxed), 3);
    clock.advance_to(&client, Duration::from_secs(15 * 60 + 1));
    refresh_started
        .recv_timeout(Duration::from_secs(3))
        .unwrap();
    assert!(verifier.status(LOOKUP_ROUTE).unwrap().expires_at.is_none());
    assert_unstarted(&mut delivery);
    release.send(()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    run_until(delivery, &store, |store| {
        store.delivery_status(job).unwrap().confirmed
    });
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.attempts(job), 1);
    assert!(
        saw_open(&source_watch),
        "verified preview source did not open"
    );
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn hosted_loop_rechecks_allowlist_and_expiry_after_dispatch_marker() {
    for (failure, expire) in [
        (DeliveryFailure::Revoked, false),
        (DeliveryFailure::Retention, true),
    ] {
        let fixture = Fixture::new();
        let settings = fixture.delivery_settings(1);
        let preview = fs::read(fixture.generate("preview.mp4", "160x90", "1.2")).unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let event = store.start_incident(NOW).unwrap();
        let media = publish_preview(&mut store, event.incident, &preview);
        let job = store.automatic_jobs_after_at(media, None, NOW).unwrap()[0].0;
        let (client, _) = mock_with_settings(&settings, private_lookup);
        let (mut client, calls) = with_mock_send(client, move |request| async move {
            assert_eq!(request.url().path(), "/botsynthetic/sendMessage");
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(body["chat_id"], CHAT.0);
            assert_eq!(
                body["text"],
                format!(
                    "⚠️ <b>Recording delivery</b> <code>{job}</code>\n<i>Delivery stopped with parts unconfirmed.</i>"
                )
            );
            Ok(async_response(200, ACK))
        });
        use_storage_policy(&mut client, &store);
        let client = Arc::new(client);
        let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
        let store = Arc::new(Mutex::new(store));
        let clock = Arc::new(AtomicI64::new(NOW));
        let worker_clock = Arc::clone(&clock);
        let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || {
            Ok(worker_clock.load(Ordering::SeqCst))
        })
        .unwrap();
        let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
        wait_for_proof(&verifier, LOOKUP_ROUTE);
        let marked = Arc::new(AtomicBool::new(false));
        let worker_marked = Arc::clone(&marked);
        let (resume, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        delivery.set_checkpoint_hook(move |stage| {
            if stage == Checkpoint::AfterMarker {
                worker_marked.store(true, Ordering::SeqCst);
                gate.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
            }
        });
        drive_until(&mut delivery, || marked.load(Ordering::SeqCst));
        assert_eq!(fixture.workspaces(), 0);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(fixture.manifest(job).len(), 1);

        if expire {
            clock.store(EXPIRY, Ordering::SeqCst);
        } else {
            store
                .lock()
                .unwrap()
                .replace_delivery_authorization(&fixture.delivery_settings_for_routes(1, "[2002]"))
                .unwrap();
        }
        resume.send(()).unwrap();
        drive_until(&mut delivery, || {
            let status = store.lock().unwrap().delivery_status(job).unwrap();
            status.failure == Some(failure)
                && (!expire || !status.failure_notice_pending)
                && fixture.workspaces() == 0
        });
        let status = store.lock().unwrap().delivery_status(job).unwrap();
        assert!(!status.confirmed);
        assert!(!status.possible_duplicate);
        assert!(fixture.manifest(job)[0].receipt.is_none());
        assert_eq!(calls.load(Ordering::Relaxed), usize::from(expire));
    }
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn hosted_loop_preview_progresses_during_archive_stall_and_verification_withdrawal() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let preview = fs::read(fixture.generate("preview.mp4", "160x90", "1.2")).unwrap();
    let original = fs::read(fixture.generate("original.mp4", "640x360", "3.2")).unwrap();
    assert!(original.len() > CEILING as usize);
    let mut store = MediaStorage::open(&settings).unwrap();
    let (event, media, archive_job) = archive_without_preview(&mut store, &original);
    let original_path = fixture.0.join("recordings").join(event.archive_name());
    let spool = store.transfer_spool();
    let reserved_before = spool.reserved_filesystem_bytes();

    let entered = Arc::new(AtomicBool::new(false));
    let in_exchange = Arc::clone(&entered);
    let (late_receipt, response) = tokio::sync::oneshot::channel::<&'static str>();
    let response = Mutex::new(Some(response));
    let expected_preview = preview.clone();
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (mut client, calls) = with_mock_send(client, move |request| {
        let response = response.lock().unwrap().take();
        let entered = Arc::clone(&in_exchange);
        let expected_preview = expected_preview.clone();
        async move {
            if let Some(response) = response {
                assert_eq!(request.url().path(), "/botsynthetic/sendVideo");
                entered.store(true, Ordering::SeqCst);
                // Keep the request alive without polling its body.
                let receipt = response.await.unwrap();
                drop(request);
                return Ok(async_response(200, receipt));
            }
            assert_eq!(Upload::capture(request).await?.video, expected_preview);
            Ok(async_response(200, ACK))
        }
    });
    use_storage_policy(&mut client, &store);
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), spool.clone());
    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    drive_until(&mut delivery, || entered.load(Ordering::SeqCst));
    assert_eq!(fixture.workspaces(), 1);
    assert!(spool.reserved_filesystem_bytes() > reserved_before);
    let preview_job = {
        let mut store = store.lock().unwrap();
        assert_eq!(store.retire_at(media, EXPIRY), Err(MediaError::Unavailable));
        let event = store.start_incident(NOW).unwrap();
        let media = publish_preview(&mut store, event.incident, &preview);
        store.automatic_jobs_after_at(media, None, NOW).unwrap()[0].0
    };
    drive_until(&mut delivery, || {
        store
            .lock()
            .unwrap()
            .delivery_status(preview_job)
            .unwrap()
            .confirmed
            && fixture.workspaces() == 1
    });
    assert!(!late_receipt.is_closed());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert!(fixture.manifest(archive_job)[0].receipt.is_none());
    assert_eq!(
        fixture.manifest(preview_job)[0].receipt.as_deref(),
        Some("46")
    );

    verifier.stop();
    drive_until(&mut delivery, || {
        store
            .lock()
            .unwrap()
            .delivery_status(archive_job)
            .unwrap()
            .retry_at_ms
            .is_some()
            && fixture.workspaces() == 0
    });
    assert!(late_receipt.send(ACK).is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert!(fixture.manifest(archive_job)[0].receipt.is_none());
    assert_eq!(spool.reserved_filesystem_bytes(), reserved_before);
    {
        let store = store.lock().unwrap();
        assert!(store.notice_authorized(RouteId(CHAT.0 as u64)));
        let status = store.delivery_status(archive_job).unwrap();
        assert!(!status.confirmed);
        assert_eq!(status.failure, None);
        assert!(status.possible_duplicate);
        assert_eq!(
            Sha256::digest(fs::read(&original_path).unwrap()),
            Sha256::digest(&original)
        );
    }
    drive_until(&mut delivery, || {
        match store.lock().unwrap().retire_at(media, EXPIRY) {
            Ok(()) => true,
            Err(MediaError::Unavailable) => false,
            Err(error) => panic!("archive retirement failed: {error:?}"),
        }
    });
    assert!(!original_path.exists());
    let deadline = Instant::now() + WATCHDOG;
    let archive_slot = spool
        .reserve(TransferLane::Archive, deadline, Cancellation::default())
        .unwrap();
    let preview_slot = spool
        .reserve(TransferLane::Preview, deadline, Cancellation::default())
        .unwrap();
    assert_eq!(fixture.workspaces(), 2);
    drop((archive_slot, preview_slot));
    assert_eq!(fixture.workspaces(), 0);
    assert_eq!(spool.reserved_filesystem_bytes(), reserved_before);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn hosted_loop_retries_ambiguous_part_and_coalesces_warning_across_reopens() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(3);
    let original = fs::read(fixture.generate("original.mp4", "160x90", "1.2")).unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let (_, _, job) = archive_without_preview(&mut store, &original);
    let uploads = Arc::new(Mutex::new(Vec::new()));
    let warnings = Arc::new(AtomicUsize::new(0));
    let mut now = NOW;
    for (confirm, expected_delay) in [(false, 5_000), (false, 10_000), (true, 0)] {
        let received = Arc::clone(&uploads);
        let notices = Arc::clone(&warnings);
        let workspace = fixture.0.join("spool/transfer-workspaces/slot-1");
        let (client, _) = mock_with_settings(&settings, private_lookup);
        let (client, calls) = with_mock_send(client, move |request| {
            let received = Arc::clone(&received);
            let notices = Arc::clone(&notices);
            let workspace = workspace.clone();
            async move {
                if request.url().path() == "/botsynthetic/sendMessage" {
                    let body: Value =
                        serde_json::from_slice(&request_bytes(request).await?).unwrap();
                    assert_eq!(body["chat_id"], CHAT.0);
                    assert_eq!(
                        body["text"],
                        format!(
                            "⚠️ <b>Recording delivery</b> <code>{job}</code>\n<i>A retry may duplicate a part from an earlier attempt.</i>"
                        )
                    );
                    notices.fetch_add(1, Ordering::Relaxed);
                    return Ok(async_response(200, ACK));
                }
                assert!(!workspace.exists());
                let upload = Upload::capture(request).await?;
                received.lock().unwrap().push(upload);
                if confirm {
                    Ok(async_response(200, ACK))
                } else {
                    // The fake accepted the full upload but the response was lost.
                    Err(Failure::Exchange)
                }
            }
        });
        store = deliver_until(store, client, now, |store| {
            let status = store.delivery_status(job).unwrap();
            !status.ambiguity_notice_pending
                && if confirm {
                    status.confirmed
                } else {
                    status.retry_at_ms.is_some_and(|retry| retry > now)
                }
        });
        assert_eq!(
            calls.load(Ordering::Relaxed),
            if now == NOW { 2 } else { 1 }
        );
        let status = store.delivery_status(job).unwrap();
        assert!(status.possible_duplicate);
        assert_eq!(status.confirmed, confirm);
        assert_eq!(
            status.retry_at_ms,
            (!confirm).then_some(now + expected_delay)
        );
        let manifest = fixture.manifest(job);
        assert_eq!(manifest.len(), 1);
        assert_eq!(manifest[0].receipt.as_deref(), confirm.then_some("46"));
        assert_eq!(warnings.load(Ordering::Relaxed), 1);
        assert_eq!(fixture.workspaces(), 0);
        drop(store);
        store = MediaStorage::open(&settings).unwrap();
        assert_eq!(store.delivery_status(job).unwrap(), status);
        assert!(
            store
                .select_notice(now + 60_000, |_| true)
                .unwrap()
                .is_none()
        );
        now += expected_delay;
    }
    let uploads = uploads.lock().unwrap();
    let part = &fixture.manifest(job)[0];
    assert_eq!(part.id, TransferPartId { job, ordinal: 0 });
    assert_eq!(uploads.len(), 3);
    for upload in uploads.iter() {
        assert_eq!(
            upload.caption,
            format!("🎬 <b>Recording part</b> <code>{}</code>", part.id)
        );
        assert_eq!(upload.video, uploads[0].video);
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&upload.video)), part.hash);
    }
}

#[test]
fn accepted_notice_with_lost_receipt_is_not_replayed() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    store.fail_preview(event.incident).unwrap();
    assert!(store.select_notice(NOW, |_| true).unwrap().is_some());

    let fake_client = |rate_limited| {
        let (client, _) = mock_with_settings(&settings, private_lookup);
        with_mock_send(client, move |request| async move {
            assert_eq!(request.url().path(), "/botsynthetic/sendMessage");
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(body["chat_id"], CHAT.0);
            assert_eq!(body["parse_mode"], "HTML");
            assert_eq!(
                body["text"],
                format!(
                    "⚠️ <b>Event preview unavailable</b>\nEvent <code>{}</code>",
                    event.incident.get()
                )
            );
            if rate_limited {
                Ok(async_response(
                    429,
                    r#"{"ok":false,"error_code":429,"parameters":{"retry_after":20}}"#,
                ))
            } else {
                Err(Failure::Exchange)
            }
        })
    };
    let (client, calls) = fake_client(true);
    let retry = NOW + 20_000;
    let store = deliver_until(store, client, NOW, |store| {
        store.select_notice(retry, |_| true).unwrap().is_some()
            && store.select_notice(retry - 1, |_| true).unwrap().is_none()
    });
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let (client, calls) = fake_client(false);
    let store = deliver_until(store, client, retry, |store| {
        // Ask beyond the retry interval so a deferred notice still appears.
        calls.load(Ordering::Relaxed) == 1
            && store
                .select_notice(NOW + 60_000, |_| true)
                .unwrap()
                .is_none()
    });
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(store);
    let reopened = MediaStorage::open(&settings).unwrap();
    assert!(
        reopened
            .select_notice(NOW + 60_000, |_| true)
            .unwrap()
            .is_none()
    );
}

#[test]
fn accepted_notice_is_not_replayed_after_busy_shutdown() {
    use std::sync::mpsc;

    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    store.fail_preview(event.incident).unwrap();
    assert!(store.select_notice(NOW, |_| true).unwrap().is_some());

    let (mut client, _) = mock_with_settings(&settings, private_lookup);
    use_storage_policy(&mut client, &store);
    let (client, calls) = with_mock_send(client, move |request| async move {
        assert_eq!(request.url().path(), "/botsynthetic/sendMessage");
        let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
        assert_eq!(body["chat_id"], CHAT.0);
        assert_eq!(body["parse_mode"], "HTML");
        assert_eq!(
            body["text"],
            format!(
                "⚠️ <b>Event preview unavailable</b>\nEvent <code>{}</code>",
                event.incident.get()
            )
        );
        Ok(async_response(200, ACK))
    });
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let handle = delivery.handle();
    let verifier = DeliveryVerifier::start(Arc::clone(&client), handle.clone()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);

    let (entered, reached) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let wait = Duration::from_secs(3);
    delivery.set_checkpoint_hook(move |checkpoint| {
        if checkpoint == Checkpoint::AfterNoticeOutcome {
            entered.send(()).unwrap();
            gate.lock().unwrap().recv_timeout(wait).unwrap();
        }
    });
    delivery.tick().unwrap();
    reached.recv_timeout(wait).unwrap();
    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    handle.stop();
    release.send(()).unwrap();
    let shutdown = delivery.run();
    external.execute_batch("ROLLBACK").unwrap();
    drop((verifier, store));

    let reopened = MediaStorage::open(&settings).unwrap();
    assert!(
        reopened
            .select_notice(NOW + 60_000, |_| true)
            .unwrap()
            .is_none()
    );
    shutdown.unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn older_unverified_notice_does_not_hide_verified_notice_or_schedule_wake() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings_for_routes(1, "[2001, 2002]");
    let mut store = MediaStorage::open(&settings).unwrap();
    let older = store.start_incident(NOW - 1).unwrap().incident;
    store.fail_preview(older).unwrap();
    let verified_route = RouteId(2002);
    let already_sent = store
        .select_notice(NOW, |route| route == verified_route)
        .unwrap()
        .unwrap();
    store.finish_notice(already_sent, None).unwrap();

    let newer = store.start_incident(NOW).unwrap().incident;
    store.fail_preview(newer).unwrap();
    let (client, _) = mock_with_settings(&settings, |method, body, timeout| {
        if let RequestBody::Json(payload) = &body
            && payload["chat_id"] == 2001
        {
            return Ok(response(400, r#"{"ok":false,"error_code":400}"#));
        }
        private_lookup(method, body, timeout)
    });
    let (mut client, sends) = with_mock_send(client, move |request| async move {
        assert_eq!(request.url().path(), "/botsynthetic/sendMessage");
        let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
        assert_eq!(body["chat_id"], 2002);
        Ok(async_response(
            200,
            r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2002}}}"#,
        ))
    });
    client.delivery_policy = store.delivery_route_policy();
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, verified_route);
    let workers = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&workers);
    delivery.set_checkpoint_hook(move |stage| {
        if stage == Checkpoint::BeforeNotice {
            observed.fetch_add(1, Ordering::Relaxed);
        }
    });
    run_until(delivery, &store, |store| {
        sends.load(Ordering::Relaxed) == 1
            && store
                .select_notice(NOW, |route| route == verified_route)
                .unwrap()
                .is_none()
    });
    assert_eq!(workers.load(Ordering::Relaxed), 1);
    assert_eq!(sends.load(Ordering::Relaxed), 1);

    let mut store = store.lock().unwrap();
    let pending = store.select_notice(NOW, |_| true).unwrap().unwrap();
    assert!(matches!(
        pending.kind,
        crate::delivery::NoticeKind::Preview { incident, .. } if incident == older
    ));
    assert_eq!(pending.route, LOOKUP_ROUTE);
    store
        .finish_notice(pending, Some((NOW, Duration::from_secs(1))))
        .unwrap();
    assert!(store.next_delivery_wake(NOW, |_| true).unwrap().is_some());
    assert_eq!(
        store
            .next_delivery_wake(NOW, |route| route == verified_route)
            .unwrap(),
        None
    );
}

#[test]
fn revocation_between_notice_selection_and_binding_skips_worker() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(1);
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    store.fail_preview(event.incident).unwrap();
    let (client, _) = mock_with_settings(&settings, private_lookup);
    let (mut client, sends) = with_mock_send(client, |_| async {
        panic!("revoked notice reached transport");
    });
    client.delivery_policy = store.delivery_route_policy();
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let verifier = DeliveryVerifier::start(client, delivery.handle()).unwrap();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    let binds = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&binds);
    let workers = Arc::new(AtomicUsize::new(0));
    let started = Arc::clone(&workers);
    delivery.set_checkpoint_hook(move |stage| match stage {
        Checkpoint::BeforeNoticeBind => {
            observed.fetch_add(1, Ordering::Relaxed);
            verifier.stop();
        }
        Checkpoint::BeforeNotice => {
            started.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    });
    // Maintenance can request immediate turns while it visits its categories.
    assert!((0..32).any(|_| !delivery.tick().unwrap().is_zero()));
    drop(delivery);
    assert_eq!(binds.load(Ordering::Relaxed), 1);
    assert_eq!(workers.load(Ordering::Relaxed), 0);
    assert_eq!(sends.load(Ordering::Relaxed), 0);
    assert!(
        store
            .lock()
            .unwrap()
            .select_notice(NOW, |_| true)
            .unwrap()
            .is_some()
    );
}

#[test]
fn committed_policy_adds_routes_and_fences_removed_generation_without_reviving_old_jobs() {
    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    let old_preview = publish_preview(&mut store, event.incident, b"old preview");
    assert_eq!(
        store
            .automatic_jobs_after_at(old_preview, None, NOW)
            .unwrap()
            .len(),
        1
    );
    let (mut client, requests) = scripted_lookup(&settings);
    use_storage_policy(&mut client, &store);
    let clock = TestClock::install(&mut client);
    let client = Arc::new(client);
    let verifier = start_test_verifier(&client);
    let wait = Duration::from_secs(3);
    requests.recv_timeout(wait).unwrap().accept();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    let operation = Arc::new(send_operation());
    assert!(client.verification.bind(LOOKUP_ROUTE, &operation));

    let refresh_at = Duration::from_secs(7 * 60);
    clock.advance_to(&client, refresh_at);
    let refresh = requests.recv_timeout(wait).unwrap();
    assert_eq!(refresh.route, LOOKUP_ROUTE);
    let other = fixture.delivery_settings_for_routes(12, "[2002]");
    let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(matches!(
        store.replace_delivery_authorization(&other),
        Err(crate::storage::MediaError::State(
            crate::storage::StorageError::Busy
        ))
    ));
    assert!(!operation.is_cancelled());
    assert!(verifier.status(RouteId(2002)).is_none());
    db.execute_batch("ROLLBACK").unwrap();

    store.replace_delivery_authorization(&other).unwrap();
    assert!(operation.is_cancelled());
    assert!(verifier.status(LOOKUP_ROUTE).is_none());
    assert_lookup_error(
        &client,
        LOOKUP_ROUTE,
        Error::Terminal(Failure::InvalidLookupRoute),
    );
    assert!(requests.try_recv().is_err());
    let both = fixture.delivery_settings_for_routes(12, "[2002, 2001]");
    store.replace_delivery_authorization(&both).unwrap();
    refresh.accept();
    wait_for_lookup_completion(&client);
    assert!(verifier.status(LOOKUP_ROUTE).unwrap().expires_at.is_none());
    assert!(
        !client
            .verification
            .bind(LOOKUP_ROUTE, &Arc::new(send_operation()))
    );

    clock.advance_to(&client, refresh_at + Duration::from_secs(1));
    let added = requests.recv_timeout(wait).unwrap();
    assert_eq!(added.route, RouteId(2002));
    added.accept();
    wait_for_proof(&verifier, RouteId(2002));
    clock.advance_to(&client, refresh_at + Duration::from_secs(2));
    let readded = requests.recv_timeout(wait).unwrap();
    assert_eq!(readded.route, LOOKUP_ROUTE);
    readded.accept();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    assert!(!client.verification.is_bound(LOOKUP_ROUTE, &operation));
    assert!(
        store
            .automatic_jobs_after_at(old_preview, None, NOW)
            .unwrap()
            .is_empty()
    );

    let new_event = store.start_incident(NOW).unwrap();
    let new_preview = publish_preview(&mut store, new_event.incident, b"new preview");
    assert_eq!(
        store
            .automatic_jobs_after_at(new_preview, None, NOW)
            .unwrap()
            .len(),
        2
    );
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn stalled_media_send_expires_before_pending_refresh_finishes() {
    use std::sync::mpsc;

    struct ExchangeDrop(mpsc::Sender<()>);

    impl Drop for ExchangeDrop {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let preview = fs::read(fixture.generate("preview.mp4", "160x90", "1.2")).unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    let preview_id = publish_preview(&mut store, event.incident, &preview);
    let job = store
        .automatic_jobs_after_at(preview_id, None, NOW)
        .unwrap()[0]
        .0;
    let (mut client, lookups) = scripted_lookup(&settings);
    use_storage_policy(&mut client, &store);
    let clock = TestClock::install(&mut client);
    let (start, started) = mpsc::channel();
    let (drop_exchange, abandoned) = mpsc::channel();
    let (client, calls) = with_mock_send(client, move |request| {
        let start = start.clone();
        let dropped = ExchangeDrop(drop_exchange.clone());
        async move {
            assert_eq!(request.url().path(), "/botsynthetic/sendVideo");
            start.send(()).unwrap();
            // The producer cannot drain the multipart request while HTTP stalls.
            std::future::pending::<()>().await;
            drop((request, dropped));
            unreachable!()
        }
    });
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, || Ok(NOW)).unwrap();
    let handle = delivery.handle();
    let verifier = DeliveryVerifier::start(Arc::clone(&client), handle.clone()).unwrap();
    let worker = thread::spawn(move || delivery.run());
    let wait = Duration::from_secs(3);
    lookups.recv_timeout(wait).unwrap().accept();
    started.recv_timeout(wait).unwrap();

    clock.advance_to(&client, Duration::from_secs(7 * 60));
    lookups.recv_timeout(wait).unwrap().accept();
    wait_for_lookup_completion(&client);
    clock.advance_to(&client, Duration::from_secs(14 * 60));
    let refresh = lookups.recv_timeout(wait).unwrap();
    clock.advance_to(&client, Duration::from_secs(15 * 60));
    assert!(matches!(
        abandoned.recv_timeout(Duration::from_millis(20)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    clock.advance_to(&client, Duration::from_secs(22 * 60));
    abandoned.recv_timeout(wait).unwrap();
    let deadline = Instant::now() + wait;
    loop {
        if store
            .lock()
            .unwrap()
            .delivery_status(job)
            .unwrap()
            .possible_duplicate
        {
            break;
        }
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(5));
    }
    assert!(client.verification.lookup_pending());
    assert!(verifier.status(LOOKUP_ROUTE).unwrap().expires_at.is_none());
    assert!(
        fixture
            .manifest(job)
            .iter()
            .all(|part| part.receipt.is_none())
    );
    handle.stop();
    worker.join().unwrap().unwrap();
    refresh.accept();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
#[ignore = "requires local FFmpeg and FFprobe"]
fn media_receipt_busy_retry_rechecks_current_scope_and_preserves_a_renewed_scope() {
    use crate::storage::{StartupProgress, StoragePreflight};
    use std::{os::unix::fs::DirBuilderExt, sync::mpsc};
    static BUSY_HANDLER_CALLED: AtomicBool = AtomicBool::new(false);

    enum Case {
        Renew,
        Expire,
        Remove,
        Shutdown,
    }

    for case in [Case::Renew, Case::Expire, Case::Remove, Case::Shutdown] {
        let shutdown = matches!(case, Case::Shutdown);
        let confirmed = matches!(case, Case::Renew | Case::Shutdown);
        let expire = matches!(case, Case::Expire);
        let fixture = Fixture::new();
        let settings = fixture.delivery_settings(12);
        let preview = fs::read(fixture.generate("preview.mp4", "160x90", "1.2")).unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let now = if shutdown {
            MediaStorage::delivery_now().unwrap()
        } else {
            NOW
        };
        let event = store.start_incident(now).unwrap();
        let preview_id = publish_preview_at(&mut store, event.incident, &preview, now);
        let job = store
            .automatic_jobs_after_at(preview_id, None, now)
            .unwrap()[0]
            .0;
        let store = if shutdown {
            drop(store);
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&settings.storage().scratch_path)
                .unwrap();
            let checked = StoragePreflight::check(&settings).unwrap();
            let mut replay = MediaStorage::prepare(&settings, checked)
                .unwrap()
                .startup_replay();
            while replay.advance_durable(|| false).unwrap() != StartupProgress::Complete {}
            replay.shared_storage()
        } else {
            Arc::new(Mutex::new(store))
        };
        let (mut client, lookups) = scripted_lookup(&settings);
        use_storage_policy(&mut client, &store.lock().unwrap());
        let clock = TestClock::install(&mut client);
        let (sending, send_started) = mpsc::channel();
        let (client, calls) = with_mock_send(client, move |request| {
            let sending = sending.clone();
            async move {
                if request.url().path().ends_with("/sendMessage") {
                    sending.send(()).unwrap();
                    std::future::pending().await
                } else {
                    let _ = Upload::capture(request).await?;
                    Ok(async_response(200, ACK))
                }
            }
        });
        let client = Arc::new(client);
        let spool = if shutdown {
            store.lock().unwrap().checked_transfer_spool()
        } else {
            store.lock().unwrap().transfer_spool()
        };
        let adapter = HostedDelivery::new(Arc::clone(&client), spool);
        let mut delivery =
            DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || Ok(now)).unwrap();
        let wait = Duration::from_secs(3);
        let (stage, reached) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        let receipt_reached = AtomicBool::new(false);
        delivery.set_checkpoint_hook(move |checkpoint| {
            if checkpoint == Checkpoint::BeforeReceipt {
                receipt_reached.store(true, Ordering::Relaxed);
            }
            if matches!(
                checkpoint,
                Checkpoint::BeforeReceipt | Checkpoint::ReceiptBusy
            ) || (expire
                && checkpoint == Checkpoint::AfterCommitDecision
                && receipt_reached.load(Ordering::Relaxed))
            {
                stage.send(checkpoint).unwrap();
                gate.lock().unwrap().recv_timeout(wait).unwrap();
            }
        });
        let handle = delivery.handle();
        let verifier = DeliveryVerifier::start(Arc::clone(&client), handle.clone()).unwrap();
        lookups.recv_timeout(wait).unwrap().accept();
        wait_for_proof(&verifier, LOOKUP_ROUTE);
        delivery.tick().unwrap();
        assert!(reached.recv_timeout(wait).unwrap() == Checkpoint::BeforeReceipt);
        let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
        // The shared read lock permits receipt writes and blocks COMMIT.
        db.execute_batch("BEGIN").unwrap();
        db.query_row("SELECT id FROM media_jobs", [], |row| row.get::<_, i64>(0))
            .unwrap();
        BUSY_HANDLER_CALLED.store(false, Ordering::Relaxed);
        store.lock().unwrap().set_test_busy_handler(|_| {
            BUSY_HANDLER_CALLED.store(true, Ordering::Relaxed);
            false
        });
        let other_send = Arc::new(Operation::new(Instant::now() + wait * 4, None));
        assert!(client.verification.bind(LOOKUP_ROUTE, &other_send));
        release.send(()).unwrap();
        let expected = if expire {
            Checkpoint::AfterCommitDecision
        } else {
            Checkpoint::ReceiptBusy
        };
        assert!(reached.recv_timeout(wait).unwrap() == expected);
        if shutdown {
            store.lock().unwrap().startup_admission().unwrap().close();
            handle.stop();
        }
        clock.advance_to(&client, Duration::from_secs(7 * 60));
        let refresh = (!shutdown).then(|| lookups.recv_timeout(wait).unwrap());
        match case {
            Case::Renew => {
                refresh.unwrap().accept();
                wait_for_lookup_completion(&client);
                assert!(!other_send.is_cancelled());
            }
            Case::Expire => {
                let sending_client = Arc::clone(&client);
                let (finished, result) = mpsc::channel();
                let sender = thread::spawn(move || {
                    finished
                        .send(sending_client.send_automatic_html(LOOKUP_ROUTE, "test", &other_send))
                        .unwrap();
                });
                send_started.recv_timeout(wait).unwrap();
                clock.advance_to(&client, Duration::from_secs(15 * 60));
                assert!(matches!(
                    result.recv_timeout(wait).unwrap(),
                    Err(Error::Ambiguous(_))
                ));
                sender.join().unwrap();
                assert!(verifier.status(LOOKUP_ROUTE).unwrap().expires_at.is_none());
                assert!(fixture.manifest(job)[0].receipt.is_none());
                release.send(()).unwrap();
                assert!(reached.recv_timeout(wait).unwrap() == Checkpoint::ReceiptBusy);
            }
            Case::Remove => {
                db.execute_batch("ROLLBACK").unwrap();
                store
                    .lock()
                    .unwrap()
                    .replace_delivery_authorization(
                        &fixture.delivery_settings_for_routes(12, "[2002]"),
                    )
                    .unwrap();
                assert!(verifier.status(LOOKUP_ROUTE).is_none());
            }
            Case::Shutdown => {
                assert!(verifier.status(LOOKUP_ROUTE).unwrap().expires_at.is_some());
            }
        }
        assert!(
            !BUSY_HANDLER_CALLED.load(Ordering::Relaxed),
            "authorized COMMIT invoked the busy handler"
        );
        if !matches!(case, Case::Remove) {
            db.execute_batch("ROLLBACK").unwrap();
        }
        release.send(()).unwrap();
        let deadline = Instant::now() + wait;
        loop {
            let status = store.lock().unwrap().delivery_status(job).unwrap();
            if status.confirmed || status.possible_duplicate {
                assert_eq!(status.confirmed, confirmed);
                assert_eq!(status.possible_duplicate, !confirmed);
                if matches!(case, Case::Remove) {
                    assert_eq!(
                        status.failure,
                        Some(crate::delivery::DeliveryFailure::Revoked)
                    );
                }
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            fixture.manifest(job)[0].receipt.as_deref(),
            confirmed.then_some("46")
        );
        drop(delivery);
        assert_eq!(calls.load(Ordering::Relaxed), 1 + usize::from(expire));
        if shutdown {
            assert!(lookups.try_recv().is_err());
        }
    }
}

#[test]
fn accepted_notice_is_not_replayed_when_proof_expires_after_send() {
    use std::sync::mpsc;

    let fixture = Fixture::new();
    let settings = fixture.delivery_settings(12);
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(NOW).unwrap();
    store.fail_preview(event.incident).unwrap();
    let (mut client, lookups) = scripted_lookup(&settings);
    use_storage_policy(&mut client, &store);
    let clock = TestClock::install(&mut client);
    let (client, calls) = with_mock_send(client, |_| async { Ok(async_response(200, ACK)) });
    let client = Arc::new(client);
    let adapter = HostedDelivery::new(Arc::clone(&client), store.transfer_spool());
    let store = Arc::new(Mutex::new(store));
    let now = Arc::new(std::sync::atomic::AtomicI64::new(NOW));
    let time = Arc::clone(&now);
    let mut delivery = DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || {
        Ok(time.load(Ordering::Acquire))
    })
    .unwrap();
    let (entered, reached) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    let wait = Duration::from_secs(3);
    delivery.set_checkpoint_hook(move |checkpoint| {
        if checkpoint == Checkpoint::AfterNoticeOutcome {
            entered.send(()).unwrap();
            gate.lock().unwrap().recv_timeout(wait).unwrap();
        }
    });
    let verifier = DeliveryVerifier::start(Arc::clone(&client), delivery.handle()).unwrap();
    lookups.recv_timeout(wait).unwrap().accept();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    delivery.tick().unwrap();
    reached.recv_timeout(wait).unwrap();
    clock.advance_to(&client, Duration::from_secs(7 * 60));
    let refresh = lookups.recv_timeout(wait).unwrap();
    clock.advance_to(&client, Duration::from_secs(15 * 60));
    assert!(verifier.status(LOOKUP_ROUTE).unwrap().expires_at.is_none());
    let later = NOW + 600_000;
    assert!(
        store
            .lock()
            .unwrap()
            .select_notice(later, |_| true)
            .unwrap()
            .is_none()
    );
    release.send(()).unwrap();
    refresh.accept();
    wait_for_proof(&verifier, LOOKUP_ROUTE);
    now.store(later, Ordering::Release);
    for _ in 0..4 {
        delivery.tick().unwrap();
    }
    drop(delivery);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}
