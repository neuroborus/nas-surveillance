use super::{
    MediaId, MediaJobId, MediaStorage,
    tests::{Fixture, OTHER, ROUTE, job_for, publish_original, validated_settings},
    wall_time_ms,
};
use crate::{
    config::Settings,
    delivery::{
        Checkpoint, DeliveryAdapter, DeliveryFailure, DeliveryLoop, DeliveryNotice, Dispatch,
        NoticeKind, NoticeOutcome, Operation, PartRequest, PayloadError, PayloadIo, PreparedPart,
        PreparedReader, Receipt, SendOutcome, SourceReader, SourceSpan, TransferPartId,
    },
    orchestrator::{ActorId, ControlOrigin, DesiredState, RouteId},
    storage::{
        EventPart, MediaError, MediaProducer, PreviewRecovery, StartupProgress, StoragePreflight,
        TransferSpool,
    },
};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::{Duration, Instant},
};

const WATCHDOG: Duration = Duration::from_secs(8);
const RETENTION: i64 = 30 * 86_400_000;

pub(super) enum Step {
    StallPreparation,
    CheckSourceCancellation,
    BeforeExternalIo(Receiver<()>),
    StallPayload(Receiver<()>),
    Block(Receiver<()>),
    ReturnLate(Receiver<()>),
    LateNotice,
    Outcome(SendOutcome),
}

#[derive(Debug)]
enum Event {
    Preparing(MediaJobId),
    BeforeExternalIo(MediaJobId),
    Send(TransferPartId, RouteId),
    Cancelled(MediaJobId),
    Notice(DeliveryNotice),
}

struct Synthetic {
    events: Sender<Event>,
    script: Mutex<HashMap<MediaJobId, VecDeque<Step>>>,
    verified: Option<RouteId>,
    spool: Option<TransferSpool>,
}

struct SyntheticPayload {
    bytes: Cursor<[u8; 4]>,
    stall: Option<(Sender<Event>, MediaJobId, Receiver<()>)>,
}

impl PayloadIo for SyntheticPayload {
    fn read(&mut self, buf: &mut [u8], operation: &Operation) -> io::Result<usize> {
        if let Some((events, job, gate)) = self.stall.take() {
            operation.wait_cancelled();
            events.send(Event::Cancelled(job)).unwrap();
            let _ = gate.recv_timeout(WATCHDOG);
            return Err(io::ErrorKind::TimedOut.into());
        }
        self.bytes.read(buf)
    }

    fn seek(&mut self, position: SeekFrom, _: &Operation) -> io::Result<u64> {
        self.bytes.seek(position)
    }
}

impl DeliveryAdapter for Synthetic {
    type Payload = SyntheticPayload;

    fn route_verified(&self, route: RouteId) -> bool {
        self.verified.is_none_or(|verified| verified == route)
    }

    fn bind_route(&self, route: RouteId, _: &Arc<Operation>) -> bool {
        self.route_verified(route)
    }

    fn shared_transfer_spool(&self) -> Option<&TransferSpool> {
        self.spool.as_ref()
    }

    fn prepare(
        &self,
        mut source: SourceReader<'_>,
        request: PartRequest,
        max_bytes: u64,
        operation: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        let (job, ordinal, expected) = match request {
            PartRequest::Describe { ordinal, previous } => {
                assert_eq!(previous, None);
                (source.job(), ordinal, None)
            }
            PartRequest::Regenerate { part, expected } => (part.job, part.ordinal, Some(expected)),
        };
        assert_eq!(job, source.job());
        assert_eq!(ordinal, 0);
        assert!(max_bytes >= 4);
        let source_len = source.byte_len();
        assert!(!operation.is_cancelled());
        let preparation = {
            let mut script = self.script.lock().unwrap();
            script.get_mut(&job).and_then(|steps| {
                if matches!(
                    steps.front(),
                    Some(
                        Step::StallPreparation
                            | Step::CheckSourceCancellation
                            | Step::StallPayload(_)
                    )
                ) {
                    steps.pop_front()
                } else {
                    None
                }
            })
        };
        let stall = match preparation {
            Some(Step::StallPreparation) => {
                operation.wait_cancelled();
                self.events.send(Event::Cancelled(job)).unwrap();
                return Err(PayloadError::Deadline);
            }
            Some(Step::CheckSourceCancellation) => {
                self.events.send(Event::Preparing(job)).unwrap();
                operation.wait_cancelled();
                assert!(Instant::now() < operation.deadline());
                assert_eq!(
                    source.read(&mut [0]).unwrap_err().kind(),
                    io::ErrorKind::TimedOut
                );
                assert_eq!(source.rewind().unwrap_err().kind(), io::ErrorKind::TimedOut);
                self.events.send(Event::Cancelled(job)).unwrap();
                return Err(PayloadError::Deadline);
            }
            Some(Step::StallPayload(gate)) => Some((self.events.clone(), job, gate)),
            _ => None,
        };
        let mut bytes = [0; 4];
        source.read_exact(&mut bytes).unwrap();
        let span = SourceSpan {
            start: 0,
            end: source_len,
        };
        assert!(expected.is_none_or(|part| part.source == span && part.last));
        Ok(PreparedPart {
            source: span,
            last: true,
            payload: SyntheticPayload {
                bytes: Cursor::new(bytes),
                stall,
            },
        })
    }

    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Self::Payload>>,
        operation: &Operation,
    ) -> SendOutcome {
        assert_eq!(operation.deadline(), dispatch.deadline());
        let part = dispatch.part();
        let step = self
            .script
            .lock()
            .unwrap()
            .get_mut(&part.job)
            .and_then(VecDeque::pop_front);
        if let Some(Step::BeforeExternalIo(gate)) = &step {
            self.events.send(Event::BeforeExternalIo(part.job)).unwrap();
            gate.recv_timeout(WATCHDOG).unwrap();
            if operation.is_cancelled() {
                return SendOutcome::NotStarted;
            }
        }
        self.events
            .send(Event::Send(part, dispatch.route()))
            .unwrap();
        match step {
            Some(Step::Block(gate)) => {
                while !operation.is_cancelled() {
                    match gate.recv_timeout(Duration::from_millis(5)) {
                        Ok(()) => break,
                        Err(mpsc::RecvTimeoutError::Disconnected) => return SendOutcome::Transient,
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                    }
                }
                if operation.is_cancelled() {
                    return SendOutcome::Ambiguous;
                }
            }
            Some(Step::ReturnLate(gate)) => {
                // Model an adapter that acknowledges cancellation before its
                // I/O has fully unwound, then returns an out-of-date receipt.
                operation.wait_cancelled();
                self.events.send(Event::Cancelled(part.job)).unwrap();
                let _ = gate.recv_timeout(WATCHDOG);
                return accepted();
            }
            Some(Step::Outcome(outcome)) => return outcome,
            Some(
                Step::StallPreparation
                | Step::CheckSourceCancellation
                | Step::StallPayload(_)
                | Step::LateNotice,
            ) => {
                panic!("unexpected send")
            }
            Some(Step::BeforeExternalIo(_)) | None => {}
        }
        let mut bytes = [0; 4];
        dispatch.read_exact(&mut bytes).unwrap();
        assert!(matches!(&bytes, b"full" | b"prev" | b"clip"));
        accepted()
    }

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> NoticeOutcome {
        self.events.send(Event::Notice(notice)).unwrap();
        if let NoticeKind::Job { job, .. } = notice.kind {
            let stall = {
                let mut script = self.script.lock().unwrap();
                script.get_mut(&job).is_some_and(|steps| {
                    if matches!(steps.front(), Some(Step::LateNotice)) {
                        steps.pop_front();
                        true
                    } else {
                        false
                    }
                })
            };
            if stall {
                operation.wait_cancelled();
                assert!(Instant::now() < operation.deadline());
                return NoticeOutcome::Retry;
            }
        }
        NoticeOutcome::Delivered
    }
}

fn accepted() -> SendOutcome {
    SendOutcome::Accepted(Receipt::new("synthetic receipt".into()).unwrap())
}

fn settings(fixture: &Fixture, routes: &str, timeout: u32) -> Settings {
    Settings::parse(
        &fixture
            .settings_text(routes)
            .replace("pending_jobs = 512", "pending_jobs = 4")
            .replace("retry_max_seconds = 900", "retry_max_seconds = 6")
            .replace(
                "attempt_timeout_seconds = 120",
                &format!("attempt_timeout_seconds = {timeout}"),
            ),
    )
    .unwrap()
}

fn original(store: &mut MediaStorage, now: i64) -> (EventPart, MediaId) {
    let part = store.start_incident(now).unwrap();
    let media = publish_original(store, part, &[]);
    store
        .storage
        .db
        .execute(
            "UPDATE media SET closed_ms = ? WHERE id = ?",
            (now, media.0),
        )
        .unwrap();
    (part, media)
}

fn preview(store: &mut MediaStorage, part: EventPart, now: i64) -> MediaId {
    let media = store.begin_preview(part.incident).unwrap();
    store
        .grow(media, 4, 0)
        .unwrap()
        .source
        .write_all(b"prev")
        .unwrap();
    store.publish(media, now, &[]).unwrap();
    media
}

pub(super) struct Harness {
    store: Arc<Mutex<MediaStorage>>,
    scheduler: DeliveryLoop<Synthetic>,
    events: Receiver<Event>,
    clock: Arc<AtomicI64>,
}

impl Harness {
    fn new(store: MediaStorage, now: i64, script: HashMap<MediaJobId, VecDeque<Step>>) -> Self {
        Self::with_store(Arc::new(Mutex::new(store)), now, script)
    }

    fn with_verification(
        store: MediaStorage,
        now: i64,
        script: HashMap<MediaJobId, VecDeque<Step>>,
        verified: Option<RouteId>,
    ) -> Self {
        Self::build(Arc::new(Mutex::new(store)), now, script, verified, None)
    }

    pub(super) fn with_store(
        store: Arc<Mutex<MediaStorage>>,
        now: i64,
        script: HashMap<MediaJobId, VecDeque<Step>>,
    ) -> Self {
        Self::build(store, now, script, None, None)
    }

    pub(super) fn with_workspace(
        store: Arc<Mutex<MediaStorage>>,
        now: i64,
        verified: RouteId,
        before_workspace: impl Fn() + Send + Sync + 'static,
    ) -> Self {
        let spool = store.lock().unwrap().transfer_spool();
        let mut harness = Self::build(store, now, HashMap::new(), Some(verified), Some(spool));
        harness.scheduler.set_checkpoint_hook(move |checkpoint| {
            if checkpoint == Checkpoint::BeforeWorkspace {
                before_workspace();
            }
        });
        harness
    }

    fn build(
        store: Arc<Mutex<MediaStorage>>,
        now: i64,
        script: HashMap<MediaJobId, VecDeque<Step>>,
        verified: Option<RouteId>,
        spool: Option<TransferSpool>,
    ) -> Self {
        let (events, receiver) = mpsc::channel();
        let clock = Arc::new(AtomicI64::new(now));
        let worker_clock = Arc::clone(&clock);
        let scheduler = DeliveryLoop::with_clock(
            Arc::clone(&store),
            Synthetic {
                events,
                script: Mutex::new(script),
                verified,
                spool,
            },
            move || Ok(worker_clock.load(Ordering::SeqCst)),
        )
        .unwrap();
        Self {
            store,
            scheduler,
            events: receiver,
            clock,
        }
    }

    fn advance(&self, now: i64) {
        self.clock.store(now, Ordering::SeqCst);
        self.scheduler.handle().wake();
    }

    pub(super) fn drive(&mut self, mut done: impl FnMut(&MediaStorage) -> bool) {
        let limit = Instant::now() + WATCHDOG;
        loop {
            self.scheduler.tick().unwrap();
            if done(&self.store.lock().unwrap()) {
                return;
            }
            assert!(
                Instant::now() < limit,
                "delivery did not reach expected state"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub(super) fn next_send(&self) -> (TransferPartId, RouteId) {
        loop {
            match self.events.recv_timeout(WATCHDOG).unwrap() {
                Event::Send(part, route) => return (part, route),
                Event::Notice(_) => {}
                event => panic!("unexpected event {event:?}"),
            }
        }
    }
}

#[test]
fn startup_classifies_previews_before_scheduler_publication_retries() {
    use super::FileCandidate;
    use std::{fs, os::unix::fs::MetadataExt};
    type Gate = (u64, Sender<()>, Receiver<()>);
    static GATE: Mutex<Option<Gate>> = Mutex::new(None);

    let fixture = Fixture::new();
    let settings = validated_settings(&fixture, "delivery_routes = [2001]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let recoverable_event = store.start_incident(now).unwrap();
    let (held_event, archive) = original(&mut store, now);
    let archive_job = job_for(&store, archive, ROUTE);
    let mut accept = |part: EventPart| {
        let media = store.begin_preview(part.incident).unwrap();
        store
            .grow(media, 4, 0)
            .unwrap()
            .source
            .write_all(b"prev")
            .unwrap();
        store.prepare_publication(media, now, &[]).unwrap();
        let name = store.source_path(&store.get(media, "publishing").unwrap());
        (
            media,
            settings
                .storage()
                .spool_path
                .join(name.file_name().unwrap()),
        )
    };
    let (recoverable, path) = accept(recoverable_event);
    let (broken, missing) = accept(held_event);
    let hidden = path.with_extension("hidden");
    fs::rename(&path, &hidden).unwrap();
    fs::remove_file(missing).unwrap();
    let recoverable_job = job_for(&store, recoverable, ROUTE);
    let broken_job = job_for(&store, broken, ROUTE);

    let ready_event = store.start_incident(now).unwrap();
    let ready = preview(&mut store, ready_event, now);
    let ready_job = job_for(&store, ready, ROUTE);
    store
        .storage
        .db
        .execute(
            "UPDATE media_jobs SET retry_at_ms = ? WHERE id = ?",
            (now + 1_000, archive_job.0),
        )
        .unwrap();
    drop(store);

    let mut startup = MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
        .unwrap()
        .startup_replay();
    while startup.progress() == StartupProgress::Pending {
        startup.advance(|| false, |_, _| unreachable!()).unwrap();
    }
    let store = startup.delivery_storage().unwrap();
    assert_eq!(store.lock().unwrap().recovery_failures().len(), 2);

    fs::rename(hidden, &path).unwrap();
    let (entered, wait) = mpsc::channel();
    let (release, stalled) = mpsc::channel();
    *GATE.lock().unwrap() = Some((fs::metadata(path).unwrap().ino(), entered, stalled));
    store.lock().unwrap().observe_identity = |file, metadata| {
        let gate = {
            let mut gate = GATE.lock().unwrap();
            gate.as_ref()
                .is_some_and(|(ino, ..)| *ino == metadata.ino())
                .then(|| gate.take().unwrap())
        };
        if let Some((_, entered, stalled)) = gate {
            entered.send(()).unwrap();
            stalled.recv_timeout(WATCHDOG).unwrap();
        }
        super::observe_identity(file, metadata)
    };

    let mut harness = Harness::with_store(Arc::clone(&store), now, HashMap::new());
    harness.drive(|store| store.delivery_status(ready_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, ready_job);
    {
        let mut store = store.lock().unwrap();
        assert!(
            store
                .prepare_maintenance_file(FileCandidate::Publication(recoverable), now)
                .is_none()
        );
        assert!(
            store
                .automatic_jobs_after_at(archive, None, now + 1_000)
                .unwrap()
                .is_empty()
        );
    }
    assert!(matches!(wait.try_recv(), Err(mpsc::TryRecvError::Empty)));

    let mut classified = Vec::new();
    while startup.progress() != StartupProgress::Complete {
        startup
            .advance(
                || false,
                |incident, media| {
                    classified.push((incident, media));
                    if media == Some(recoverable) {
                        PreviewRecovery::Recoverable
                    } else {
                        PreviewRecovery::Unrecoverable
                    }
                },
            )
            .unwrap();
    }
    assert_eq!(startup.progress(), StartupProgress::Complete);
    assert_eq!(
        classified,
        [
            (recoverable_event.incident, Some(recoverable)),
            (held_event.incident, Some(broken))
        ]
    );
    {
        let store = store.lock().unwrap();
        assert_eq!(
            store.delivery_status(broken_job).unwrap().failure,
            Some(DeliveryFailure::Missing)
        );
        assert_eq!(
            store
                .automatic_jobs_after_at(archive, None, now + 1_000)
                .unwrap(),
            [(archive_job, ROUTE)]
        );
    }

    let mut retry_started = false;
    harness.drive(|_| {
        retry_started |= wait.try_recv().is_ok();
        retry_started
    });
    harness.advance(now + 1_000);
    harness.drive(|store| store.delivery_status(archive_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, archive_job);
    assert!(store.lock().unwrap().file_operation_active(recoverable));
    release.send(()).unwrap();
    harness.drive(|store| store.delivery_status(recoverable_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, recoverable_job);
}

#[test]
fn startup_writer_fence_allows_delivery_and_survives_cancellation() {
    use super::{Maintenance, RecordingLimits, RecordingStart, observe_identity};
    use crate::storage::StorageError;
    use std::{fs, os::unix::fs::MetadataExt, path::Path, sync::atomic::AtomicBool};

    type Gate = (u64, Sender<()>, Receiver<()>);
    static GATE: Mutex<Option<Gate>> = Mutex::new(None);

    fn stall(inode: u64) {
        let gate = {
            let mut gate = GATE.lock().unwrap();
            gate.as_ref()
                .is_some_and(|(ino, ..)| *ino == inode)
                .then(|| gate.take().unwrap())
        };
        if let Some((_, entered, stalled)) = gate {
            entered.send(()).unwrap();
            stalled.recv_timeout(WATCHDOG).unwrap();
        }
    }

    for (cancel, retiring) in [(false, false), (true, false), (true, true)] {
        let fixture = Fixture::new();
        let settings = validated_settings(&fixture, "delivery_routes = [2001]");
        let now = wall_time_ms().unwrap();
        let mut store = MediaStorage::open(&settings).unwrap();
        let ready_event = store.start_incident(now).unwrap();
        let ready = preview(&mut store, ready_event, now);
        let ready_job = job_for(&store, ready, ROUTE);
        let store = Mutex::new(store);
        let producer = MediaProducer::new(&store);
        let start = || {
            producer
                .reserve_handoff(
                    RecordingStart::Incident {
                        triggered_at_ms: now,
                    },
                    RecordingLimits {
                        source: 32,
                        output: 32,
                        journal_fragments: 512,
                        journal_terminal: 256,
                    },
                    now,
                )
                .unwrap()
                .media
        };
        let interrupted = start();
        let uninitialized = start();
        let mut writer = producer.open_handoff_writer(interrupted).unwrap();
        let (source, _, journal) = writer.files();
        source.write_all(b"kept source").unwrap();
        source.sync_all().unwrap();
        journal.write_all(b"bad journal\n").unwrap();
        journal.sync_all().unwrap();
        writer.commit_prefixes().unwrap();
        drop(writer);
        let source = {
            let store = store.lock().unwrap();
            let media = store.get(interrupted, "writing").unwrap();
            settings
                .storage()
                .archive_path
                .join(store.source_path(&media).file_name().unwrap())
        };
        drop(store);

        let prepare =
            || MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap());
        let mut startup = prepare().unwrap().startup_replay();
        while startup.progress() == StartupProgress::Pending {
            startup.advance(|| false, |_, _| unreachable!()).unwrap();
        }
        let storage = startup.delivery_storage().unwrap();
        let (entered, wait) = mpsc::channel();
        let (release, stalled) = mpsc::channel();
        *GATE.lock().unwrap() = Some((fs::metadata(&source).unwrap().ino(), entered, stalled));
        let output = {
            let mut store = storage.lock().unwrap();
            if retiring {
                store.unlink = |path: &Path| {
                    let inode = fs::metadata(path)?.ino();
                    fs::remove_file(path)?;
                    stall(inode);
                    Ok(())
                };
            } else {
                store.observe_identity = |file, metadata| {
                    stall(metadata.ino());
                    observe_identity(file, metadata)
                };
            }
            settings
                .storage()
                .archive_path
                .join(store.output_path(interrupted).file_name().unwrap())
        };

        let cancelled = Arc::new(AtomicBool::new(false));
        let signal = Arc::clone(&cancelled);
        let replay = thread::spawn(move || {
            loop {
                let progress = startup
                    .advance(
                        || signal.load(Ordering::Acquire),
                        |_, _| PreviewRecovery::Recoverable,
                    )
                    .unwrap();
                if matches!(
                    progress,
                    StartupProgress::Complete | StartupProgress::Cancelled
                ) {
                    return startup;
                }
                assert_eq!(progress, StartupProgress::DeliveryReady);
            }
        });
        wait.recv_timeout(WATCHDOG).unwrap();
        let mut harness = Harness::with_store(Arc::clone(&storage), now, HashMap::new());
        harness.drive(|store| store.delivery_status(ready_job).unwrap().confirmed);
        let (part, route) = harness.next_send();
        assert_eq!((part.job, route), (ready_job, ROUTE));
        {
            let mut store = storage
                .try_lock()
                .expect("writer I/O runs outside the store lock");
            assert!(store.file_operation_active(interrupted));
            assert!(store.get(uninitialized, "writing").is_ok());
            assert!(
                store
                    .delivery_maintenance(Maintenance::Writers, now)
                    .unwrap()
                    .1
                    .is_empty()
            );
            assert!(store.delivery_receipt(part).unwrap().is_some());
        }
        cancelled.store(cancel, Ordering::Release);
        assert!(!replay.is_finished());
        assert_eq!(prepare().err(), Some(MediaError::State(StorageError::Busy)));
        release.send(()).unwrap();
        let startup = replay.join().unwrap();
        assert_eq!(
            startup.progress(),
            if cancel {
                StartupProgress::Cancelled
            } else {
                StartupProgress::Complete
            }
        );
        {
            let store = storage.lock().unwrap();
            assert_eq!(store.writer_retries_enabled(), !cancel);
            assert_eq!(
                store.get(interrupted, "writing").is_ok(),
                cancel && !retiring
            );
            assert_eq!(store.get(uninitialized, "writing").is_ok(), cancel);
        }
        assert_eq!(source.exists(), cancel && !retiring);
        if retiring {
            let unrelated = {
                let mut store = storage.lock().unwrap();
                assert!(store.get(interrupted, "deleting").is_ok());
                assert!(
                    store
                        .prepare_maintenance_file(
                            super::FileCandidate::Retirement(interrupted, false),
                            now
                        )
                        .is_none()
                );
                let unrelated = store.begin_spool(None).unwrap();
                store.select_retirement(unrelated, now).unwrap();
                unrelated
            };
            harness.drive(|store| store.get(unrelated, "deleting").is_err());
            assert!(storage.lock().unwrap().get(interrupted, "deleting").is_ok());
            assert!(output.exists());
        }
        drop(harness);
        drop(storage);
        drop(startup);

        let mut startup = prepare().unwrap().startup_replay();
        while startup.progress() != StartupProgress::Complete {
            startup
                .advance(|| false, |_, _| PreviewRecovery::Recoverable)
                .unwrap();
        }
        let storage = startup.delivery_storage().unwrap();
        let store = storage.lock().unwrap();
        assert!(store.writers_after(None).unwrap().is_empty());
        assert!(store.get(interrupted, "deleting").is_err());
        assert!(!output.exists());
        assert!(store.delivery_receipt(part).unwrap().is_some());
        assert!(!source.exists());
    }
}

#[test]
fn writer_maintenance_leaves_a_live_handoff_reservation_openable() {
    use super::{Maintenance, RecordingLimits, RecordingStart};

    let fixture = Fixture::new();
    let settings = validated_settings(&fixture, "delivery_routes = [2001]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(now).unwrap();
    let previous = store.begin_archive(event).unwrap();
    drop(store);
    let mut startup = MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap())
        .unwrap()
        .startup_replay();
    while startup.progress() != StartupProgress::Complete {
        startup
            .advance(|| false, |_, _| PreviewRecovery::Recoverable)
            .unwrap();
    }

    let storage = startup.delivery_storage().unwrap();
    let producer = MediaProducer::new(&storage);
    let reservation = producer
        .reserve_handoff(
            RecordingStart::Incident {
                triggered_at_ms: now,
            },
            RecordingLimits {
                source: 32,
                output: 32,
                journal_fragments: 512,
                journal_terminal: 256,
            },
            now,
        )
        .unwrap();
    assert!(reservation.media > previous);
    // Pause after reservation and drive the same select/run path as the scheduler.
    let (more, files) = storage
        .lock()
        .unwrap()
        .delivery_maintenance(Maintenance::Writers, now)
        .unwrap();
    assert!(!more);
    assert!(files.is_empty());
    producer
        .run_maintenance_files(files, now, &|| Ok(now), || false)
        .unwrap();
    // A stale candidate also has to pass the owner's cutoff at selection.
    producer
        .run_maintenance_files(
            vec![super::FileCandidate::Writer(reservation.media)],
            now,
            &|| Ok(now),
            || false,
        )
        .unwrap();
    let mut grant = producer.open_handoff_writer(reservation.media).unwrap();
    let (source, _, _) = grant.files();
    source.write_all(b"same grant").unwrap();
    source.sync_all().unwrap();
    assert_eq!(
        storage
            .lock()
            .unwrap()
            .recording_state(reservation.media)
            .unwrap()
            .unwrap()
            .allocation,
        reservation,
    );
}

#[test]
fn startup_dispatch_reclaims_a_full_spool_while_preview_reconciliation_waits() {
    const SPOOL: u64 = 8_000_000;
    let fixture = Fixture::new();
    let routes = "delivery_routes = [2001, 2002]";
    let validated = validated_settings(&fixture, routes);
    let config = |routes| {
        Settings::parse(
            &fixture
                .settings_text(routes)
                .replace(
                    "/run/surveillance/scratch",
                    validated.storage().scratch_path.to_str().unwrap(),
                )
                .replace("spool_bytes = 134217728", "spool_bytes = 8000000")
                .replace("video_max_bytes = 45000000", "video_max_bytes = 256000"),
        )
        .unwrap()
    };
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&config(routes)).unwrap();
    store.storage.commit_intent(DesiredState::Armed).unwrap();
    let (held_event, held_archive) = original(&mut store, now);
    let held_job = job_for(&store, held_archive, ROUTE);
    let pending = store.begin_preview(held_event.incident).unwrap();
    let unused_spool = store.begin_spool(None).unwrap();

    let ready_event = store.start_incident(now).unwrap();
    let ready = store.begin_preview(ready_event.incident).unwrap();
    let mut writer = store.grow(ready, SPOOL, 0).unwrap().source;
    let mut contents = vec![0; SPOOL as usize];
    contents[..4].copy_from_slice(b"prev");
    writer.write_all(&contents).unwrap();
    drop(writer);
    store.publish(ready, now, &[]).unwrap();
    let ready_job = job_for(&store, ready, ROUTE);
    let revoked = job_for(&store, ready, OTHER);
    drop(store);

    let settings = config("delivery_routes = [2001]");
    let prepare = || MediaStorage::prepare(&settings, StoragePreflight::check(&settings).unwrap());
    let mut startup = prepare().unwrap().startup_replay();
    assert_eq!(startup.intent(), DesiredState::Armed);
    while startup.progress() == StartupProgress::Pending {
        assert!(startup.delivery_storage().is_none());
        startup
            .advance(
                || false,
                |_, _| panic!("producer work ran before dispatch readiness"),
            )
            .unwrap();
    }
    assert_eq!(startup.progress(), StartupProgress::DeliveryReady);
    let store = startup.delivery_storage().unwrap();
    assert_eq!(
        MediaProducer::new(&store).grow(unused_spool, 1, 0).err(),
        Some(MediaError::Pressure)
    );
    {
        let store = store.lock().unwrap();
        assert_eq!(
            store.delivery_status(revoked).unwrap().failure,
            Some(DeliveryFailure::Revoked)
        );
        assert!(
            store
                .automatic_jobs_after(held_archive, None)
                .unwrap()
                .is_empty()
        );
    }
    let (classifying, classified) = mpsc::channel();
    let (finish, wait) = mpsc::channel();
    let startup_turn = thread::spawn(move || {
        let progress = startup
            .advance(
                || false,
                |incident, media| {
                    assert_eq!((incident, media), (held_event.incident, Some(pending)));
                    classifying.send(()).unwrap();
                    wait.recv_timeout(WATCHDOG).unwrap();
                    PreviewRecovery::Recoverable
                },
            )
            .unwrap();
        assert_eq!(progress, StartupProgress::DeliveryReady);
        startup
    });
    classified.recv_timeout(WATCHDOG).unwrap();

    let (accept, in_flight) = mpsc::channel();
    let mut harness = Harness::with_store(
        Arc::clone(&store),
        now,
        HashMap::from([(ready_job, [Step::Block(in_flight)].into())]),
    );
    harness.scheduler.tick().unwrap();
    let (part, route) = harness.next_send();
    assert_eq!((part.job, route), (ready_job, ROUTE));
    assert!(store.lock().unwrap().is_leased(ready));
    let ready_path = {
        let store = store.lock().unwrap();
        store.ready_path(&store.get(ready, "ready").unwrap())
    };
    assert!(ready_path.is_file());
    accept.send(()).unwrap();
    harness.drive(|store| {
        store.delivery_receipt(part).unwrap().is_some()
            && !store.is_leased(ready)
            && store.get(ready, "ready").is_err()
    });
    assert!(!ready_path.exists());
    assert_eq!(
        MediaProducer::new(&store)
            .grow(unused_spool, 1, 0)
            .unwrap()
            .source
            .limit(),
        1
    );
    assert!(!startup_turn.is_finished());
    finish.send(()).unwrap();
    let mut startup = startup_turn.join().unwrap();
    while startup.progress() != StartupProgress::Complete {
        startup
            .advance(|| false, |_, _| panic!("producer pass already settled"))
            .unwrap();
    }
    drop(harness);
    drop(store);
    drop(startup);

    let mut restarted = prepare().unwrap().startup_replay();
    while restarted.progress() != StartupProgress::Complete {
        restarted
            .advance(
                || false,
                |_, media| {
                    assert_eq!(media, Some(pending));
                    PreviewRecovery::Recoverable
                },
            )
            .unwrap();
    }
    let store = restarted.delivery_storage().unwrap();
    let mut harness = Harness::with_store(store, now, HashMap::new());
    {
        let store = harness.store.lock().unwrap();
        assert_eq!(job_for(&store, held_archive, ROUTE), held_job);
        assert!(
            store
                .automatic_jobs_after(held_archive, None)
                .unwrap()
                .is_empty()
        );
        assert!(store.delivery_receipt(part).unwrap().is_some());
        assert_eq!(
            store
                .storage
                .db
                .query_row(
                    "SELECT count(*) FROM delivery_attempts WHERE job = ?",
                    [ready_job.0],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
            1,
        );
    }
    harness.scheduler.tick().unwrap();
    assert!(
        !harness
            .events
            .try_iter()
            .any(|event| matches!(event, Event::Send(..)))
    );
}

#[test]
fn scheduler_reserves_preview_admission_drains_overflow_and_keeps_recording() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001, 2002]", 20);
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = wall_time_ms().unwrap();
    let (old, old_media) = original(&mut store, now);
    store.fail_preview(old.incident).unwrap();
    let blocked = job_for(&store, old_media, ROUTE);
    let mut backlog = Vec::new();
    for _ in 0..5 {
        let (part, media) = original(&mut store, now);
        store.fail_preview(part.incident).unwrap();
        backlog.extend([job_for(&store, media, ROUTE), job_for(&store, media, OTHER)]);
    }
    let (release_archive, archive_gate) = mpsc::channel();
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(blocked, [Step::Block(archive_gate)].into())]),
    );
    harness.scheduler.tick().unwrap();
    assert_eq!(harness.next_send().0.job, blocked);

    let (original_a, original_b, preview_a, preview_b) = {
        let mut store = harness.store.lock().unwrap();
        let attempts: usize = store
            .storage
            .db
            .query_row("SELECT count(*) FROM delivery_attempts", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(attempts, 1);
        let admitted = store
            .select_delivery(false, 1, 32, now, &mut None, |_| true)
            .unwrap();
        assert_eq!(admitted.len(), 2);
        assert_eq!(admitted[0], job_for(&store, old_media, OTHER));
        assert_eq!(admitted[1], backlog[0]);
        assert!(!admitted.contains(&backlog[1]));
        assert!(
            backlog
                .iter()
                .all(|job| !store.delivery_status(*job).unwrap().confirmed)
        );

        // Local publication and the original's durable hold both survive the
        // blocked archive transport and the overflow of the runnable bound.
        let (part, media) = original(&mut store, now);
        assert!(store.automatic_jobs_after(media, None).unwrap().is_empty());
        let preview = preview(&mut store, part, now);
        assert_eq!(
            store
                .select_delivery(true, 0, 32, now, &mut None, |_| true)
                .unwrap(),
            [job_for(&store, preview, ROUTE)]
        );
        (
            job_for(&store, media, ROUTE),
            job_for(&store, media, OTHER),
            job_for(&store, preview, ROUTE),
            job_for(&store, preview, OTHER),
        )
    };
    harness.drive(|store| store.delivery_status(preview_b).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, preview_a);
    assert_eq!(harness.next_send().0.job, preview_b);
    assert!(
        !harness
            .store
            .lock()
            .unwrap()
            .delivery_status(original_a)
            .unwrap()
            .confirmed
    );

    release_archive.send(()).unwrap();
    backlog.extend([original_a, original_b]);
    harness.drive(|store| {
        backlog
            .iter()
            .all(|job| store.delivery_status(*job).unwrap().confirmed)
    });
    assert!(
        harness
            .store
            .lock()
            .unwrap()
            .delivery_status(blocked)
            .unwrap()
            .confirmed
    );
}

#[test]
fn scheduler_cancels_stalled_send_and_holds_lease_until_late_result_stops() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 1);
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = wall_time_ms().unwrap();
    let (part, _) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let job = job_for(&store, media, ROUTE);
    let (other, _) = original(&mut store, now);
    let other_media = preview(&mut store, other, now);
    let next = job_for(&store, other_media, ROUTE);

    let (release, gate) = mpsc::channel();
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(job, [Step::ReturnLate(gate)].into())]),
    );
    harness.scheduler.tick().unwrap();
    let (part, _) = harness.next_send();
    assert_eq!(part.job, job);
    assert!(
        matches!(harness.events.recv_timeout(WATCHDOG).unwrap(), Event::Cancelled(id) if id == job)
    );
    harness.scheduler.tick().unwrap();
    {
        let mut store = harness.store.lock().unwrap();
        assert!(store.begin_delivery(job, now).is_err());
        assert_eq!(store.leases[&job].1.strong_count(), 1);
        assert!(!store.delivery_status(next).unwrap().confirmed);
    }
    assert!(harness.events.try_recv().is_err());

    release.send(()).unwrap();
    harness.drive(|store| store.delivery_status(next).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, next);
    let mut store = harness.store.lock().unwrap();
    let status = store.delivery_status(job).unwrap();
    assert!(status.possible_duplicate);
    assert_eq!(status.retry_at_ms, Some(now + 5000));
    assert!(store.delivery_receipt(part).unwrap().is_none());
    assert_eq!(
        store
            .leases
            .get(&job)
            .map_or(0, |(_, lease)| lease.strong_count()),
        0
    );
    assert!(!store.reclaim_preview(media).unwrap());
}

#[test]
fn scheduler_respects_capped_backoff_and_typed_rate_delay() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 20);
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = wall_time_ms().unwrap();
    let (part, _) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(
            job,
            [
                Step::Outcome(SendOutcome::Transient),
                Step::Outcome(SendOutcome::Transient),
                Step::Outcome(SendOutcome::RateLimited(Duration::from_secs(17))),
            ]
            .into(),
        )]),
    );
    let mut part_id = None;
    for retry in [now + 5_000, now + 11_000, now + 28_000] {
        harness.drive(|store| store.delivery_status(job).unwrap().retry_at_ms == Some(retry));
        let part = harness.next_send().0;
        assert_eq!(part.job, job);
        assert_eq!(*part_id.get_or_insert(part), part);
        harness.advance(retry - 1);
        harness.scheduler.tick().unwrap();
        assert!(harness.events.try_recv().is_err());
        harness.advance(retry);
    }
    harness.drive(|store| store.delivery_status(job).unwrap().confirmed);
    assert_eq!(harness.next_send().0, part_id.unwrap());
}

#[test]
fn scheduler_expires_held_and_delayed_jobs_with_both_slots_occupied_and_delivers_notices() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 20);
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = wall_time_ms().unwrap();
    let (old, live_media) = original(&mut store, now);
    store.fail_preview(old.incident).unwrap();
    let live_archive = job_for(&store, live_media, ROUTE);

    let (part, _) = original(&mut store, now);
    let live_preview_media = preview(&mut store, part, now - RETENTION + 10);
    let live_preview = job_for(&store, live_preview_media, ROUTE);

    let (_, held_media) = original(&mut store, now - RETENTION + 10);
    let held = job_for(&store, held_media, ROUTE);
    let (deferred, deferred_media) = original(&mut store, now - RETENTION + 10);
    store.fail_preview(deferred.incident).unwrap();
    let delayed = job_for(&store, deferred_media, ROUTE);
    let prep = store.begin_delivery(delayed, now).unwrap();
    store.fail_delivery_preparation(&prep, now).unwrap();
    drop(prep);
    let (release_archive, archive_gate) = mpsc::channel();
    let (release_preview, preview_gate) = mpsc::channel();
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([
            (live_archive, [Step::Block(archive_gate)].into()),
            (live_preview, [Step::ReturnLate(preview_gate)].into()),
        ]),
    );
    harness.scheduler.tick().unwrap();
    let started = [harness.next_send().0.job, harness.next_send().0.job];
    assert!(started.contains(&live_archive) && started.contains(&live_preview));

    harness.advance(now + 10);
    harness.drive(|store| {
        [held, delayed, live_preview].into_iter().all(|job| {
            store.delivery_status(job).unwrap().failure == Some(DeliveryFailure::Retention)
        })
    });
    for job in [held, delayed] {
        let status = harness.store.lock().unwrap().delivery_status(job).unwrap();
        assert_eq!(status.failure, Some(DeliveryFailure::Retention));
        assert!(status.failure_notice_pending);
        assert_eq!(status.retry_at_ms, None);
    }
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Cancelled(job) if job == live_preview
    ));
    assert!(harness.events.try_recv().is_err());
    {
        let store = harness.store.lock().unwrap();
        let status = store.delivery_status(live_preview).unwrap();
        assert_eq!(status.failure, Some(DeliveryFailure::Retention));
        assert!(!status.possible_duplicate);
        assert!(store.get(live_preview_media, "ready").is_ok());
    }

    release_archive.send(()).unwrap();
    harness.drive(|store| {
        [held, delayed]
            .into_iter()
            .all(|job| !store.delivery_status(job).unwrap().failure_notice_pending)
    });
    let notices: Vec<_> = harness
        .events
        .try_iter()
        .filter_map(|event| match event {
            Event::Notice(DeliveryNotice {
                kind: NoticeKind::Job { job, failure, .. },
                ..
            }) => Some((job, failure)),
            _ => None,
        })
        .collect();
    for job in [held, delayed] {
        assert!(notices.contains(&(job, Some(DeliveryFailure::Retention))));
    }
    release_preview.send(()).unwrap();
    harness.drive(|store| store.get(live_preview_media, "ready").is_err());
    assert!(
        harness
            .store
            .lock()
            .unwrap()
            .delivery_receipt(TransferPartId {
                job: live_preview,
                ordinal: 0
            })
            .unwrap()
            .is_none()
    );
    harness.drive(|store| store.get(held_media, "ready").is_err());
    drop(harness);

    let reopened = MediaStorage::open(&settings).unwrap();
    assert_eq!(
        reopened.delivery_status(held).unwrap().failure,
        Some(DeliveryFailure::Retention)
    );
    assert!(
        !reopened
            .delivery_status(delayed)
            .unwrap()
            .failure_notice_pending
    );
    assert!(reopened.get(held_media, "ready").is_err());
}

#[test]
fn scheduler_reconciles_revocation_per_route_and_checks_authorized_status() {
    let fixture = Fixture::new();
    let mut store = fixture.open();
    let now = wall_time_ms().unwrap();
    let (part, original) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let revoked = job_for(&store, media, ROUTE);
    let revoked_original = job_for(&store, original, ROUTE);
    let allowed = job_for(&store, media, OTHER);
    let allowed_original = job_for(&store, original, OTHER);
    let (release, gate) = mpsc::channel();
    let Harness {
        store,
        scheduler,
        events,
        ..
    } = Harness::new(
        store,
        now,
        HashMap::from([(revoked, [Step::ReturnLate(gate)].into())]),
    );
    let original_settings = fixture.settings("delivery_routes = [2001, 2002]");
    let reduced_settings = fixture.settings("delivery_routes = [2002]");
    let handle = scheduler.handle();
    let run = thread::spawn(move || scheduler.run());
    assert!(
        matches!(events.recv_timeout(WATCHDOG).unwrap(), Event::Send(id, ROUTE) if id.job == revoked)
    );
    let origin = ControlOrigin {
        actor: Some(ActorId(1001)),
        route: Some(ROUTE),
    };
    {
        let mut store = store.lock().unwrap();
        store
            .replace_delivery_authorization(&reduced_settings)
            .unwrap();
        assert!(
            store
                .delivery_status_after(
                    ControlOrigin {
                        actor: None,
                        ..origin
                    },
                    None
                )
                .is_err()
        );
    }
    assert!(
        matches!(events.recv_timeout(WATCHDOG).unwrap(), Event::Cancelled(id) if id == revoked)
    );
    let limit = Instant::now() + WATCHDOG;
    while store
        .lock()
        .unwrap()
        .delivery_status(revoked_original)
        .unwrap()
        .failure
        .is_none()
    {
        assert!(Instant::now() < limit);
        thread::sleep(Duration::from_millis(1));
    }
    {
        let store = store.lock().unwrap();
        let status = store.delivery_status_after(origin, None).unwrap();
        assert!(status.iter().any(|&(job, route, state)| job == revoked
            && route == ROUTE
            && state.failure == Some(DeliveryFailure::Revoked)));
        assert_eq!(
            store.delivery_status(revoked_original).unwrap().failure,
            Some(DeliveryFailure::Revoked)
        );
        assert!(!store.delivery_status(allowed).unwrap().confirmed);
        assert!(
            store
                .automatic_jobs_after(original, None)
                .unwrap()
                .is_empty()
        );
    }
    release.send(()).unwrap();
    assert!(
        matches!(events.recv_timeout(WATCHDOG).unwrap(), Event::Send(id, OTHER) if id.job == allowed)
    );
    assert!(
        matches!(events.recv_timeout(WATCHDOG).unwrap(), Event::Send(id, OTHER) if id.job == allowed_original)
    );

    // Reauthorizing a destination permits its pending notices, but leaves its
    // old jobs terminal.
    store
        .lock()
        .unwrap()
        .replace_delivery_authorization(&original_settings)
        .unwrap();
    let mut notices = Vec::new();
    while notices.len() < 2 {
        match events.recv_timeout(WATCHDOG).unwrap() {
            Event::Notice(notice) => notices.push(notice),
            event => panic!("unexpected event {event:?}"),
        }
    }
    assert!(notices.iter().all(|notice| notice.route == ROUTE));
    assert!(notices.iter().any(|notice| notice.kind
        == NoticeKind::Job {
            job: revoked,
            failure: Some(DeliveryFailure::Revoked),
            possible_duplicate: true,
        }));
    // The transport event precedes the worker's durable settlement.
    let limit = Instant::now() + WATCHDOG;
    while store
        .lock()
        .unwrap()
        .delivery_status(revoked)
        .unwrap()
        .failure_notice_pending
    {
        assert!(Instant::now() < limit);
        thread::sleep(Duration::from_millis(1));
    }
    handle.stop();
    run.join().unwrap().unwrap();
    let store = store.lock().unwrap();
    let status = store.delivery_status(revoked).unwrap();
    assert_eq!(status.failure, Some(DeliveryFailure::Revoked));
    assert_eq!(status.retry_at_ms, None);
    assert!(!status.failure_notice_pending);
    assert!(!status.ambiguity_notice_pending);
    assert!(status.possible_duplicate);
}

#[test]
fn scheduler_persists_unbound_revocation_and_delivers_a_deferred_early_deletion_notice() {
    use crate::delivery::PreviewFailure;

    let fixture = Fixture::new();
    let mut store = fixture.open();
    let now = wall_time_ms().unwrap();
    let (part, original) = original(&mut store, now);
    let allowed_job = job_for(&store, original, OTHER);
    let reduced = fixture.settings("delivery_routes = [2002]");
    let origin = ControlOrigin {
        actor: Some(ActorId(1001)),
        route: Some(ROUTE),
    };

    store.replace_delivery_authorization(&reduced).unwrap();
    assert!(!store.reconcile_delivery(now).unwrap());
    assert_eq!(
        store
            .preview_failure_for(origin, part.incident, ROUTE)
            .unwrap(),
        Some(PreviewFailure::Revoked)
    );
    let preview = preview(&mut store, part, now);
    let allowed_preview = job_for(&store, preview, OTHER);
    let mut harness = Harness::new(store, now, HashMap::new());
    harness.drive(|store| store.delivery_status(allowed_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, allowed_preview);
    assert_eq!(harness.next_send().0.job, allowed_job);
    {
        let mut store = harness.store.lock().unwrap();
        // The separate retention track supplies this persisted deletion fact.
        // Leave the archive file in place in this scheduler fixture.
        store
            .storage
            .db
            .execute(
                "UPDATE media_jobs SET expiry = 'retired', notice_pending = 1 WHERE id = ?",
                [allowed_job.0],
            )
            .unwrap();
        let notice = store.select_notice(now, |_| true).unwrap().unwrap();
        assert_eq!(
            notice.kind,
            NoticeKind::Job {
                job: allowed_job,
                failure: Some(DeliveryFailure::Retired),
                possible_duplicate: false,
            }
        );
        store
            .finish_notice(notice, Some((now, Duration::from_secs(17))))
            .unwrap();
    }
    drop(harness);

    let reopened = MediaStorage::open(&reduced).unwrap();
    assert_eq!(
        reopened
            .preview_failure_for(origin, part.incident, ROUTE)
            .unwrap(),
        Some(PreviewFailure::Revoked)
    );
    assert!(
        reopened
            .delivery_status(allowed_job)
            .unwrap()
            .failure_notice_pending
    );
    let mut harness = Harness::new(reopened, now + 16_999, HashMap::new());
    harness.scheduler.tick().unwrap();
    assert!(harness.events.try_recv().is_err());
    harness.advance(now + 17_000);
    harness.drive(|store| {
        !store
            .delivery_status(allowed_job)
            .unwrap()
            .failure_notice_pending
    });
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Notice(DeliveryNotice {
            route: OTHER, kind: NoticeKind::Job { job, failure: Some(DeliveryFailure::Retired), .. },
        }) if job == allowed_job
    ));
    assert!(harness.store.lock().unwrap().get(original, "ready").is_ok());
}

#[test]
fn scheduler_charges_a_stalled_preparation_with_no_dispatch_marker() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 1);
    let mut store = MediaStorage::open(&settings).unwrap();
    let now = wall_time_ms().unwrap();
    let (part, original) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(job, [Step::StallPreparation].into())]),
    );
    harness.drive(|store| store.delivery_status(job).unwrap().retry_at_ms == Some(now + 5000));
    assert!(matches!(harness.events.try_recv().unwrap(), Event::Cancelled(id) if id == job));
    assert!(harness.events.try_recv().is_err());
    let store = harness.store.lock().unwrap();
    let (marker, outcome): (Option<i64>, String) = store
        .storage
        .db
        .query_row(
            "SELECT dispatched_ms, outcome FROM delivery_attempts WHERE job = ?",
            [job.0],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(marker, None);
    assert_eq!(outcome, "preparation_timed_out");
    assert!(!store.delivery_status(job).unwrap().possible_duplicate);
    assert!(
        store
            .automatic_jobs_after(original, None)
            .unwrap()
            .is_empty()
    );
}

fn gate_checkpoint(harness: &mut Harness, stage: Checkpoint) -> (Receiver<()>, Sender<()>) {
    let (arrived, wait) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let lock = Mutex::new(Some(gate));
    harness.scheduler.set_checkpoint_hook(move |checkpoint| {
        if checkpoint == stage
            && let Some(gate) = lock.lock().unwrap().take()
        {
            arrived.send(()).unwrap();
            let _ = gate.recv_timeout(WATCHDOG);
        }
    });
    (wait, release)
}

fn attempt_outcome(store: &MediaStorage, job: MediaJobId) -> Option<String> {
    store
        .storage
        .db
        .query_row(
            "SELECT outcome FROM delivery_attempts WHERE job = ? ORDER BY id DESC LIMIT 1",
            [job.0],
            |row| row.get(0),
        )
        .unwrap()
}

#[test]
fn scheduler_revocation_after_marker_skips_transport_without_duplicate_warning() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (part, _) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let job = job_for(&store, media, ROUTE);
    let other = job_for(&store, media, OTHER);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (wait, release) = gate_checkpoint(&mut harness, Checkpoint::AfterMarker);
    harness.scheduler.tick().unwrap();
    wait.recv_timeout(WATCHDOG).unwrap();

    {
        let mut store = harness.store.lock().unwrap();
        store
            .replace_delivery_authorization(&fixture.settings("delivery_routes = [2002]"))
            .unwrap();
        assert!(attempt_outcome(&store, job).is_none());
    }
    harness.scheduler.tick().unwrap();
    assert!(harness.events.try_recv().is_err());
    release.send(()).unwrap();
    harness.drive(|store| store.delivery_status(other).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, other);
    let store = harness.store.lock().unwrap();
    let status = store.delivery_status(job).unwrap();
    assert_eq!(status.failure, Some(DeliveryFailure::Revoked));
    assert!(!status.possible_duplicate);
    assert_eq!(
        attempt_outcome(&store, job).as_deref(),
        Some("dispatch_not_started")
    );
}

#[test]
fn scheduler_rechecks_age_after_waiting_for_dispatch_storage() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 20);
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let (part, _) = original(&mut store, now);
    let media = preview(&mut store, part, now - RETENTION + 10);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (wait, release) = gate_checkpoint(&mut harness, Checkpoint::BeforeDispatch);
    harness.scheduler.tick().unwrap();
    wait.recv_timeout(WATCHDOG).unwrap();

    {
        let _store = harness.store.lock().unwrap();
        release.send(()).unwrap();
        harness.advance(now + 10);
    }
    // Wait for the worker itself to reject dispatch, without running reconciliation.
    let limit = Instant::now() + WATCHDOG;
    loop {
        if let Some(outcome) = attempt_outcome(&harness.store.lock().unwrap(), job) {
            assert_eq!(outcome, "dispatch_denied");
            break;
        }
        assert!(Instant::now() < limit);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(harness.events.try_recv().is_err());
    let store = harness.store.lock().unwrap();
    assert_eq!(
        store.delivery_status(job).unwrap().failure,
        Some(DeliveryFailure::Retention)
    );
    assert!(!store.delivery_status(job).unwrap().possible_duplicate);
}

#[test]
fn scheduler_checks_media_age_at_external_io_with_or_without_reconciliation() {
    for reconcile in [false, true] {
        assert_expiry_before_external_io(reconcile);
    }
}

fn assert_expiry_before_external_io(reconcile: bool) {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 20);
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let part = store.start_incident(now).unwrap();
    let media = preview(&mut store, part, now - RETENTION + 10);
    let job = job_for(&store, media, ROUTE);
    let (release, gate) = mpsc::channel();
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(job, [Step::BeforeExternalIo(gate)].into())]),
    );
    harness.scheduler.tick().unwrap();
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::BeforeExternalIo(id) if id == job
    ));
    harness.advance(now + 10);
    if reconcile {
        harness.drive(|store| {
            store.delivery_status(job).unwrap().failure == Some(DeliveryFailure::Retention)
        });
        let store = harness.store.lock().unwrap();
        assert_eq!(
            store.delivery_status(job).unwrap().failure,
            Some(DeliveryFailure::Retention)
        );
        assert!(attempt_outcome(&store, job).is_none());
    }
    release.send(()).unwrap();
    // Let the transport report how far it got before cancellation.
    let limit = Instant::now() + WATCHDOG;
    loop {
        if let Some(outcome) = attempt_outcome(&harness.store.lock().unwrap(), job) {
            assert_eq!(outcome, "dispatch_not_started");
            break;
        }
        assert!(Instant::now() < limit);
        thread::sleep(Duration::from_millis(1));
    }
    assert!(
        harness
            .events
            .try_iter()
            .all(|event| matches!(event, Event::Notice(_)))
    );
    let store = harness.store.lock().unwrap();
    let status = store.delivery_status(job).unwrap();
    assert_eq!(status.failure, Some(DeliveryFailure::Retention));
    assert!(!status.possible_duplicate);
}

#[test]
fn scheduler_revocation_before_notice_start_keeps_the_notice_pending() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let part = store.start_incident(now).unwrap();
    store.fail_preview(part.incident).unwrap();
    let mut harness = Harness::new(store, now, HashMap::new());
    let (wait, release) = gate_checkpoint(&mut harness, Checkpoint::BeforeNotice);
    harness.scheduler.tick().unwrap();
    wait.recv_timeout(WATCHDOG).unwrap();
    harness
        .store
        .lock()
        .unwrap()
        .replace_delivery_authorization(&fixture.settings("delivery_routes = [2002]"))
        .unwrap();
    release.send(()).unwrap();
    harness.drive(|store| store.select_notice(now, |_| true).unwrap().is_none());
    assert!(
        matches!(harness.events.recv_timeout(WATCHDOG).unwrap(), Event::Notice(notice) if notice.route == OTHER)
    );
    assert!(harness.events.try_recv().is_err());
    let mut store = harness.store.lock().unwrap();
    store
        .replace_delivery_authorization(&fixture.settings("delivery_routes = [2001, 2002]"))
        .unwrap();
    assert_eq!(
        store.select_notice(now, |_| true).unwrap().unwrap().route,
        ROUTE
    );
}

#[test]
fn scheduler_waits_for_durable_notice_dispatch_before_sending() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store =
        MediaStorage::open(&settings(&fixture, "delivery_routes = [2001]", 10)).unwrap();
    let (_, media) = original(&mut store, now - RETENTION);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (seen, stages) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    harness.scheduler.set_checkpoint_hook(move |stage| {
        if matches!(stage, Checkpoint::BeforeNotice | Checkpoint::Busy) {
            seen.send(stage).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WATCHDOG);
        }
    });
    harness.scheduler.tick().unwrap();
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::BeforeNotice);
    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    release.send(()).unwrap();
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::Busy);
    assert!(harness.events.try_recv().is_err());
    assert!(
        harness
            .store
            .lock()
            .unwrap()
            .delivery_status(job)
            .unwrap()
            .failure_notice_pending
    );
    external.execute_batch("ROLLBACK").unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Notice(DeliveryNotice { route: ROUTE, .. })
    ));
    harness.drive(|store| !store.delivery_status(job).unwrap().failure_notice_pending);
}

#[test]
fn scheduler_recovers_an_unstarted_notice_after_busy_shutdown() {
    use std::{fs, os::unix::fs::OpenOptionsExt};

    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let settings = settings(&fixture, "delivery_routes = [2001]", 10);
    let mut store = MediaStorage::open(&settings).unwrap();
    let foreign = fixture.0.join("state/notice-retry.tmp");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&foreign)
        .unwrap()
        .write_all(b"foreign staging file")
        .unwrap();
    let (_, media) = original(&mut store, now - RETENTION);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (seen, stages) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    harness
        .scheduler
        .set_checkpoint_hook(move |stage| match stage {
            Checkpoint::AfterNoticeDispatch => {
                seen.send(stage).unwrap();
                gate.lock().unwrap().recv_timeout(WATCHDOG).unwrap();
            }
            Checkpoint::NoticeRetryBusy => seen.send(stage).unwrap(),
            _ => {}
        });
    harness.scheduler.tick().unwrap();
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::AfterNoticeDispatch);
    {
        let store = harness.store.lock().unwrap();
        assert!(store.delivery_status(job).unwrap().failure_notice_pending);
        assert!(store.select_notice(now, |_| true).unwrap().is_none());
    }

    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    harness.scheduler.handle().stop();
    release.send(()).unwrap();
    // Keep SQLite busy until shutdown returns, past the settlement grace.
    harness.scheduler.run().unwrap();
    assert!(
        stages
            .try_iter()
            .any(|stage| stage == Checkpoint::NoticeRetryBusy)
    );
    assert!(harness.events.try_recv().is_err());
    external.execute_batch("ROLLBACK").unwrap();
    drop(harness.store);

    let mut reopened = MediaStorage::open(&settings).unwrap();
    assert_eq!(fs::read(&foreign).unwrap(), b"foreign staging file");
    assert!(
        reopened
            .delivery_status(job)
            .unwrap()
            .failure_notice_pending
    );
    let notice = reopened
        .select_notice(now + 60_000, |_| true)
        .unwrap()
        .unwrap();
    assert_eq!(notice.route, ROUTE);
    assert_eq!(
        notice.kind,
        NoticeKind::Job {
            job,
            failure: Some(DeliveryFailure::Retention),
            possible_duplicate: false,
        }
    );
    assert!(reopened.finish_notice(notice, None).unwrap());
    drop(reopened);
    let reopened = MediaStorage::open(&settings).unwrap();
    assert!(
        reopened
            .select_notice(now + 60_000, |_| true)
            .unwrap()
            .is_none()
    );
}

#[test]
fn scheduler_keeps_a_notice_pending_when_revocation_cancels_the_send() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (_, media) = original(&mut store, now - RETENTION);
    let revoked = job_for(&store, media, ROUTE);
    let allowed = job_for(&store, media, OTHER);
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(revoked, [Step::LateNotice].into())]),
    );
    harness.scheduler.tick().unwrap();
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Notice(DeliveryNotice { route: ROUTE, .. })
    ));
    harness
        .store
        .lock()
        .unwrap()
        .replace_delivery_authorization(&fixture.settings("delivery_routes = [2002]"))
        .unwrap();
    harness.drive(|store| {
        !store
            .delivery_status(allowed)
            .unwrap()
            .failure_notice_pending
    });
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Notice(DeliveryNotice { route: OTHER, .. })
    ));
    harness
        .store
        .lock()
        .unwrap()
        .replace_delivery_authorization(&fixture.settings("delivery_routes = [2001, 2002]"))
        .unwrap();
    assert!(
        harness
            .store
            .lock()
            .unwrap()
            .delivery_status(revoked)
            .unwrap()
            .failure_notice_pending
    );
    harness.advance(now + 60_000);
    harness.drive(|store| {
        !store
            .delivery_status(revoked)
            .unwrap()
            .failure_notice_pending
    });
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Notice(DeliveryNotice { route: ROUTE, .. })
    ));
}

#[test]
fn scheduler_revocation_interrupts_source_reads_and_seeks_during_preparation() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (part, _) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let revoked = job_for(&store, media, ROUTE);
    let allowed = job_for(&store, media, OTHER);
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(revoked, [Step::CheckSourceCancellation].into())]),
    );
    harness.scheduler.tick().unwrap();
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Preparing(job) if job == revoked
    ));
    harness
        .store
        .lock()
        .unwrap()
        .replace_delivery_authorization(&fixture.settings("delivery_routes = [2002]"))
        .unwrap();
    assert!(matches!(
        harness.events.recv_timeout(WATCHDOG).unwrap(),
        Event::Cancelled(job) if job == revoked
    ));
    harness.drive(|store| store.delivery_status(allowed).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, allowed);
    let store = harness.store.lock().unwrap();
    assert_eq!(
        store.delivery_status(revoked).unwrap().failure,
        Some(DeliveryFailure::Revoked)
    );
    assert!(!store.delivery_status(revoked).unwrap().possible_duplicate);
}

#[test]
fn scheduler_retries_busy_manifest_and_dispatch_checkpoints_on_the_same_attempt() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 20);
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let (part, _) = original(&mut store, now);
    let media = preview(&mut store, part, now);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (seen, stages) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    harness.scheduler.set_checkpoint_hook(move |stage| {
        if matches!(
            stage,
            Checkpoint::BeforeManifest | Checkpoint::BeforeDispatch | Checkpoint::Busy
        ) {
            seen.send(stage).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WATCHDOG);
        }
    });
    harness.scheduler.tick().unwrap();
    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    for checkpoint in [Checkpoint::BeforeManifest, Checkpoint::BeforeDispatch] {
        assert!(stages.recv_timeout(WATCHDOG).unwrap() == checkpoint);
        external.execute_batch("BEGIN IMMEDIATE").unwrap();
        release.send(()).unwrap();
        assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::Busy);
        external.execute_batch("ROLLBACK").unwrap();
        release.send(()).unwrap();
    }
    harness.drive(|store| store.delivery_status(job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, job);
    let store = harness.store.lock().unwrap();
    let attempts: usize = store
        .storage
        .db
        .query_row(
            "SELECT count(*) FROM delivery_attempts WHERE job = ?",
            [job.0],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 1);
    assert_eq!(attempt_outcome(&store, job).as_deref(), Some("accepted"));
}

#[test]
fn scheduler_times_out_archive_source_verification_and_keeps_preview_and_recording_live() {
    use std::{fs, os::unix::fs::MetadataExt};
    type SourceGate = (u64, Sender<()>, Receiver<()>);
    static SOURCE_GATE: Mutex<Option<SourceGate>> = Mutex::new(None);

    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 1);
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open_with_identity(&settings, |file, metadata| {
        let gate = {
            let mut gate = SOURCE_GATE.lock().unwrap();
            if gate
                .as_ref()
                .is_some_and(|(ino, ..)| *ino == metadata.ino())
            {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, arrived, release)) = gate {
            arrived.send(()).unwrap();
            release.recv_timeout(WATCHDOG).unwrap();
        }
        super::observe_identity(file, metadata)
    })
    .unwrap();
    let (part, media) = original(&mut store, now);
    store.fail_preview(part.incident).unwrap();
    let job = job_for(&store, media, ROUTE);
    let archive_path = store.ready_path(&store.get(media, "ready").unwrap());
    let (arrived, wait) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    *SOURCE_GATE.lock().unwrap() = Some((fs::metadata(archive_path).unwrap().ino(), arrived, gate));
    let mut harness = Harness::new(store, now, HashMap::new());
    harness.scheduler.tick().unwrap();
    wait.recv_timeout(WATCHDOG).unwrap();

    let (preview_job, recorded_job) = {
        let mut store = harness
            .store
            .try_lock()
            .expect("verification runs outside storage");
        assert_eq!(store.leases[&job].1.strong_count(), 1);
        let (part, recorded) = original(&mut store, now);
        let media = preview(&mut store, part, now);
        (
            job_for(&store, media, ROUTE),
            job_for(&store, recorded, ROUTE),
        )
    };
    harness.drive(|store| store.delivery_status(preview_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, preview_job);
    let deadline = Instant::now() + Duration::from_secs(1);
    while Instant::now() < deadline {
        harness.scheduler.tick().unwrap();
        thread::sleep(Duration::from_millis(5));
    }
    {
        let store = harness.store.lock().unwrap();
        assert_eq!(store.leases[&job].1.strong_count(), 1);
        assert!(attempt_outcome(&store, job).is_none());
    }
    release.send(()).unwrap();
    harness.drive(|store| attempt_outcome(store, job).is_some());
    let retry = {
        let store = harness.store.lock().unwrap();
        assert_eq!(
            attempt_outcome(&store, job).as_deref(),
            Some("preparation_timed_out")
        );
        assert!(!store.delivery_status(job).unwrap().possible_duplicate);
        store.delivery_status(job).unwrap().retry_at_ms.unwrap()
    };
    // The original recorded during the stall can now use the freed slot.
    harness.drive(|store| store.delivery_status(recorded_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, recorded_job);
    assert!(harness.events.try_recv().is_err());
    harness.advance(retry);
    harness.drive(|store| store.delivery_status(job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, job);
}

#[test]
fn scheduler_scans_valid_prefix_once_per_reconciliation_pass() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (_, media) = original(&mut store, now);
    let prefix = 3 * super::BATCH;
    store
        .storage
        .db
        .execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?)
         INSERT INTO media_jobs(media, media_key, route, kind)
         SELECT ?2, 1000 + i, CASE WHEN i < ?1 THEN 2001 ELSE 9999 END, 'archive' FROM n",
            (prefix + 1, media.0),
        )
        .unwrap();
    let terminal = MediaJobId(store.storage.db.last_insert_rowid());
    for page in 1..=3 {
        assert!(store.reconcile_delivery(now).unwrap());
        assert_eq!(store.delivery_jobs.after, page * super::BATCH);
        assert!(store.delivery_status(terminal).unwrap().failure.is_none());
    }
    assert!(!store.reconcile_delivery(now).unwrap());
    assert_eq!(store.delivery_jobs.after, 0);
    assert_eq!(
        store.delivery_status(terminal).unwrap().failure,
        Some(DeliveryFailure::Revoked)
    );
}

#[test]
fn scheduler_keeps_old_obligations_revoked_after_immediate_reauthorization_and_restart() {
    use crate::delivery::PreviewFailure;

    let fixture = Fixture::new();
    let both = fixture.settings("delivery_routes = [2001, 2002]");
    let reduced = fixture.settings("delivery_routes = [2002]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&both).unwrap();
    let (old, held_media) = original(&mut store, now);
    let held = job_for(&store, held_media, ROUTE);
    let (failed, delayed_media) = original(&mut store, now);
    store.fail_preview(failed.incident).unwrap();
    let delayed = job_for(&store, delayed_media, ROUTE);
    store
        .storage
        .db
        .execute(
            "UPDATE media_jobs SET retry_at_ms = ? WHERE id = ?",
            (now + 30_000, delayed.0),
        )
        .unwrap();

    store.replace_delivery_authorization(&reduced).unwrap();
    store.replace_delivery_authorization(&both).unwrap();
    drop(store);

    let mut store = MediaStorage::open(&both).unwrap();
    let (new, _) = original(&mut store, now);
    let new_preview = preview(&mut store, new, now);
    let eligible = job_for(&store, new_preview, ROUTE);
    let mut cursor = None;
    assert!(
        store
            .select_delivery(false, 0, 3, now + 30_000, &mut cursor, |_| true)
            .unwrap()
            .iter()
            .all(|job| *job != held && *job != delayed)
    );
    assert_eq!(
        store
            .select_delivery(true, 0, 1, now, &mut None, |_| true)
            .unwrap(),
        [eligible]
    );

    assert!(!store.reconcile_delivery(now).unwrap());
    for job in [held, delayed] {
        let status = store.delivery_status(job).unwrap();
        assert_eq!(status.failure, Some(DeliveryFailure::Revoked));
        assert_eq!(status.retry_at_ms, None);
        assert!(status.failure_notice_pending);
    }
    let origin = ControlOrigin {
        actor: Some(ActorId(1001)),
        route: Some(ROUTE),
    };
    assert_eq!(
        store
            .preview_failure_for(origin, old.incident, ROUTE)
            .unwrap(),
        Some(PreviewFailure::Revoked)
    );
    assert!(store.delivery_status(eligible).unwrap().failure.is_none());
    let notice = store.select_notice(now, |_| true).unwrap().unwrap();
    assert_eq!(notice.route, ROUTE);
    assert_eq!(
        notice.kind,
        NoticeKind::Job {
            job: held,
            failure: Some(DeliveryFailure::Revoked),
            possible_duplicate: false,
        }
    );
}

#[test]
fn scheduler_keeps_archive_jobs_published_during_revocation_terminal() {
    let fixture = Fixture::new();
    let both = fixture.settings("delivery_routes = [2001, 2002]");
    let reduced = fixture.settings("delivery_routes = [2002]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&both).unwrap();
    let part = store.start_incident(now).unwrap();
    store.replace_delivery_authorization(&reduced).unwrap();
    let media = publish_original(&mut store, part, &[]);
    store
        .storage
        .db
        .execute(
            "UPDATE media SET closed_ms = ? WHERE id = ?",
            (now, media.0),
        )
        .unwrap();
    let revoked = job_for(&store, media, ROUTE);
    let allowed = job_for(&store, media, OTHER);
    let preview_media = preview(&mut store, part, now);
    let preview_job = job_for(&store, preview_media, OTHER);

    // Restore before any scheduler reconciliation and reopen to verify that
    // the cutoff is durable independently of the in-memory allowlist.
    store.replace_delivery_authorization(&both).unwrap();
    drop(store);
    let store = MediaStorage::open(&both).unwrap();
    assert!(store.delivery_status(revoked).unwrap().failure.is_none());
    assert!(
        !store
            .automatic_jobs_after(media, None)
            .unwrap()
            .iter()
            .any(|&(job, _)| job == revoked)
    );
    let mut harness = Harness::new(store, now, HashMap::new());
    harness.drive(|store| {
        let status = store.delivery_status(revoked).unwrap();
        status.failure == Some(DeliveryFailure::Revoked)
            && !status.failure_notice_pending
            && store.delivery_status(allowed).unwrap().confirmed
    });

    let mut sent = Vec::new();
    let mut notified = false;
    for event in harness.events.try_iter() {
        match event {
            Event::Send(part, route) => sent.push((part.job, route)),
            Event::Notice(DeliveryNotice {
                route: ROUTE,
                kind:
                    NoticeKind::Job {
                        job,
                        failure: Some(DeliveryFailure::Revoked),
                        possible_duplicate: false,
                    },
            }) if job == revoked => notified = true,
            Event::Notice(_) => {}
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert_eq!(sent, [(preview_job, OTHER), (allowed, OTHER)]);
    assert!(notified);
}

#[test]
fn scheduler_revokes_migrated_obligations_before_the_route_is_restored() {
    use crate::{
        delivery::PreviewFailure,
        storage::{APPLICATION_ID, IncidentId, MIGRATIONS},
    };
    use std::{fs, os::unix::fs::DirBuilderExt};

    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(fixture.0.join("state"))
        .unwrap();
    let db = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    db.pragma_update(None, "application_id", APPLICATION_ID)
        .unwrap();
    db.pragma_update(None, "user_version", 6).unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    for migration in &MIGRATIONS[..6] {
        db.execute_batch(migration).unwrap();
    }
    db.execute_batch(
        "INSERT INTO incidents VALUES (1, 0), (2, 0);
         INSERT INTO event_parts VALUES (1, 1), (2, 2);
         INSERT INTO media (id, part, phase, closed_ms)
             VALUES (1, 1, 'ready', 0), (2, 2, 'ready', 0);
         INSERT INTO preview_intents (incident, route) VALUES (1, 2001);
         INSERT INTO media_jobs (id, media, media_key, incident_key, part_key, route, kind)
             VALUES (1, 1, 1, 1, 1, 2001, 'archive'), (2, 2, 2, 2, 2, 2001, 'archive');",
    )
    .unwrap();
    db.execute("UPDATE media SET closed_ms = ?", [now]).unwrap();
    db.execute(
        "UPDATE media_jobs SET retry_at_ms = ? WHERE id = 2",
        [now + 30_000],
    )
    .unwrap();
    drop(db);

    let reduced = fixture.settings("delivery_routes = [2002]");
    let both = fixture.settings("delivery_routes = [2001, 2002]");
    drop(MediaStorage::open(&reduced).unwrap());
    let mut store = MediaStorage::open(&both).unwrap();
    let (fresh, fresh_media) = original(&mut store, now);
    store.fail_preview(fresh.incident).unwrap();
    let fresh_job = job_for(&store, fresh_media, ROUTE);
    let jobs = store
        .select_delivery(false, 0, 3, now + 30_000, &mut None, |_| true)
        .unwrap();
    assert!(jobs.contains(&fresh_job));
    assert!(!jobs.contains(&MediaJobId(1)));
    assert!(!jobs.contains(&MediaJobId(2)));
    assert!(!store.reconcile_delivery(now).unwrap());
    for job in [MediaJobId(1), MediaJobId(2)] {
        let status = store.delivery_status(job).unwrap();
        assert_eq!(status.failure, Some(DeliveryFailure::Revoked));
        assert!(status.failure_notice_pending);
    }
    let origin = ControlOrigin {
        actor: Some(ActorId(1001)),
        route: Some(ROUTE),
    };
    assert_eq!(
        store
            .preview_failure_for(origin, IncidentId(1), ROUTE)
            .unwrap(),
        Some(PreviewFailure::Revoked)
    );
    assert!(store.delivery_status(fresh_job).unwrap().failure.is_none());
}

#[test]
fn scheduler_revisits_a_released_hold_while_new_archives_arrive() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
    let (held, media) = original(&mut store, now);
    let older = job_for(&store, media, ROUTE);
    let (first, media) = original(&mut store, now);
    store.fail_preview(first.incident).unwrap();
    let first = job_for(&store, media, ROUTE);
    let (later, media) = original(&mut store, now);
    store.fail_preview(later.incident).unwrap();
    let later = job_for(&store, media, ROUTE);
    store
        .storage
        .db
        .execute(
            "UPDATE media_jobs SET retry_at_ms = ? WHERE id = ?",
            (now, later.0),
        )
        .unwrap();

    let mut cursor = None;
    assert_eq!(
        store
            .select_delivery(false, 0, 1, now, &mut cursor, |_| true)
            .unwrap(),
        [first]
    );
    store.fail_preview(held.incident).unwrap();
    for expected in [Some(later), None, Some(older)] {
        let (new, _) = original(&mut store, now);
        store.fail_preview(new.incident).unwrap();
        assert_eq!(
            store
                .select_delivery(false, 0, 1, now, &mut cursor, |_| true)
                .unwrap()
                .first()
                .copied(),
            expected,
        );
    }
}

#[test]
fn scheduler_pages_through_held_archive_candidates_without_starving_previews() {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
    let (held, media) = original(&mut store, now);
    let prefix = 32 * super::BATCH;
    store
        .storage
        .db
        .execute(
            "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
         INSERT INTO media_jobs(media, media_key, route, kind, incident_key)
         SELECT ?2, 1000 + i, 2001, 'archive', ?3 FROM n",
            (prefix, media.0, held.incident.0),
        )
        .unwrap();
    let (part, preview_original) = original(&mut store, now);
    let preview_media = preview(&mut store, part, now);
    let preview_job = job_for(&store, preview_media, ROUTE);

    let mut archive_cursor = None;
    for page in 1..=32 {
        assert!(
            store
                .select_delivery(false, 0, 1, now, &mut archive_cursor, |_| true)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            archive_cursor.map(|pass| pass.after),
            Some((0, page * super::BATCH))
        );
    }
    assert!(
        store
            .select_delivery(false, 0, 1, now, &mut archive_cursor, |_| true)
            .unwrap()
            .is_empty()
    );
    assert_eq!(archive_cursor, None);

    let mut harness = Harness::new(store, now, HashMap::new());
    harness.drive(|store| store.delivery_status(preview_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, preview_job);
    let ready = job_for(&harness.store.lock().unwrap(), preview_original, ROUTE);
    harness.drive(|store| store.delivery_status(ready).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, ready);
}

#[test]
fn scheduler_scans_bounded_pages_of_unverified_archives_and_sends_eligible_lanes() {
    use std::{fs, os::unix::fs::MetadataExt};
    static UNVERIFIED_INODE: Mutex<Option<u64>> = Mutex::new(None);

    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let settings = fixture.settings("delivery_routes = [2001]");
    let mut store = MediaStorage::open_with_identity(&settings, |file, metadata| {
        assert_ne!(
            *UNVERIFIED_INODE.lock().unwrap(),
            Some(metadata.ino()),
            "an unverified source was opened"
        );
        super::observe_identity(file, metadata)
    })
    .unwrap();
    let (old, unverified) = original(&mut store, now);
    store.fail_preview(old.incident).unwrap();
    let inode = fs::metadata(store.ready_path(&store.get(unverified, "ready").unwrap()))
        .unwrap()
        .ino();
    *UNVERIFIED_INODE.lock().unwrap() = Some(inode);

    let pages = 4;
    store
        .storage
        .db
        .execute(
            "WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < ?1)
         INSERT INTO media_jobs(media, media_key, route, kind, incident_key)
         SELECT ?2, 1000 + i, 2001, 'archive', ?3 FROM n",
            (pages * super::BATCH, unverified.0, old.incident.0),
        )
        .unwrap();
    store
        .replace_delivery_authorization(&fixture.settings("delivery_routes = [2001, 2002]"))
        .unwrap();

    let (event, eligible_archive) = original(&mut store, now);
    let eligible_preview = preview(&mut store, event, now);
    let preview_job = job_for(&store, eligible_preview, OTHER);
    let archive_job = job_for(&store, eligible_archive, OTHER);
    let mut cursor = None;
    for page in 1..=pages {
        let selected = store
            .select_delivery(false, 0, 1, now, &mut cursor, |route| route == OTHER)
            .unwrap();
        assert!(selected.is_empty());
        assert_eq!(
            cursor.map(|pass| pass.after),
            Some((0, page * super::BATCH))
        );
    }
    assert_eq!(
        store
            .select_delivery(true, 0, 1, now, &mut None, |route| route == OTHER)
            .unwrap(),
        [preview_job]
    );

    let mut harness = Harness::with_verification(store, now, HashMap::new(), Some(OTHER));
    harness.drive(|store| store.delivery_status(archive_job).unwrap().confirmed);
    assert_eq!(
        harness.next_send(),
        (
            TransferPartId {
                job: preview_job,
                ordinal: 0
            },
            OTHER
        )
    );
    assert_eq!(
        harness.next_send(),
        (
            TransferPartId {
                job: archive_job,
                ordinal: 0
            },
            OTHER
        )
    );
    assert!(
        harness
            .events
            .try_iter()
            .all(|event| matches!(event, Event::Notice(_)))
    );
    assert_eq!(harness.store.lock().unwrap().storage.db.query_row(
        "SELECT count(*) FROM delivery_attempts a JOIN media_jobs j ON j.id = a.job WHERE j.route = ?",
        [ROUTE.0 as i64], |row| row.get::<_, i64>(0),
    ).unwrap(), 0);
    let mut store = harness.store.lock().unwrap();
    let (future, media) = original(&mut store, now);
    store.fail_preview(future.incident).unwrap();
    let ineligible = job_for(&store, media, ROUTE);
    let eligible = job_for(&store, media, OTHER);
    store.storage.db.execute(
        "UPDATE media_jobs SET retry_at_ms = CASE WHEN id = ?1 THEN ?2 ELSE ?3 END WHERE id IN (?1, ?4)",
        (ineligible.0, now + 50, now + 100, eligible.0),
    ).unwrap();
    assert_eq!(
        store.next_delivery_wake(now, |_| true).unwrap(),
        Some(now + 50)
    );
    assert_eq!(
        store
            .next_delivery_wake(now, |route| route == OTHER)
            .unwrap(),
        Some(now + 100)
    );
}

#[test]
fn scheduler_cancels_fingerprinting_and_recovers_the_preview_lane() {
    let fixture = Fixture::new();
    let settings = settings(&fixture, "delivery_routes = [2001]", 1);
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let (first, _) = original(&mut store, now);
    let media = preview(&mut store, first, now);
    let job = job_for(&store, media, ROUTE);
    let (second, _) = original(&mut store, now);
    let media = preview(&mut store, second, now);
    let next = job_for(&store, media, ROUTE);
    let (release, gate) = mpsc::channel();
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(job, [Step::StallPayload(gate)].into())]),
    );
    harness.scheduler.tick().unwrap();
    assert!(
        matches!(harness.events.recv_timeout(WATCHDOG).unwrap(), Event::Cancelled(id) if id == job)
    );
    harness.scheduler.tick().unwrap();
    assert!(harness.events.try_recv().is_err());
    assert_eq!(
        harness.store.lock().unwrap().leases[&job].1.strong_count(),
        1
    );
    release.send(()).unwrap();
    harness.drive(|store| store.delivery_status(next).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, next);
    let store = harness.store.lock().unwrap();
    assert_eq!(
        attempt_outcome(&store, job).as_deref(),
        Some("preparation_timed_out")
    );
    assert!(!store.delivery_status(job).unwrap().possible_duplicate);
    assert_eq!(
        store
            .leases
            .get(&job)
            .map_or(0, |(_, lease)| lease.strong_count()),
        0
    );
}

#[test]
fn scheduler_preserves_on_time_archive_and_preview_receipts_while_expiry_runs() {
    check_receipt_across_expiry(false);
    check_receipt_across_expiry(true);
}

fn check_receipt_across_expiry(is_preview: bool) {
    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let cutoff = now + 10;
    let closed = cutoff - RETENTION;
    let (media, held_archive) = if is_preview {
        let (event, archive) = original(&mut store, now);
        (preview(&mut store, event, closed), Some(archive))
    } else {
        let (event, archive) = original(&mut store, closed);
        store.fail_preview(event.incident).unwrap();
        (archive, None)
    };
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (seen, stages) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    harness.scheduler.set_checkpoint_hook(move |stage| {
        if matches!(stage, Checkpoint::BeforeReceipt | Checkpoint::ReceiptBusy) {
            seen.send(stage).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WATCHDOG);
        }
    });
    harness.scheduler.tick().unwrap();
    let part = harness.next_send().0;
    assert_eq!(part.job, job);
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::BeforeReceipt);
    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    release.send(()).unwrap();
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::ReceiptBusy);
    external.execute_batch("ROLLBACK").unwrap();

    harness.advance(cutoff);
    {
        let mut store = harness.store.lock().unwrap();
        store.reconcile_delivery(cutoff).unwrap();
        store.maintain(cutoff).unwrap();
        assert_eq!(store.delivery_status(job).unwrap().failure, None);
        assert!(
            store
                .automatic_jobs_after_at(media, None, cutoff)
                .unwrap()
                .is_empty()
        );
        if let Some(archive) = held_archive {
            let offered = store
                .automatic_jobs_after_at(archive, None, cutoff)
                .unwrap();
            assert!(matches!(offered.as_slice(), [(_, OTHER)]));
        }
    }
    release.send(()).unwrap();
    harness.drive(|store| store.delivery_receipt(part).unwrap().is_some());
    let store = harness.store.lock().unwrap();
    let status = store.delivery_status(job).unwrap();
    assert!(status.confirmed);
    assert!(!status.possible_duplicate);
    assert!(!status.ambiguity_notice_pending);
}

#[test]
fn scheduler_settles_an_on_time_receipt_during_shutdown() {
    let fixture = Fixture::new();
    let settings = fixture.settings("delivery_routes = [2001]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(now).unwrap();
    let media = preview(&mut store, event, now);
    let job = job_for(&store, media, ROUTE);
    let mut harness = Harness::new(store, now, HashMap::new());
    let (seen, stages) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    harness.scheduler.set_checkpoint_hook(move |stage| {
        if matches!(stage, Checkpoint::BeforeReceipt | Checkpoint::ReceiptBusy) {
            seen.send(stage).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WATCHDOG);
        }
    });
    harness.scheduler.tick().unwrap();
    let (part, route) = harness.next_send();
    assert_eq!(part.job, job);
    assert_eq!(route, ROUTE);
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::BeforeReceipt);

    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    release.send(()).unwrap();
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::ReceiptBusy);

    harness.scheduler.handle().stop();
    let shutdown = thread::spawn(move || harness.scheduler.run());
    release.send(()).unwrap();
    assert!(stages.recv_timeout(WATCHDOG).unwrap() == Checkpoint::ReceiptBusy);
    external.execute_batch("ROLLBACK").unwrap();
    release.send(()).unwrap();
    shutdown.join().unwrap().unwrap();
    assert!(harness.events.try_recv().is_err());
    drop(harness.store);

    let reopened = MediaStorage::open(&settings).unwrap();
    assert_eq!(
        reopened.delivery_receipt(part).unwrap().unwrap().as_str(),
        "synthetic receipt"
    );
    let status = reopened.delivery_status(job).unwrap();
    assert!(status.confirmed);
    assert!(!status.possible_duplicate);
    assert!(
        reopened
            .automatic_jobs_after_at(media, None, now)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn scheduler_settles_a_cancelled_dispatch_during_busy_shutdown() {
    let fixture = Fixture::new();
    let settings = fixture.settings("delivery_routes = [2001]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open(&settings).unwrap();
    let event = store.start_incident(now).unwrap();
    let media = preview(&mut store, event, now);
    let job = job_for(&store, media, ROUTE);
    let (_keep_sending, send_gate) = mpsc::channel();
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(job, VecDeque::from([Step::Block(send_gate)]))]),
    );
    let (seen, stages) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let gate = Mutex::new(gate);
    harness.scheduler.set_checkpoint_hook(move |stage| {
        if matches!(
            stage,
            Checkpoint::BeforeReceipt | Checkpoint::DispatchOutcomeBusy
        ) {
            seen.send(stage).unwrap();
            let _ = gate.lock().unwrap().recv_timeout(WATCHDOG);
        }
    });
    harness.scheduler.tick().unwrap();
    let (part, route) = harness.next_send();
    assert_eq!((part.job, route), (job, ROUTE));

    let external = rusqlite::Connection::open(fixture.0.join("state/surveillance.db")).unwrap();
    external.execute_batch("BEGIN IMMEDIATE").unwrap();
    harness.scheduler.handle().stop();
    let shutdown = thread::spawn(move || harness.scheduler.run());
    assert_eq!(
        stages.recv_timeout(WATCHDOG).unwrap(),
        Checkpoint::BeforeReceipt
    );
    release.send(()).unwrap();
    let retried = stages.recv_timeout(WATCHDOG);
    external.execute_batch("ROLLBACK").unwrap();
    if retried.is_ok() {
        release.send(()).unwrap();
    }
    shutdown.join().unwrap().unwrap();
    assert_eq!(retried.unwrap(), Checkpoint::DispatchOutcomeBusy);
    assert!(harness.events.try_recv().is_err());
    drop(harness.store);

    let reopened = MediaStorage::open(&settings).unwrap();
    assert_eq!(
        attempt_outcome(&reopened, job).as_deref(),
        Some("ambiguous")
    );
    assert!(reopened.delivery_receipt(part).unwrap().is_none());
    let status = reopened.delivery_status(job).unwrap();
    assert!(status.possible_duplicate && status.ambiguity_notice_pending);
}

#[test]
fn stalled_archive_unlink_keeps_preview_and_live_receipt_progressing() {
    use std::{
        fs,
        path::{Path, PathBuf},
    };
    type UnlinkGate = (PathBuf, Sender<()>, Receiver<()>);
    static GATE: Mutex<Option<UnlinkGate>> = Mutex::new(None);

    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (_, old) = original(&mut store, now - RETENTION);
    let (event, media) = original(&mut store, now);
    store.fail_preview(event.incident).unwrap();
    let active = job_for(&store, media, ROUTE);
    let (release_send, send_gate) = mpsc::channel();
    let (entered, wait) = mpsc::channel();
    let (release_unlink, unlink_gate) = mpsc::channel();
    let path = store.ready_path(&store.get(old, "ready").unwrap());
    *GATE.lock().unwrap() = Some((path.clone(), entered, unlink_gate));
    store.unlink = |path: &Path| {
        let gate = {
            let mut gate = GATE.lock().unwrap();
            if gate.as_ref().is_some_and(|(target, ..)| target == path) {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, entered, gate)) = gate {
            entered.send(()).unwrap();
            gate.recv_timeout(WATCHDOG)
                .map_err(|_| io::ErrorKind::TimedOut)?;
        }
        fs::remove_file(path)
    };
    let mut harness = Harness::new(
        store,
        now,
        HashMap::from([(active, [Step::Block(send_gate)].into())]),
    );
    harness.scheduler.tick().unwrap();
    let part = harness.next_send().0;
    assert_eq!(part.job, active);
    let mut entered = false;
    harness.drive(|_| {
        entered |= wait.try_recv().is_ok();
        entered
    });

    let preview_job = {
        let mut store = harness.store.lock().unwrap();
        let event = store.start_incident(now).unwrap();
        let media = preview(&mut store, event, now);
        job_for(&store, media, ROUTE)
    };
    harness.drive(|store| store.delivery_status(preview_job).unwrap().confirmed);
    assert_eq!(harness.next_send().0.job, preview_job);
    release_send.send(()).unwrap();
    harness.drive(|store| store.delivery_receipt(part).unwrap().is_some());
    assert!(path.is_file());
    release_unlink.send(()).unwrap();
    harness.drive(|_| !path.exists());
}

#[test]
fn expiry_suppresses_retention_notices_for_revoked_routes_in_every_order() {
    let now = wall_time_ms().unwrap();
    for path in ["scheduler", "retirement", "settlement", "already-pending"] {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let (event, media) = original(&mut store, now - RETENTION + 10);
        store.fail_preview(event.incident).unwrap();
        let job = job_for(&store, media, ROUTE);
        let expires = now + 10;
        if path == "already-pending" {
            store.reconcile_delivery(expires).unwrap();
        }
        let prep = (path == "settlement").then(|| store.begin_delivery(job, now).unwrap());
        store
            .replace_delivery_authorization(&fixture.settings("delivery_routes = [2002]"))
            .unwrap();

        match path {
            "scheduler" | "already-pending" => {
                store.reconcile_delivery(expires).unwrap();
            }
            "retirement" => store.retire_at(media, expires).unwrap(),
            _ => store
                .fail_delivery_preparation(prep.as_ref().unwrap(), expires)
                .unwrap(),
        }
        drop(prep);
        store
            .replace_delivery_authorization(&fixture.settings("delivery_routes = [2001, 2002]"))
            .unwrap();
        store.maintain(expires).unwrap();
        drop(store);

        let store = fixture.open();
        let status = store.delivery_status(job).unwrap();
        assert_eq!(status.failure, Some(DeliveryFailure::Retention), "{path}");
        let pending = path == "already-pending";
        assert_eq!(status.failure_notice_pending, pending, "{path}");
        assert_eq!(
            store.notices_after(ROUTE, None).unwrap().len(),
            usize::from(pending),
            "{path}"
        );
    }
}

#[test]
fn owned_preview_route_replacement_rolls_back_if_writer_status_cannot_be_read() {
    use super::owned_preview::tests::request;
    use std::sync::atomic::AtomicBool;

    let fixture = Fixture::new();
    let mut store = MediaStorage::open(&fixture.settings("delivery_routes = [2001]")).unwrap();
    let replacement = Settings::parse(
        &fixture
            .settings_text("delivery_routes = [2002]")
            .replace("actor = 1001, route = 2001", "actor = 1002, route = 2002"),
    )
    .unwrap();
    let part = store.start_owned_preview_incident(request()).unwrap();
    let writer = Arc::new(AtomicBool::new(false));
    store.owned_preview_writer = Some((part.incident, Arc::downgrade(&writer)));
    let policy = store.delivery_route_policy();
    let db = &store.storage.db;
    // Keep the policy tables writable while making the writer query fail.
    db.execute_batch("ALTER TABLE owned_preview_requests RENAME TO unavailable_requests")
        .unwrap();

    assert!(store.replace_delivery_authorization(&replacement).is_err());
    assert!(policy.allows(ROUTE));
    assert!(!policy.allows(OTHER));
    assert_eq!(store.control_origins, [(ActorId(1001), ROUTE)]);
    assert!(!writer.load(Ordering::Acquire));

    let db = &store.storage.db;
    let allowed: i64 = db
        .query_row(
            "SELECT route FROM delivery_route_policy WHERE allowed = 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(allowed, ROUTE.0 as i64);
    db.execute_batch("ALTER TABLE unavailable_requests RENAME TO owned_preview_requests")
        .unwrap();
    store.replace_delivery_authorization(&replacement).unwrap();
    assert!(!policy.allows(ROUTE));
    assert!(policy.allows(OTHER));
    assert_eq!(store.control_origins, [(ActorId(1002), OTHER)]);
    assert!(writer.load(Ordering::Acquire));
}

#[test]
fn owned_preview_publication_samples_expiry_under_the_owner_lock() {
    use super::{
        FileCandidate,
        owned_preview::tests::{
            accept_fixture_preview, open_at_minimum, register_fixture_input, request,
        },
        producer::Owner,
    };
    use std::cell::Cell;

    let fixture = Fixture::new();
    let (_, mut store) = open_at_minimum(&fixture);
    let request = request();
    let part = store.start_owned_preview_incident(request).unwrap();
    store
        .close_owned_preview(part.incident, request.epoch, request.end_ns)
        .unwrap();
    register_fixture_input(&mut store, part);
    let expires = 15_137 + RETENTION;
    let file = accept_fixture_preview(&mut store, part, expires - 60_000);
    let id = file.media.id;
    drop(file);
    let storage = Mutex::new(store);
    let owner = storage.lock().unwrap();
    let (enter, wait) = mpsc::channel();

    thread::scope(|scope| {
        let selecting = scope.spawn(|| {
            let time = Cell::new(expires - 60_000);
            let before_lock = Cell::new(true);
            Owner::Shared(&storage)
                .run_maintenance_files(
                    vec![FileCandidate::Publication(id)],
                    time.get(),
                    &|| Ok(time.get()),
                    &|| {
                        if before_lock.replace(false) {
                            enter.send(()).unwrap();
                        } else {
                            // Model time crossing expiry while waiting for the owner.
                            time.set(expires);
                        }
                        false
                    },
                )
                .unwrap();
        });
        wait.recv_timeout(WATCHDOG).unwrap();
        drop(owner);
        selecting.join().unwrap();
    });
    let store = storage.into_inner().unwrap();
    assert!(store.get(id, "publishing").is_ok());
}

#[test]
fn owned_preview_file_batch_resamples_clock_after_earlier_publication() {
    use super::owned_preview::tests::{
        accept_fixture_preview, open_at_minimum, register_fixture_input, request,
    };
    use std::{fs, os::unix::fs::MetadataExt};
    type Gate = (u64, Sender<()>, Receiver<()>);
    static GATES: Mutex<Vec<Gate>> = Mutex::new(Vec::new());

    let fixture = Fixture::new();
    let (settings, store) = open_at_minimum(&fixture);
    drop(store);
    let mut store = MediaStorage::open_with_identity(&settings, |file, metadata| {
        let gate = {
            let mut gates = GATES.lock().unwrap();
            gates
                .iter()
                .position(|(inode, ..)| *inode == metadata.ino())
                .map(|index| gates.remove(index))
        };
        if let Some((_, entered, resume)) = gate {
            entered.send(()).unwrap();
            resume.recv_timeout(WATCHDOG).unwrap();
        }
        super::observe_identity(file, metadata)
    })
    .unwrap();
    let now = 20_000;
    let legacy = |store: &mut MediaStorage| {
        let id = store.begin_spool(None).unwrap();
        store
            .grow(id, 4, 0)
            .unwrap()
            .source
            .write_all(b"clip")
            .unwrap();
        store.prepare_publication(id, now, &[ROUTE]).unwrap();
        let inode = fs::metadata(store.source_path(&store.get(id, "publishing").unwrap()))
            .unwrap()
            .ino();
        let (entered, wait) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        GATES.lock().unwrap().push((inode, entered, resume));
        (wait, release)
    };
    let (first, release_first) = legacy(&mut store);
    let declaration = request();
    let part = store.start_owned_preview_incident(declaration).unwrap();
    store
        .close_owned_preview(part.incident, declaration.epoch, declaration.end_ns)
        .unwrap();
    register_fixture_input(&mut store, part);
    let preview = accept_fixture_preview(&mut store, part, now);
    let id = preview.media.id;
    drop(preview);
    let (last, release_last) = legacy(&mut store);

    let mut harness = Harness::new(store, now, HashMap::new());
    harness.drive(|_| first.try_recv().is_ok());
    harness.advance(15_137 + RETENTION);
    release_first.send(()).unwrap();
    // The later item proves this batch passed the preview while database
    // reconciliation was idle.
    last.recv_timeout(WATCHDOG).unwrap();
    assert!(harness.store.lock().unwrap().get(id, "publishing").is_ok());
    release_last.send(()).unwrap();
}

#[test]
fn file_maintenance_rotates_before_publication_replay_drains() {
    use crate::storage::{MediaError, MediaProducer};
    use std::{fs, os::unix::fs::MetadataExt};
    type PublicationGate = (u64, Sender<()>, Receiver<()>);
    static GATE: Mutex<Option<PublicationGate>> = Mutex::new(None);

    let fixture = Fixture::new();
    let settings = fixture.settings("delivery_routes = [2001]");
    let now = wall_time_ms().unwrap();
    let mut store = MediaStorage::open_with_identity(&settings, |file, metadata| {
        let gate = {
            let mut gate = GATE.lock().unwrap();
            if gate
                .as_ref()
                .is_some_and(|(ino, ..)| *ino == metadata.ino())
            {
                gate.take()
            } else {
                None
            }
        };
        if let Some((_, entered, release)) = gate {
            entered.send(()).unwrap();
            release.recv_timeout(WATCHDOG).unwrap();
        }
        super::observe_identity(file, metadata)
    })
    .unwrap();

    let mut publications = Vec::new();
    for _ in 0..=super::BATCH {
        let id = store.begin_spool(None).unwrap();
        store
            .grow(id, 4, 0)
            .unwrap()
            .source
            .write_all(b"clip")
            .unwrap();
        store.prepare_publication(id, now, &[ROUTE]).unwrap();
        publications.push(id);
    }
    let event = store.start_incident(now).unwrap();
    let preview = preview(&mut store, event, now);
    let job = job_for(&store, preview, ROUTE);
    store
        .storage
        .db
        .execute("UPDATE media_jobs SET confirmed = 1 WHERE id = ?", [job.0])
        .unwrap();

    let first = store.get(publications[0], "publishing").unwrap();
    let inode = fs::metadata(store.source_path(&first)).unwrap().ino();
    let (entered, wait) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    *GATE.lock().unwrap() = Some((inode, entered, gate));

    let mut harness = Harness::new(store, now, HashMap::new());
    let mut started = false;
    harness.drive(|_| {
        started |= wait.try_recv().is_ok();
        started
    });
    assert_eq!(
        MediaProducer::new(&harness.store).publish(publications[0], now, &[ROUTE]),
        Err(MediaError::Unavailable)
    );
    // The first file page is still blocked while the database-only cursor wraps.
    for _ in 0..4 {
        harness.scheduler.tick().unwrap();
    }
    release.send(()).unwrap();
    let page_end = publications[publications.len() - 2];
    let last = *publications.last().unwrap();
    let deadline = Instant::now() + WATCHDOG;
    while harness
        .store
        .lock()
        .unwrap()
        .get(page_end, "ready")
        .is_err()
    {
        assert!(
            Instant::now() < deadline,
            "first publication page did not finish"
        );
        thread::sleep(Duration::from_millis(1));
    }

    harness.drive(|store| store.get(preview, "ready").is_err() || store.get(last, "ready").is_ok());
    {
        let store = harness.store.lock().unwrap();
        assert!(store.get(preview, "ready").is_err());
        assert!(store.get(last, "publishing").is_ok());
    }
    harness.drive(|store| store.get(last, "ready").is_ok());
}

#[test]
fn producer_file_stalls_allow_unrelated_dispatch_and_receipt_settlement() {
    use crate::storage::{MediaError, MediaProducer};
    use std::{fs, os::unix::fs::MetadataExt};
    type Gate = (u64, Sender<()>, Receiver<()>);
    static GATE: Mutex<Option<Gate>> = Mutex::new(None);

    for operation in ["growth", "publication", "retirement"] {
        let fixture = Fixture::new();
        let now = wall_time_ms().unwrap();
        let settings = fixture.settings("delivery_routes = [2001]");
        let mut store = MediaStorage::open_with_identity(&settings, |file, metadata| {
            let gate = {
                let mut gate = GATE.lock().unwrap();
                gate.as_ref()
                    .is_some_and(|(ino, ..)| *ino == metadata.ino())
                    .then(|| gate.take().unwrap())
            };
            if let Some((_, entered, release)) = gate {
                entered.send(()).unwrap();
                release.recv_timeout(WATCHDOG).unwrap();
            }
            super::observe_identity(file, metadata)
        })
        .unwrap();

        let (event, ready) = original(&mut store, now);
        store.fail_preview(event.incident).unwrap();
        let job = job_for(&store, ready, ROUTE);
        let staging = store.begin_spool(None).unwrap();
        let mut writer = store.grow(staging, 4, 0).unwrap().source;
        writer.write_all(b"clip").unwrap();
        // Keep the existing writer during growth to exercise the shared
        // writer lease. Publication and retirement require it to close.
        let writer = (operation == "growth").then_some(writer);
        let media = store.get(staging, "writing").unwrap();
        let inode = fs::metadata(store.source_path(&media)).unwrap().ino();
        let (entered, wait) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        *GATE.lock().unwrap() = Some((inode, entered, gate));

        let mut harness = Harness::new(store, now, HashMap::new());
        let storage = Arc::clone(&harness.store);
        let worker = thread::spawn(move || {
            let producer = MediaProducer::new(&storage);
            match operation {
                "growth" => {
                    let grant = producer.grow(staging, 2, 0).unwrap();
                    assert_eq!(grant.source.limit(), 6);
                }
                "publication" => producer.publish(staging, now, &[ROUTE]).unwrap(),
                "retirement" => producer.retire_at(staging, now).unwrap(),
                _ => unreachable!(),
            }
        });
        wait.recv_timeout(WATCHDOG).unwrap();
        let producer = MediaProducer::new(&harness.store);
        assert_eq!(
            producer.grow(staging, 0, 0).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(
            producer.publish(staging, now, &[ROUTE]),
            Err(MediaError::Unavailable)
        );
        assert_eq!(
            producer.retire_at(staging, now),
            Err(MediaError::Unavailable)
        );
        harness.drive(|store| store.delivery_status(job).unwrap().confirmed);
        assert_eq!(harness.next_send().0.job, job);
        release.send(()).unwrap();
        worker.join().unwrap();

        let producer = MediaProducer::new(&harness.store);
        match operation {
            "growth" => {
                assert_eq!(
                    producer.retire_at(staging, now),
                    Err(MediaError::Unavailable)
                );
                drop(writer);
                assert_eq!(producer.grow(staging, 0, 0).unwrap().source.limit(), 6);
                producer.retire_at(staging, now).unwrap();
            }
            "publication" => {
                assert!(harness.store.lock().unwrap().get(staging, "ready").is_ok());
            }
            "retirement" => {
                assert_eq!(
                    producer.grow(staging, 0, 0).err(),
                    Some(MediaError::Unavailable)
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn producer_waiting_on_pool_leaves_shared_owner_available() {
    use crate::storage::MediaProducer;

    let fixture = Fixture::new();
    let now = wall_time_ms().unwrap();
    let mut store = fixture.open();
    let (event, media) = original(&mut store, now);
    store.fail_preview(event.incident).unwrap();
    let job = job_for(&store, media, ROUTE);
    let staging = store.begin_spool(None).unwrap();
    let space = Arc::clone(&store.spaces[store.writer_budget(super::Volume::Spool).pool]);
    let pool = space.lock().unwrap();

    let mut harness = Harness::new(store, now, HashMap::new());
    let storage = Arc::clone(&harness.store);
    let worker = thread::spawn(move || {
        assert_eq!(
            MediaProducer::new(&storage)
                .grow(staging, 4, 0)
                .unwrap()
                .source
                .limit(),
            4
        );
    });

    let deadline = Instant::now() + WATCHDOG;
    loop {
        if harness
            .store
            .try_lock()
            .is_ok_and(|store| store.file_operation_active(staging))
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "producer did not release the owner before waiting for the pool"
        );
        thread::yield_now();
    }
    harness.drive(|store| store.delivery_status(job).unwrap().confirmed);
    assert!(!worker.is_finished());
    drop(pool);
    worker.join().unwrap();
}

#[test]
fn handoff_binding_fences_changed_outputs_and_replays_completed_cleanup() {
    use super::{
        FileCandidate, MediaError, MediaProducer, RecordingLimits, RecordingStart,
        RecoveryTransition,
    };
    use std::{fs, path::Path};

    fn shorten_after_link(path: &Path) -> io::Result<()> {
        // Only the fixture's staging cleanup uses this hook.
        if path.file_name().unwrap() == "media-1.stage" {
            fs::OpenOptions::new()
                .write(true)
                .open(path.with_file_name("part-1.mp4"))?
                .set_len(3)?;
        }
        fs::remove_file(path)
    }

    #[derive(Clone, Copy)]
    enum Interruption {
        ShortBeforeLink,
        ShortAfterLink,
        ShortAfterFileRun,
        RenameAfterFileRun,
        ReplaceAfterFileRun,
        BeforeReady,
    }
    for interruption in [
        Interruption::ShortBeforeLink,
        Interruption::ShortAfterLink,
        Interruption::ShortAfterFileRun,
        Interruption::RenameAfterFileRun,
        Interruption::ReplaceAfterFileRun,
        Interruption::BeforeReady,
    ] {
        let fixture = Fixture::new();
        let now = wall_time_ms().unwrap();
        let storage = Mutex::new(fixture.open());
        let producer = MediaProducer::new(&storage);
        let allocation = producer
            .reserve_handoff(
                RecordingStart::Incident {
                    triggered_at_ms: now,
                },
                RecordingLimits {
                    source: 16,
                    output: 16,
                    journal_fragments: 512,
                    journal_terminal: 256,
                },
                now,
            )
            .unwrap();
        let id = allocation.media;
        let mut grant = producer.open_handoff_writer(id).unwrap();
        let (source, _, _) = grant.files();
        source.write_all(b"source").unwrap();
        source.sync_all().unwrap();
        drop(grant);

        // Inject at the existing storage acceptance boundary. Playability is
        // exercised with generated media through the recorder integration test.
        let mut handoff = producer.begin_handoff(id).unwrap();
        let mut output = handoff.reset_output().unwrap();
        output.write_all(b"verified").unwrap();
        output.sync_all().unwrap();
        drop(output);
        let file = handoff.output().unwrap();
        let digest = handoff.output_digest(&file, 8).unwrap();
        handoff
            .save_outcome(&file, 8, 0..1, 1, now, digest)
            .unwrap();
        drop(handoff);

        let mut store = storage.into_inner().unwrap();
        let mut media = store.get(id, "writing").unwrap();
        media.validated_bytes = Some(8);
        store.accept_publication(&media, now, &[]).unwrap();
        let job = job_for(&store, id, ROUTE);
        store.fail_preview(allocation.part.incident).unwrap();
        match interruption {
            Interruption::ShortBeforeLink => fs::OpenOptions::new()
                .write(true)
                .open(store.output_path(id))
                .unwrap()
                .set_len(3)
                .unwrap(),
            Interruption::ShortAfterLink => store.unlink = shorten_after_link,
            Interruption::ReplaceAfterFileRun => {
                let ready = store.ready_path(&media);
                fs::hard_link(store.output_path(id), ready.with_extension("alias")).unwrap();
            }
            Interruption::BeforeReady
            | Interruption::ShortAfterFileRun
            | Interruption::RenameAfterFileRun => {}
        }
        let transition = store
            .prepare_maintenance_file(FileCandidate::Publication(id), now)
            .unwrap();
        let result = transition.run();
        if matches!(interruption, Interruption::BeforeReady) {
            assert_eq!(result, Ok(8));
            // The namespace is durable and staging is gone. Simulate exit
            // before the database phase and pool cleanup are committed.
            drop(transition);
            drop(store);
            let mut store = fixture.open();
            assert!(store.pending_recovery_after(None).unwrap().is_empty());
            assert_eq!(job_for(&store, id, ROUTE), job);
            assert!(store.begin_delivery(job, now).is_ok());
            continue;
        }
        let ready_path = store.ready_path(&media);
        match interruption {
            Interruption::ShortAfterFileRun => {
                assert_eq!(result, Ok(8));
                // The file worker finished before the owner can commit readiness.
                fs::OpenOptions::new()
                    .write(true)
                    .open(&ready_path)
                    .unwrap()
                    .set_len(3)
                    .unwrap();
            }
            Interruption::RenameAfterFileRun => {
                assert_eq!(result, Ok(8));
                let moved = ready_path.with_extension("moved");
                fs::rename(&ready_path, &moved).unwrap();
                assert_eq!(fs::read(moved).unwrap(), b"verified");
            }
            Interruption::ReplaceAfterFileRun => {
                assert_eq!(result, Ok(8));
                let foreign = ready_path.with_extension("foreign");
                fs::write(&foreign, b"foreign!").unwrap();
                fs::rename(foreign, &ready_path).unwrap();
                assert_eq!(
                    fs::read(ready_path.with_extension("alias")).unwrap(),
                    b"verified"
                );
            }
            _ => assert_eq!(result, Err(MediaError::File)),
        }
        assert!(store.finish_maintenance_file(&transition, result).is_none());
        assert!(
            store
                .automatic_jobs_after_at(id, None, now)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.begin_delivery(job, now).err(),
            Some(MediaError::Unavailable)
        );
        assert_eq!(
            store.ready_path(&media).exists(),
            matches!(
                interruption,
                Interruption::ShortAfterLink
                    | Interruption::ShortAfterFileRun
                    | Interruption::ReplaceAfterFileRun
            )
        );
        drop(transition);
        drop(store);
        let mut store = fixture.open();
        assert_eq!(
            store.pending_recovery_after(None).unwrap(),
            [(id, RecoveryTransition::Publication)]
        );
        assert!(
            store
                .automatic_jobs_after_at(id, None, now)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.begin_delivery(job, now).err(),
            Some(MediaError::Unavailable)
        );
    }
}
