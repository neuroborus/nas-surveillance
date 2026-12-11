use std::{
    fs,
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use nas_surveillance::{
    config::Settings,
    delivery::{
        DeliveryAdapter, DeliveryFailure, DeliveryLoop, DeliveryNotice, Dispatch, NoticeKind,
        NoticeOutcome, Operation, PartRequest, PayloadError, PayloadIo, PreparedPart,
        PreparedReader, PreviewFailure, Receipt, SendOutcome, SourceReader, SourceSpan,
        TransferPartId,
    },
    orchestrator::{ActorId, ControlOrigin, RouteId},
    storage::{EventPart, MediaError, MediaId, MediaJobId, MediaStorage},
};
use rusqlite::Connection;

const ROUTE: RouteId = RouteId(2001);
const OTHER: RouteId = RouteId(2002);
const ORIGIN: ControlOrigin = ControlOrigin {
    actor: Some(ActorId(1001)),
    route: Some(ROUTE),
};
const RETENTION: i64 = 30 * 86_400_000;
const WATCHDOG: Duration = Duration::from_secs(5);
const SPAN: SourceSpan = SourceSpan { start: 0, end: 4 };

struct Fixture {
    root: PathBuf,
    settings: Settings,
}

impl Fixture {
    fn new(routes: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "storage-delivery-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
        fs::create_dir_all(root.parent().unwrap()).unwrap();
        fs::create_dir(&root).unwrap();
        let settings = Settings::parse(
            &include_str!("../config.example.toml")
                .replace("/data/", &format!("{}/", root.display()))
                .replace("control = []", "control = [{ actor = 1001, route = 2001 }]")
                .replace("delivery_routes = []", routes)
                .replace(
                    "min_archive_free_bytes = 10000000000",
                    "min_archive_free_bytes = 1",
                )
                .replace(
                    "# max_archive_bytes = 50000000000",
                    "max_archive_bytes = 1048576",
                ),
        )
        .unwrap();
        Self { root, settings }
    }

    fn open(&self) -> MediaStorage {
        MediaStorage::open(&self.settings).unwrap()
    }

    fn db(&self) -> Connection {
        Connection::open(self.root.join("state/surveillance.db")).unwrap()
    }

    fn archive(&self, part: EventPart) -> PathBuf {
        self.root.join("recordings").join(part.archive_name())
    }

    fn preview_file(&self) -> PathBuf {
        let mut files = fs::read_dir(self.root.join("spool")).unwrap();
        let path = files.next().unwrap().unwrap().path();
        assert!(files.next().is_none());
        path
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn original(store: &mut MediaStorage, closed: i64) -> (EventPart, MediaId) {
    let part = store.start_incident(closed).unwrap();
    let media = store.begin_archive(part).unwrap();
    let mut grant = store.grow(media, 1, 4).unwrap();
    grant.output.as_mut().unwrap().write_all(b"clip").unwrap();
    drop(grant);
    store.publish(media, closed, &[]).unwrap();
    (part, media)
}

fn preview(store: &mut MediaStorage, part: EventPart, closed: i64) -> MediaId {
    let media = store.begin_preview(part.incident).unwrap();
    let mut grant = store.grow(media, 4, 0).unwrap();
    grant.source.write_all(b"clip").unwrap();
    drop(grant);
    store.publish(media, closed, &[]).unwrap();
    media
}

fn dispatch(store: &mut MediaStorage, job: MediaJobId, now: i64) -> Dispatch<Cursor<[u8; 4]>> {
    let mut prep = store.begin_delivery(job, now).unwrap();
    let description = prep
        .describe(SPAN, true, &mut Cursor::new(*b"clip"))
        .unwrap();
    store
        .record_delivery_part(&mut prep, description, now)
        .unwrap();
    let payload = prep.verify(SPAN, true, Cursor::new(*b"clip")).unwrap();
    store.dispatch_delivery(&mut prep, payload, now).unwrap()
}

fn receipt() -> SendOutcome {
    SendOutcome::Accepted(Receipt::new("synthetic-receipt".into()).unwrap())
}

fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + WATCHDOG;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "scheduler did not reach expected state"
        );
        thread::sleep(Duration::from_millis(2));
    }
}

struct Payload(Cursor<[u8; 4]>);

impl PayloadIo for Payload {
    fn read(&mut self, buf: &mut [u8], _: &Operation) -> io::Result<usize> {
        self.0.read(buf)
    }

    fn seek(&mut self, position: SeekFrom, _: &Operation) -> io::Result<u64> {
        self.0.seek(position)
    }
}

struct FakeAdapter {
    notices: Sender<DeliveryNotice>,
    sent: Sender<TransferPartId>,
    acknowledged: Option<RouteId>,
    blocked: Mutex<Option<(MediaJobId, Receiver<()>)>>,
}

impl DeliveryAdapter for FakeAdapter {
    type Payload = Payload;

    fn prepare(
        &self,
        mut source: SourceReader<'_>,
        _: PartRequest,
        _: u64,
        _: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        let mut bytes = [0; 4];
        source
            .read_exact(&mut bytes)
            .map_err(|_| PayloadError::Io)?;
        Ok(PreparedPart {
            source: SPAN,
            last: true,
            payload: Payload(Cursor::new(bytes)),
        })
    }

    fn send(
        &self,
        send: &mut Dispatch<PreparedReader<Payload>>,
        operation: &Operation,
    ) -> SendOutcome {
        let gate = {
            let mut blocked = self.blocked.lock().unwrap();
            if blocked
                .as_ref()
                .is_some_and(|(job, _)| *job == send.part().job)
            {
                blocked.take()
            } else {
                None
            }
        };
        self.sent.send(send.part()).unwrap();
        if let Some((_, gate)) = gate {
            while !operation.is_cancelled() {
                match gate.recv_timeout(Duration::from_millis(5)) {
                    Ok(()) => return receipt(),
                    Err(mpsc::RecvTimeoutError::Disconnected) => return SendOutcome::NotStarted,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
            return SendOutcome::NotStarted;
        }
        receipt()
    }

    fn notify(&self, notice: DeliveryNotice, _: &Operation) -> NoticeOutcome {
        self.notices.send(notice).unwrap();
        if Some(notice.route) == self.acknowledged {
            NoticeOutcome::Delivered
        } else {
            NoticeOutcome::RateLimited(Duration::from_secs(120))
        }
    }
}

type SchedulerRun = (
    Arc<Mutex<MediaStorage>>,
    nas_surveillance::delivery::DeliveryHandle,
    thread::JoinHandle<Result<(), MediaError>>,
    Receiver<DeliveryNotice>,
    Receiver<TransferPartId>,
);

fn run_scheduler(
    store: MediaStorage,
    clock: Arc<AtomicI64>,
    acknowledged: Option<RouteId>,
    blocked: Option<(MediaJobId, Receiver<()>)>,
) -> SchedulerRun {
    let store = Arc::new(Mutex::new(store));
    let (notices, notice_events) = mpsc::channel();
    let (sent, send_events) = mpsc::channel();
    let adapter = FakeAdapter {
        notices,
        sent,
        acknowledged,
        blocked: Mutex::new(blocked),
    };
    let scheduler = DeliveryLoop::with_clock(Arc::clone(&store), adapter, move || {
        Ok(clock.load(Ordering::Acquire))
    })
    .unwrap();
    let handle = scheduler.handle();
    let thread = thread::spawn(move || scheduler.run());
    (store, handle, thread, notice_events, send_events)
}

#[test]
fn producer_failure_survives_cleanup_and_acknowledges_each_destination_independently() {
    let fixture = Fixture::new("delivery_routes = [2001, 2002]");
    let time = now();
    let mut store = fixture.open();
    let (event, media) = original(&mut store, time);
    assert!(
        store
            .automatic_jobs_after_at(media, None, time)
            .unwrap()
            .is_empty()
    );
    store.fail_preview(event.incident).unwrap();
    assert_eq!(
        store
            .automatic_jobs_after_at(media, None, time)
            .unwrap()
            .len(),
        2
    );

    let job = store
        .automatic_jobs_after_at(media, None, time + RETENTION - 1)
        .unwrap()[0]
        .0;
    assert!(
        store
            .automatic_jobs_after_at(media, None, time + RETENTION)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.begin_delivery(job, time + RETENTION).err(),
        Some(MediaError::Unavailable)
    );
    assert_eq!(store.retire_at(media, time), Err(MediaError::Unavailable));
    let staging = store.start_incident(time).unwrap();
    let staged = store.begin_archive(staging).unwrap();
    assert_eq!(
        store.grow(staged, 1_048_573, 1).err(),
        Some(MediaError::Pressure)
    );
    assert!(store.maintain(time + RETENTION).unwrap().is_empty());
    assert!(!fixture.archive(event).exists());
    drop(store.grow(staged, 1_048_573, 1).unwrap());
    assert!(
        store
            .storage()
            .parts_after(event.incident, None)
            .unwrap()
            .is_empty()
    );
    drop(store);

    let store = fixture.open();
    for route in [ROUTE, OTHER] {
        assert_eq!(
            store
                .preview_failure_for(ORIGIN, event.incident, route)
                .unwrap(),
            Some(PreviewFailure::ProducerFailed)
        );
    }
    let clock = Arc::new(AtomicI64::new(time + RETENTION));
    let (store, handle, worker, notices, _sent) =
        run_scheduler(store, Arc::clone(&clock), Some(ROUTE), None);
    let mut producer = Vec::new();
    while producer.len() < 2 {
        let notice = notices.recv_timeout(WATCHDOG).unwrap();
        if let NoticeKind::Preview { incident, failure } = notice.kind {
            assert_eq!(
                (incident, failure),
                (event.incident, PreviewFailure::ProducerFailed)
            );
            producer.push(notice.route);
        }
    }
    assert!(producer.contains(&ROUTE) && producer.contains(&OTHER));
    handle.stop();
    worker.join().unwrap().unwrap();
    drop(store);

    clock.store(time + RETENTION + 120_001, Ordering::Release);
    let (store, handle, worker, notices, _sent) =
        run_scheduler(fixture.open(), clock, Some(OTHER), None);
    loop {
        let notice = notices.recv_timeout(WATCHDOG).unwrap();
        if matches!(notice.kind, NoticeKind::Preview { .. }) {
            assert_eq!(notice.route, OTHER);
            break;
        }
    }
    handle.stop();
    worker.join().unwrap().unwrap();
    drop(store);
}

#[test]
fn preview_job_outcomes_isolate_holds_and_retirement_preserves_acknowledged_failure() {
    let fixture = Fixture::new("delivery_routes = [2001, 2002]");
    let time = now();
    let mut store = fixture.open();
    let (event, media) = original(&mut store, time);
    let preview = preview(&mut store, event, time);
    let [(first, _), (second, _)] = store
        .automatic_jobs_after_at(preview, None, time)
        .unwrap()
        .try_into()
        .unwrap();
    let first_send = dispatch(&mut store, first, time);
    let part = first_send.part();
    store
        .finish_delivery(&first_send.complete(receipt(), time))
        .unwrap();
    let [(original, route)] = store
        .automatic_jobs_after_at(media, None, time)
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(route, ROUTE);

    let held = dispatch(&mut store, second, time);
    let held = held.complete(SendOutcome::Rejected, time);
    store.finish_delivery(&held).unwrap();
    assert!(!store.reclaim_preview(preview).unwrap());
    assert_eq!(
        store.retire_at(preview, time + RETENTION),
        Err(MediaError::Unavailable)
    );
    store.maintain(time + RETENTION - 1).unwrap();
    assert!(fixture.preview_file().is_file());

    let rejected = dispatch(&mut store, original, time).complete(SendOutcome::Rejected, time);
    store.finish_delivery(&rejected).unwrap();
    drop(rejected);
    drop(held);
    store.maintain(time).unwrap();
    assert!(fixture.preview_file().is_file());

    // Interrupt committed preview deletion after the durable intent and
    // replace the owned name before reopening.
    fixture
        .db()
        .execute(
            "UPDATE media SET preview_deleting = 1 WHERE automatic_preview = 1",
            [],
        )
        .unwrap();
    let path = fixture.preview_file();
    fs::remove_file(&path).unwrap();
    fs::write(&path, b"foreign").unwrap();
    drop(store);
    let store = fixture.open();
    assert_eq!(fs::read(&path).unwrap(), b"foreign");
    assert_eq!(
        store.delivery_receipt(part).unwrap().unwrap().as_str(),
        "synthetic-receipt"
    );

    let clock = Arc::new(AtomicI64::new(time));
    let (store, handle, worker, _notices, _sent) = run_scheduler(store, clock, Some(ROUTE), None);
    wait_for(|| {
        !store
            .lock()
            .unwrap()
            .delivery_status(original)
            .unwrap()
            .failure_notice_pending
    });
    handle.stop();
    worker.join().unwrap().unwrap();
    store
        .lock()
        .unwrap()
        .retire_at(media, time + RETENTION)
        .unwrap();
    drop(store);

    let store = fixture.open();
    assert_eq!(fs::read(path).unwrap(), b"foreign");
    assert!(
        store
            .storage()
            .parts_after(event.incident, None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.delivery_status(second).unwrap().failure,
        Some(DeliveryFailure::Rejected)
    );
    assert_eq!(
        store.delivery_status(original).unwrap().failure,
        Some(DeliveryFailure::Rejected)
    );
    assert!(
        !store
            .delivery_status(original)
            .unwrap()
            .failure_notice_pending
    );
    assert!(
        store
            .delivery_status(second)
            .unwrap()
            .failure_notice_pending
    );
}

#[test]
fn interrupted_dispatch_is_ineligible_until_recovered_and_reuses_its_part() {
    let fixture = Fixture::new("delivery_routes = [2001]");
    let time = now();
    let mut store = fixture.open();
    let (event, media) = original(&mut store, time);
    store.fail_preview(event.incident).unwrap();
    let job = store.automatic_jobs_after_at(media, None, time).unwrap()[0].0;
    let send = dispatch(&mut store, job, time);
    let part = send.part();
    drop(send);
    assert!(
        store
            .automatic_jobs_after_at(media, None, time)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.begin_delivery(job, time).err(),
        Some(MediaError::Unavailable)
    );
    drop(store);

    for _ in 0..2 {
        let store = fixture.open();
        let status = store.delivery_status(job).unwrap();
        let retry = status.retry_at_ms.unwrap();
        assert!(status.possible_duplicate && status.ambiguity_notice_pending);
        assert!(store.delivery_receipt(part).unwrap().is_none());
        assert!(
            store
                .automatic_jobs_after_at(media, None, retry - 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.automatic_jobs_after_at(media, None, retry).unwrap()[0].0,
            job
        );
    }
    let mut store = fixture.open();
    let retry = store.delivery_status(job).unwrap().retry_at_ms.unwrap();
    let prep = store.begin_delivery(job, retry).unwrap();
    assert_eq!(prep.next_part().unwrap().0, part);
}

#[test]
fn live_replay_crosses_failed_pages_while_preview_and_archive_workers_progress() {
    let fixture = Fixture::new("delivery_routes = [2001]");
    let time = now();
    let old = time - RETENTION + 10;
    let mut store = fixture.open();
    let (active, active_media) = original(&mut store, time);
    store.fail_preview(active.incident).unwrap();
    let active_job = store
        .automatic_jobs_after_at(active_media, None, time)
        .unwrap()[0]
        .0;
    let expired: Vec<_> = (0..33).map(|_| original(&mut store, old).0).collect();
    fixture
        .db()
        .execute(
            "UPDATE media SET output_identity = x'01'
         WHERE closed_ms = ? AND id != (SELECT max(id) FROM media)",
            [old],
        )
        .unwrap();
    let blocked_path = fixture.archive(expired[0]);
    let last_path = fixture.archive(*expired.last().unwrap());

    let clock = Arc::new(AtomicI64::new(time));
    let (release, before_receipt) = mpsc::channel();
    let (store, handle, worker, _notices, sent) = run_scheduler(
        store,
        Arc::clone(&clock),
        Some(ROUTE),
        Some((active_job, before_receipt)),
    );
    let active_part = sent.recv_timeout(WATCHDOG).unwrap();
    assert_eq!(active_part.job, active_job);
    let preview_job = {
        let mut store = store.lock().unwrap();
        let (part, _) = original(&mut store, time);
        let media = preview(&mut store, part, time);
        store.automatic_jobs_after_at(media, None, time).unwrap()[0].0
    };
    clock.store(old + RETENTION, Ordering::Release);
    handle.wake();
    assert_eq!(sent.recv_timeout(WATCHDOG).unwrap().job, preview_job);
    wait_for(|| !last_path.exists());
    assert!(blocked_path.is_file());
    {
        let store = store.lock().unwrap();
        assert!(store.delivery_receipt(active_part).unwrap().is_none());
        assert!(
            !store
                .delivery_status(active_job)
                .unwrap()
                .possible_duplicate
        );
    }
    release.send(()).unwrap();
    wait_for(|| {
        store
            .lock()
            .unwrap()
            .delivery_receipt(active_part)
            .unwrap()
            .is_some()
    });
    handle.stop();
    worker.join().unwrap().unwrap();
    drop(store);

    let store = fixture.open();
    let active_status = store.delivery_status(active_job).unwrap();
    assert!(active_status.confirmed);
    assert!(!active_status.possible_duplicate);
    assert!(!active_status.ambiguity_notice_pending);
    assert_eq!(
        store
            .delivery_receipt(active_part)
            .unwrap()
            .unwrap()
            .as_str(),
        "synthetic-receipt"
    );
    assert!(sent.try_iter().all(|part| part.job != active_job));
}

#[test]
fn aged_legacy_spool_reclaims_capacity_with_an_authorized_pending_destination() {
    let fixture = Fixture::new("delivery_routes = [2001]");
    let time = now();
    let mut store = fixture.open();
    let media = store.begin_spool(None).unwrap();
    let mut grant = store.grow(media, 4, 0).unwrap();
    grant.source.write_all(b"clip").unwrap();
    drop(grant);
    store.publish(media, time - RETENTION, &[ROUTE]).unwrap();
    let path = fixture.preview_file();
    drop(store);

    let mut store = fixture.open();
    let [(job, _)] = store
        .all_jobs_after_at(media, None, time - 1)
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(store.lease(job).err(), Some(MediaError::Unavailable));
    assert!(store.maintain(time).unwrap().is_empty());
    assert!(!path.exists());
    drop(store);

    let store = fixture.open();
    assert!(store.jobs_after(media, None).unwrap().is_empty());
    let used: i64 = fixture
        .db()
        .query_row("SELECT bytes FROM media_usage WHERE spool = 1", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(used, 0);
}

#[test]
fn public_automatic_and_combined_offers_agree_on_retry_time() {
    let fixture = Fixture::new("delivery_routes = [2001]");
    let time = now();
    let mut store = fixture.open();
    let (event, media) = original(&mut store, time);
    store.fail_preview(event.incident).unwrap();
    let job = store.jobs_after(media, None).unwrap()[0].0;
    let prep = store.begin_delivery(job, time).unwrap();
    store.fail_delivery_preparation(&prep, time).unwrap();
    drop(prep);

    assert!(store.jobs_after(media, None).unwrap().is_empty());
    let retry = store.delivery_status(job).unwrap().retry_at_ms.unwrap();
    for (time, expected) in [(retry - 1, vec![]), (retry, vec![(job, ROUTE)])] {
        assert_eq!(
            store.all_jobs_after_at(media, None, time).unwrap(),
            expected
        );
        assert_eq!(
            store.automatic_jobs_after_at(media, None, time).unwrap(),
            expected
        );
    }
}
