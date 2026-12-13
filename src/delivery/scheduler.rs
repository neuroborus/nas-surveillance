use super::{
    Dispatch, PartDescription, PayloadError, SendOutcome, SourceReader, SourceSpan, TransferPartId,
};
use crate::{
    orchestrator::RouteId,
    service::{Control, runtime::RuntimeError},
    storage::{
        AdmissionPass, DeliverySelection, FileCandidate, IncidentId, LOCK_WAIT, Maintenance,
        MediaError, MediaJobId, MediaProducer, MediaStorage, PendingSource, StorageError,
        TransferLane, TransferReservation, TransferSpool,
    },
};
use std::{
    io::{self, Read, Seek, SeekFrom},
    ops::{Deref, DerefMut},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const AUTOMATIC_WORKER: &str = "automatic-delivery";
const WRITER_RETRY_BACKOFF: Duration = Duration::from_secs(1);
const STORAGE_POLL: Duration = Duration::from_secs(1);
const SETTLE_RETRY: Duration = Duration::from_millis(20);
const WATCH_POLL: Duration = Duration::from_millis(20);
const SHUTDOWN_SETTLEMENT_GRACE: Duration = Duration::from_secs(1);

pub struct PreparedPart<P> {
    pub source: SourceSpan,
    pub last: bool,
    pub payload: P,
}

/// Describe the next ordinal using the previous committed span, or prepare
/// the same part described by a sealed manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartRequest {
    Describe {
        ordinal: u64,
        previous: Option<SourceSpan>,
    },
    Regenerate {
        part: TransferPartId,
        expected: PartDescription,
    },
}

/// An exclusively owned immutable payload. Each I/O call must use the
/// supplied operation to bound blocking and observe cancellation.
pub trait PayloadIo {
    fn read(&mut self, buf: &mut [u8], operation: &Operation) -> io::Result<usize>;
    fn seek(&mut self, position: SeekFrom, operation: &Operation) -> io::Result<u64>;
}

pub struct PreparedReader<P> {
    payload: P,
    operation: Arc<Operation>,
}

impl<P> Dispatch<PreparedReader<P>> {
    /// Access the adapter's immutable payload metadata during dispatch.
    pub fn prepared_payload(&self) -> &P {
        &self.payload.get_ref().payload
    }

    /// Bind the reader for its sole dispatch. The caller cancels this
    /// operation when the exchange stops and joins the borrowed reader.
    pub(crate) fn bind_send_reader(&mut self, operation: Arc<Operation>) {
        self.payload.get_mut().operation = operation;
    }
}

impl<P: PayloadIo> Read for PreparedReader<P> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.operation.check()?;
        self.payload.read(buf, &self.operation)
    }
}

impl<P: PayloadIo> Seek for PreparedReader<P> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.operation.check()?;
        self.payload.seek(position, &self.operation)
    }
}

/// The scheduler owns the source and dispatch handles. Each call must stop
/// all its work before returning. Use the operation deadline and cancellation
/// for I/O and waits, including waits that do not touch the bounded readers.
/// Check cancellation immediately before each external request. The check
/// includes media expiry for automatic media sends.
pub trait DeliveryAdapter: Send + Sync + 'static {
    /// An exclusively owned immutable reader. Keep at most one prepared
    /// payload per call, within the supplied byte ceiling.
    type Payload: PayloadIo;

    /// Consult local verification state when selecting work and retry times.
    fn route_verified(&self, _route: RouteId) -> bool {
        true
    }

    /// Bind any adapter-specific route verification before opening a source
    /// or sending a notice. Storage independently enforces the allowlist.
    /// Media admission calls this under the storage lock, so it must only
    /// inspect and bind local verification state.
    fn bind_route(&self, _route: RouteId, _operation: &Arc<Operation>) -> bool {
        true
    }

    /// Check the proof bound to this attempt. An on-time receipt may be
    /// settled after the attempt deadline while its route proof is current.
    fn route_bound(&self, _route: RouteId, _operation: &Operation) -> bool {
        true
    }

    fn prepare(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        operation: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError>;

    /// The checked spool used for admission before a durable preparation attempt.
    fn shared_transfer_spool(&self) -> Option<&TransferSpool> {
        None
    }

    /// Check whether the exact leased source already satisfies the send contract.
    fn prepare_direct(
        &self,
        _source: SourceReader<'_>,
        _request: PartRequest,
        _video_max_bytes: u64,
    ) -> Option<PreparedPart<Self::Payload>> {
        None
    }

    /// Prepare one part using the reservation held by the delivery worker.
    fn prepare_reserved(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        operation: &Operation,
        _reservation: &TransferReservation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        self.prepare(source, request, video_max_bytes, operation)
    }

    /// Return `SendOutcome::NotStarted` when cancellation stopped the operation
    /// before it started an outbound request for the part.
    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Self::Payload>>,
        operation: &Operation,
    ) -> SendOutcome;

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> NoticeOutcome;
}

/// Explicit local verification required by the checked archive runtime.
/// These methods run under the store mutex and must use bounded local state.
pub trait CheckedDeliveryAdapter: DeliveryAdapter {
    fn verify_route(&self, route: RouteId) -> bool;
    fn bind_attempt(&self, route: RouteId, operation: &Arc<Operation>) -> bool;
    fn verify_attempt(&self, route: RouteId, operation: &Operation) -> bool;
}

pub(crate) struct Checked<A>(A);

impl<A: CheckedDeliveryAdapter> DeliveryAdapter for Checked<A> {
    type Payload = A::Payload;

    fn route_verified(&self, route: RouteId) -> bool {
        self.0.verify_route(route)
    }

    fn bind_route(&self, route: RouteId, operation: &Arc<Operation>) -> bool {
        self.0.bind_attempt(route, operation)
    }

    fn route_bound(&self, route: RouteId, operation: &Operation) -> bool {
        self.0.verify_attempt(route, operation)
    }

    fn prepare(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        operation: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        self.0.prepare(source, request, video_max_bytes, operation)
    }

    fn shared_transfer_spool(&self) -> Option<&TransferSpool> {
        self.0.shared_transfer_spool()
    }

    fn prepare_direct(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
    ) -> Option<PreparedPart<Self::Payload>> {
        self.0.prepare_direct(source, request, video_max_bytes)
    }

    fn prepare_reserved(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        operation: &Operation,
        reservation: &TransferReservation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        self.0
            .prepare_reserved(source, request, video_max_bytes, operation, reservation)
    }

    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Self::Payload>>,
        operation: &Operation,
    ) -> SendOutcome {
        self.0.send(dispatch, operation)
    }

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> NoticeOutcome {
        self.0.notify(notice, operation)
    }
}

impl<A: CheckedDeliveryAdapter> DeliveryLoop<Checked<A>> {
    pub(crate) fn checked(storage: SharedStorage, adapter: A) -> Result<Self, MediaError> {
        // Checked startup replay restores the notice retry before dispatch.
        Self::attach_adapter(storage, Checked(adapter), MediaStorage::delivery_now, false)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryNotice {
    pub route: RouteId,
    pub kind: NoticeKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeKind {
    Job {
        job: MediaJobId,
        failure: Option<super::DeliveryFailure>,
        possible_duplicate: bool,
    },
    Preview {
        incident: IncidentId,
        failure: PreviewFailure,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreviewFailure {
    ProducerFailed,
    Unrecoverable,
    Revoked,
}

impl PreviewFailure {
    pub(crate) fn storage_reason(self) -> &'static str {
        match self {
            Self::ProducerFailed => "producer_failed",
            Self::Unrecoverable => "unrecoverable",
            Self::Revoked => "revoked",
        }
    }
}

pub enum NoticeOutcome {
    Delivered,
    /// The request may have been accepted. Settle without replay.
    Ambiguous,
    /// The request did not start or was rejected without acceptance.
    Retry,
    RateLimited(Duration),
}

/// An absolute monotonic deadline shared by preparation and send. Adapters
/// must interrupt their waits on cancellation or deadline and join any work
/// they started before returning.
pub struct Operation {
    deadline: Instant,
    media_expiry: Option<(i64, Arc<Clock>)>,
    cancellation: Mutex<Cancellation>,
    changed: Condvar,
    notified: tokio::sync::Notify,
    watch: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

#[derive(Default)]
struct Cancellation {
    requested: bool,
    reader: Weak<Operation>,
}

impl Operation {
    pub(crate) fn new(deadline: Instant, media_expiry: Option<(i64, Arc<Clock>)>) -> Self {
        Self {
            deadline,
            media_expiry,
            cancellation: Mutex::default(),
            changed: Condvar::new(),
            notified: tokio::sync::Notify::new(),
            watch: None,
        }
    }

    /// Watch an external lease or authority that cannot signal this operation.
    pub(crate) fn watching(
        deadline: Instant,
        cancelled: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            watch: Some(Arc::new(cancelled)),
            ..Self::new(deadline, None)
        }
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub fn is_cancelled(&self) -> bool {
        self.attempt_cancelled()
            || self.media_expired()
            || self.watch.as_ref().is_some_and(|cancelled| cancelled())
    }

    fn attempt_cancelled(&self) -> bool {
        Instant::now() >= self.deadline || self.cancellation_requested()
    }

    fn media_expired(&self) -> bool {
        self.media_expiry
            .as_ref()
            .is_some_and(|(expiry, clock)| !clock().is_ok_and(|now| now < *expiry))
    }

    fn cancellation_requested(&self) -> bool {
        self.cancellation.lock().unwrap().requested
    }

    pub(crate) fn check(&self) -> io::Result<()> {
        if self.is_cancelled() {
            Err(io::ErrorKind::TimedOut.into())
        } else {
            Ok(())
        }
    }

    /// Wait until cancellation or deadline without polling a media reader.
    pub fn wait_cancelled(&self) {
        while !self.is_cancelled() {
            let wait = self.wait_bound();
            drop(
                self.changed
                    .wait_timeout_while(self.cancellation.lock().unwrap(), wait, |state| {
                        !state.requested
                    })
                    .unwrap(),
            );
        }
    }

    pub(crate) async fn cancelled(&self) {
        loop {
            let notified = self.notified.notified();
            if self.is_cancelled() {
                return;
            }
            let _ = tokio::time::timeout(self.wait_bound(), notified).await;
        }
    }

    fn wait_bound(&self) -> Duration {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if self.watch.is_some() {
            return remaining.min(WATCH_POLL);
        }
        match &self.media_expiry {
            Some((expiry, clock)) => remaining
                .min(Duration::from_millis(
                    clock().map_or(0, |now| expiry.saturating_sub(now).max(0)) as u64,
                ))
                .min(STORAGE_POLL),
            None => remaining,
        }
    }

    /// A send can stop its active read after an early response without
    /// cancelling the scheduler's attempt or discarding a valid rejection.
    pub(crate) fn send_reader_operation(&self) -> Arc<Self> {
        let reader = Arc::new(Self {
            watch: self.watch.clone(),
            ..Self::new(self.deadline, self.media_expiry.clone())
        });
        let mut state = self.cancellation.lock().unwrap();
        if state.requested {
            reader.cancel();
        }
        state.reader = Arc::downgrade(&reader);
        reader
    }

    pub(crate) fn cancel(&self) {
        let mut state = self.cancellation.lock().unwrap();
        state.requested = true;
        if let Some(reader) = state.reader.upgrade() {
            reader.cancel();
        }
        self.changed.notify_all();
        self.notified.notify_waiters();
    }
}

#[derive(Default)]
pub(crate) struct DeliverySignal {
    state: Mutex<SignalState>,
    changed: Condvar,
    capacity_released: AtomicBool,
}

#[derive(Default)]
struct SignalState {
    wake: bool,
    shutdown_deadline: Option<Instant>,
    operations: Vec<(RouteId, Weak<Operation>)>,
}

impl DeliverySignal {
    pub(crate) fn wake(&self) {
        self.state.lock().unwrap().wake = true;
        self.changed.notify_one();
    }

    pub(crate) fn capacity_released(&self) {
        self.capacity_released.store(true, Ordering::Release);
        self.wake();
    }

    fn register(&self, route: RouteId, operation: &Arc<Operation>) {
        let mut state = self.state.lock().unwrap();
        state
            .operations
            .retain(|(_, operation)| operation.strong_count() > 0);
        state.operations.push((route, Arc::downgrade(operation)));
    }

    pub(crate) fn revoke(&self, allowed: &[RouteId]) {
        let state = self.state.lock().unwrap();
        for (route, operation) in &state.operations {
            if !allowed.contains(route)
                && let Some(operation) = operation.upgrade()
            {
                operation.cancel();
            }
        }
    }

    fn stop(&self) {
        let mut state = self.state.lock().unwrap();
        state
            .shutdown_deadline
            .get_or_insert_with(|| Instant::now() + SHUTDOWN_SETTLEMENT_GRACE);
        for (_, operation) in &state.operations {
            if let Some(operation) = operation.upgrade() {
                operation.cancel();
            }
        }
        self.changed.notify_one();
    }

    fn wait(&self, interval: Duration) {
        let state = self.state.lock().unwrap();
        let (mut state, _) = self
            .changed
            .wait_timeout_while(state, interval, |state| {
                !state.wake && state.shutdown_deadline.is_none()
            })
            .unwrap();
        state.wake = false;
    }

    fn stopped(&self) -> bool {
        self.state.lock().unwrap().shutdown_deadline.is_some()
    }

    fn retry_settlement(&self, during_shutdown: bool) -> bool {
        self.state
            .lock()
            .unwrap()
            .shutdown_deadline
            .is_none_or(|deadline| during_shutdown && Instant::now() < deadline)
    }
}

#[derive(Clone)]
pub struct DeliveryHandle(Weak<DeliverySignal>);

impl DeliveryHandle {
    /// Wake after an external storage or readiness change.
    pub fn wake(&self) {
        if let Some(signal) = self.0.upgrade() {
            signal.wake();
        }
    }

    pub fn stop(&self) {
        if let Some(signal) = self.0.upgrade() {
            signal.stop();
        }
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.0.upgrade().is_none_or(|signal| signal.stopped())
    }

    pub(crate) fn is_active(&self) -> bool {
        self.0.strong_count() != 0
    }
}

type Clock = dyn Fn() -> Result<i64, MediaError> + Send + Sync;
type SharedStorage = Arc<Mutex<MediaStorage>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checkpoint {
    #[cfg(test)]
    SchedulerUnwound,
    #[cfg(test)]
    WorkerSpawned,
    BeforeManifest,
    BeforeDispatch,
    BeforeReceipt,
    AfterCommitDecision,
    ReceiptBusy,
    DispatchOutcomeBusy,
    BeforeWorkspace,
    AfterWorkspace,
    WorkspaceAdmissionBusy,
    BeforeDirectAdmission,
    DirectAdmissionBusy,
    AfterMarker,
    BeforeNoticeBind,
    BeforeNotice,
    AfterNoticeDispatch,
    AfterNoticeOutcome,
    NoticeRetryBusy,
    Busy,
}

struct WorkerContext<A> {
    adapter: A,
    storage: SharedStorage,
    failure: SchedulerFailure,
    signal: Arc<DeliverySignal>,
    clock: Arc<Clock>,
    #[cfg(test)]
    hook: Option<Box<dyn Fn(Checkpoint) + Send + Sync>>,
}

#[derive(Clone, Copy)]
enum Work {
    Preview(MediaJobId),
    Archive(MediaJobId),
    Notice(DeliveryNotice),
}

impl Work {
    fn transfer_lane(self) -> Option<TransferLane> {
        match self {
            Self::Preview(_) => Some(TransferLane::Preview),
            Self::Archive(_) => Some(TransferLane::Archive),
            Self::Notice(_) => None,
        }
    }
}

struct Worker {
    panic_reported: Arc<AtomicBool>,
    work: Work,
    operation: Arc<Operation>,
    done: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), MediaError>>,
}

struct FileWorker {
    writer_round_end: bool,
    done: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), MediaError>>,
}

#[derive(Default)]
struct SchedulerFailure {
    owner: OnceLock<Control>,
    panic_reported: AtomicBool,
}

impl SchedulerFailure {
    fn lock<'a>(&'a self, storage: &'a SharedStorage) -> Result<DeliveryStorage<'a>, MediaError> {
        DeliveryStorage::lock(storage, self.owner.get(), &self.panic_reported, "delivery")
    }

    fn report_panic(&self, owner: &Control) {
        if !self.panic_reported.swap(true, Ordering::Relaxed) {
            owner.record_runtime_failure(RuntimeError::WorkerStopped("delivery"));
        }
    }
}

struct DeliveryStorage<'a> {
    guard: MutexGuard<'a, MediaStorage>,
    owner: Option<&'a Control>,
    panic_reported: &'a AtomicBool,
    lane: &'static str,
}

impl<'a> DeliveryStorage<'a> {
    fn lock(
        storage: &'a SharedStorage,
        owner: Option<&'a Control>,
        panic_reported: &'a AtomicBool,
        lane: &'static str,
    ) -> Result<Self, MediaError> {
        Ok(Self {
            guard: lock(storage)?,
            owner,
            panic_reported,
            lane,
        })
    }
}

impl Deref for DeliveryStorage<'_> {
    type Target = MediaStorage;

    fn deref(&self) -> &MediaStorage {
        &self.guard
    }
}

impl DerefMut for DeliveryStorage<'_> {
    fn deref_mut(&mut self) -> &mut MediaStorage {
        &mut self.guard
    }
}

impl Drop for DeliveryStorage<'_> {
    fn drop(&mut self) {
        // Publish the origin before another lane can observe the poisoned store.
        if thread::panicking()
            && let Some(owner) = self.owner
            && !self.panic_reported.swap(true, Ordering::Relaxed)
        {
            owner.record_runtime_failure(RuntimeError::WorkerStopped(self.lane));
        }
    }
}

/// Owns automatic send admission independently of recording and control.
/// Share the existing storage owner with the recorder. Adapter work runs on
/// bounded worker threads with no storage lock held.
pub struct DeliveryLoop<A> {
    context: Arc<WorkerContext<A>>,
    workers: Vec<Worker>,
    archive_workers: usize,
    attempt_timeout: Duration,
    file_worker: Option<FileWorker>,
    maintenance_next: usize,
    maintenance_db_next: usize,
    writer_retry_after: Option<Instant>,
    maintenance_pending: [bool; Maintenance::ALL.len()],
    preview_selection: Option<AdmissionPass>,
    archive_selection: Option<AdmissionPass>,
    notice_first: bool,
    workspace_retry: [Option<Instant>; 2],
}

impl<A: DeliveryAdapter> DeliveryLoop<A> {
    pub fn new(storage: SharedStorage, adapter: A) -> Result<Self, MediaError> {
        Self::with_clock(storage, adapter, MediaStorage::delivery_now)
    }

    /// Use a supplied UTC millisecond clock for policy and retries.
    pub fn with_clock(
        storage: SharedStorage,
        adapter: A,
        clock: impl Fn() -> Result<i64, MediaError> + Send + Sync + 'static,
    ) -> Result<Self, MediaError> {
        Self::attach_adapter(storage, adapter, clock, true)
    }

    fn attach_adapter(
        storage: SharedStorage,
        adapter: A,
        clock: impl Fn() -> Result<i64, MediaError> + Send + Sync + 'static,
        recover_notice: bool,
    ) -> Result<Self, MediaError> {
        if let Some(spool) = adapter.shared_transfer_spool() {
            if !spool.shares_owner(&*lock(&storage)?) {
                return Err(MediaError::Unavailable);
            }
            spool.protect_shared_workspace()?;
        }
        Self::attach(storage, adapter, clock, recover_notice)
    }

    /// Run until stopped. Shutdown cancels and joins workers before returning.
    pub fn run(self) -> Result<(), MediaError> {
        self.run_until(Self::tick, None)
    }

    pub(crate) fn run_owned(self, control: Control) {
        let _ = self.run_until(Self::tick, Some(control));
    }

    pub(crate) fn tick(&mut self) -> Result<Duration, MediaError> {
        self.reap()?;
        let (now, more) = self.maintenance_turn()?;
        let retry = {
            let store = self.context.failure.lock(&self.context.storage)?;
            for worker in &self.workers {
                let terminal = match worker.work {
                    Work::Preview(job) | Work::Archive(job) => store.delivery_terminal(job)?,
                    Work::Notice(notice) => !store.notice_authorized(notice.route),
                };
                if terminal || worker.operation.is_cancelled() {
                    worker.operation.cancel();
                }
            }
            store.next_delivery_wake(now, |route| self.context.adapter.route_verified(route))?
        };

        let previews = self
            .workers
            .iter()
            .filter(|worker| matches!(worker.work, Work::Preview(_)))
            .count();
        let free = self
            .archive_workers
            .saturating_sub(self.workers.len() - previews);
        let preview_due = self.workspace_due(TransferLane::Preview);
        let jobs = self
            .context
            .failure
            .lock(&self.context.storage)?
            .select_delivery(
                true,
                previews,
                usize::from(preview_due),
                now,
                &mut self.preview_selection,
                |route| self.context.adapter.route_verified(route),
            )?;
        let preview_started = match jobs.first() {
            Some(&job) => self.start_media(Work::Preview(job), job)?,
            None => false,
        };
        let more_previews =
            preview_due && previews == 0 && !preview_started && self.preview_selection.is_some();
        let more_archives = free > 0 && self.fill_archive_slots(free, now)?;
        let storage_wait = retry.map(|at| Duration::from_millis(at.saturating_sub(now) as u64));
        let deadline_wait = self
            .workers
            .iter()
            .filter(|worker| !worker.operation.is_cancelled())
            .map(|worker| {
                worker
                    .operation
                    .deadline()
                    .saturating_duration_since(Instant::now())
            })
            .min();
        Ok(if more || more_previews || more_archives {
            Duration::ZERO
        } else {
            let writer_wait = self
                .writer_retry_after
                .and_then(|retry| retry.checked_duration_since(Instant::now()));
            [storage_wait, deadline_wait, writer_wait]
                .into_iter()
                .chain(self.workspace_retry.iter().map(|retry| {
                    retry.and_then(|retry| retry.checked_duration_since(Instant::now()))
                }))
                .flatten()
                .fold(STORAGE_POLL, Duration::min)
        })
    }

    fn fill_archive_slots(&mut self, free: usize, now: i64) -> Result<bool, MediaError> {
        let archive_due = self.workspace_due(TransferLane::Archive);
        let (jobs, notice) = {
            let store = self.context.failure.lock(&self.context.storage)?;
            let notice = if self
                .workers
                .iter()
                .any(|worker| matches!(worker.work, Work::Notice(_)))
            {
                None
            } else {
                store.select_notice(now, |route| self.context.adapter.route_verified(route))?
            };
            let running = self
                .workers
                .iter()
                .filter(|worker| matches!(worker.work, Work::Archive(_)))
                .count();
            let media_slots = (free - usize::from(notice.is_some() && self.notice_first))
                * usize::from(archive_due);
            (
                store.select_delivery(
                    false,
                    running,
                    media_slots,
                    now,
                    &mut self.archive_selection,
                    |route| self.context.adapter.route_verified(route),
                )?,
                notice,
            )
        };
        let mut available = free;
        let mut notice = notice;
        if self.notice_first
            && let Some(next) = notice.take()
            && self.start_notice(next)?
        {
            self.notice_first = false;
            available -= 1;
        }
        for job in jobs {
            if available == 0 {
                break;
            }
            if self.start_media(Work::Archive(job), job)? {
                available -= 1;
                self.notice_first = true;
            }
        }
        if let Some(next) = notice.filter(|_| available > 0)
            && self.start_notice(next)?
        {
            self.notice_first = false;
            available -= 1;
        }
        Ok(archive_due && available > 0 && self.archive_selection.is_some())
    }

    fn workspace_due(&self, lane: TransferLane) -> bool {
        self.workspace_retry[lane.index()].is_none_or(|retry| Instant::now() >= retry)
    }

    fn start_media(&mut self, work: Work, job: MediaJobId) -> Result<bool, MediaError> {
        let selection = self
            .context
            .failure
            .lock(&self.context.storage)?
            .select_delivery_input(
                job,
                (self.context.clock)()?,
                Instant::now() + self.attempt_timeout,
            );
        let selection = match selection {
            Ok(selection) => selection,
            Err(MediaError::Unavailable) => return Ok(false),
            Err(error) => return Err(error),
        };
        let route = selection.route();
        let operation = Arc::new(Operation::new(
            selection.deadline(),
            Some((selection.expires_ms(), Arc::clone(&self.context.clock))),
        ));
        if !self.context.adapter.bind_route(route, &operation) {
            return Ok(false);
        }
        if self.context.adapter.shared_transfer_spool().is_none()
            && !selection.is_recorder_archive()
        {
            let (attempt, deadline) = {
                let mut store = self.context.failure.lock(&self.context.storage)?;
                match store.admit_selected_delivery(&selection, (self.context.clock)()?, |tx| {
                    if self.context.stopping(&operation) {
                        return Err(MediaError::Unavailable);
                    }
                    self.context.commit_verified(route, &operation, tx)
                }) {
                    Ok(admitted) => admitted,
                    Err(MediaError::Unavailable) => return Ok(false),
                    Err(error) => return Err(error),
                }
            };
            let pending = selection.into_pending(attempt, deadline);
            return self.spawn(work, route, operation, move |context, operation| {
                context.deliver(pending, operation, None, None)
            });
        }
        let lane = work.transfer_lane().expect("media lane");
        self.spawn(work, route, operation, move |context, operation| {
            context.deliver_selected(selection, lane, operation)
        })
    }

    fn start_notice(&mut self, notice: DeliveryNotice) -> Result<bool, MediaError> {
        self.context.checkpoint_hook(Checkpoint::BeforeNoticeBind);
        self.spawn(
            Work::Notice(notice),
            notice.route,
            Arc::new(Operation::new(Instant::now() + self.attempt_timeout, None)),
            move |context, operation| context.notify(notice, operation),
        )
    }

    fn spawn(
        &mut self,
        work: Work,
        route: RouteId,
        operation: Arc<Operation>,
        body: impl FnOnce(&DeliveryWorker<'_, A>, &Arc<Operation>) -> Result<(), MediaError>
        + Send
        + 'static,
    ) -> Result<bool, MediaError> {
        // Bind notices and register operations under the policy lock, so a
        // concurrent allowlist change can always cancel admitted work.
        {
            let store = self.context.failure.lock(&self.context.storage)?;
            let authorized = store.notice_authorized(route);
            match work {
                Work::Notice(_) => {
                    if !authorized || !self.context.adapter.bind_route(route, &operation) {
                        return Ok(false);
                    }
                }
                Work::Preview(job) | Work::Archive(job) => {
                    if !authorized || store.delivery_terminal(job)? {
                        // The attempt already exists. The worker must settle it.
                        operation.cancel();
                    }
                }
            }
            self.context.signal.register(route, &operation);
            if self.context.signal.stopped() {
                operation.cancel();
            }
            if matches!(work, Work::Notice(_)) && operation.is_cancelled() {
                return Ok(false);
            }
        }
        let done = Arc::new(AtomicBool::new(false));
        let context = Arc::clone(&self.context);
        let control = Arc::clone(&operation);
        let completion = Arc::clone(&done);
        let panic_reported = Arc::new(AtomicBool::new(false));
        let reported = Arc::clone(&panic_reported);
        let thread = thread::Builder::new()
            .name(AUTOMATIC_WORKER.into())
            .spawn(move || {
                let _signal = WorkerExit {
                    signal: &context.signal,
                    done: &completion,
                };
                let worker = DeliveryWorker {
                    context: &context,
                    panic_reported: &reported,
                };
                body(&worker, &control)
            })?;
        self.workers.push(Worker {
            panic_reported,
            work,
            operation,
            done,
            thread,
        });
        #[cfg(test)]
        self.context.checkpoint_hook(Checkpoint::WorkerSpawned);
        Ok(true)
    }

    fn reap(&mut self) -> Result<(), MediaError> {
        let mut index = 0;
        while index < self.workers.len() {
            if self.workers[index].done.load(Ordering::Acquire) {
                let worker = self.workers.swap_remove(index);
                let lane = worker.work.transfer_lane();
                match (join(worker), lane) {
                    (Err(MediaError::Pressure), Some(lane)) => {
                        self.workspace_retry[lane.index()] = Some(Instant::now() + STORAGE_POLL);
                    }
                    (result, _) => result?,
                }
            } else {
                index += 1;
            }
        }
        Ok(())
    }
}

impl DeliveryLoop<()> {
    pub(crate) fn maintenance_only(storage: SharedStorage) -> Result<Self, MediaError> {
        Self::attach(storage, (), MediaStorage::delivery_now, false)
    }

    pub(crate) fn run_maintenance(self, control: Control) {
        let _ = self.run_until(
            |scheduler| {
                let (_, more) = scheduler.maintenance_turn()?;
                Ok(if more { Duration::ZERO } else { STORAGE_POLL })
            },
            Some(control),
        );
    }
}

impl<A> DeliveryLoop<A> {
    fn attach(
        storage: SharedStorage,
        adapter: A,
        clock: impl Fn() -> Result<i64, MediaError> + Send + Sync + 'static,
        recover_notice: bool,
    ) -> Result<Self, MediaError> {
        let signal = Arc::new(DeliverySignal::default());
        let (archive_workers, attempt_timeout) =
            MediaStorage::attach_delivery(&storage, &signal, recover_notice)?;
        Ok(Self {
            context: Arc::new(WorkerContext {
                adapter,
                storage,
                failure: SchedulerFailure::default(),
                signal,
                clock: Arc::new(clock),
                #[cfg(test)]
                hook: None,
            }),
            workers: Vec::new(),
            archive_workers,
            attempt_timeout,
            file_worker: None,
            maintenance_next: 0,
            maintenance_db_next: 0,
            writer_retry_after: None,
            maintenance_pending: [true; Maintenance::ALL.len()],
            preview_selection: None,
            archive_selection: None,
            notice_first: false,
            workspace_retry: [None; 2],
        })
    }

    #[cfg(test)]
    pub(crate) fn set_checkpoint_hook(
        &mut self,
        hook: impl Fn(Checkpoint) + Send + Sync + 'static,
    ) {
        Arc::get_mut(&mut self.context)
            .expect("no workers yet")
            .hook = Some(Box::new(hook));
    }

    pub fn handle(&self) -> DeliveryHandle {
        DeliveryHandle(Arc::downgrade(&self.context.signal))
    }

    fn run_until(
        mut self,
        tick: impl Fn(&mut Self) -> Result<Duration, MediaError>,
        owner: Option<Control>,
    ) -> Result<(), MediaError> {
        if let Some(owner) = &owner {
            let _ = self.context.failure.owner.set(owner.clone());
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            while !self.context.signal.stopped() {
                let wait = match tick(&mut self) {
                    Ok(wait) => wait,
                    Err(MediaError::State(StorageError::Busy)) => SETTLE_RETRY,
                    Err(error) => return Err(error),
                };
                self.context.signal.wait(wait);
            }
            Ok(())
        }));
        #[cfg(test)]
        if result.is_err()
            && let Some(hook) = &self.context.hook
        {
            hook(Checkpoint::SchedulerUnwound);
        }
        if let Some(owner) = owner {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => owner.fail_runtime(RuntimeError::Delivery(error)),
                Err(_) => {
                    self.context.failure.report_panic(&owner);
                    owner.request_shutdown();
                }
            }
            return self.stop_workers(|error| owner.record_cleanup(RuntimeError::Delivery(error)));
        }
        match result {
            Ok(Ok(())) => self.stop_workers(|_| {}),
            Ok(Err(error)) => Err(error),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    fn maintenance_turn(&mut self) -> Result<(i64, bool), MediaError> {
        if self
            .file_worker
            .as_ref()
            .is_some_and(|worker| worker.done.load(Ordering::Acquire))
        {
            self.join_file_worker()?;
        }
        let now = (self.context.clock)()?;
        let context = self.context.clone();
        let mut store = context.failure.lock(&context.storage)?;
        let more = self.maintain(&mut store, now)?;
        Ok((now, more))
    }

    fn maintain(&mut self, store: &mut MediaStorage, now: i64) -> Result<bool, MediaError> {
        let count = Maintenance::ALL.len();
        if self
            .context
            .signal
            .capacity_released
            .swap(false, Ordering::AcqRel)
        {
            self.writer_retry_after = None;
            self.workspace_retry = [None; 2];
        }
        let writers_due = store.writer_retries_enabled()
            && self
                .writer_retry_after
                .is_none_or(|retry| Instant::now() >= retry);
        let eligible = |index: usize, file_busy: bool| {
            let category = Maintenance::ALL[index];
            (!file_busy || !category.uses_files())
                && (!matches!(category, Maintenance::Writers) || writers_due)
        };
        let file_busy = self.file_worker.is_some();
        let cursor = if file_busy {
            &mut self.maintenance_db_next
        } else {
            &mut self.maintenance_next
        };
        let next = (0..count)
            .map(|offset| (*cursor + offset) % count)
            .find(|&index| self.maintenance_pending[index] && eligible(index, file_busy));
        if let Some(index) = next {
            let category = Maintenance::ALL[index];
            let (more, files) = store.delivery_maintenance(category, now)?;
            self.maintenance_pending[index] = more;
            let writer_round_end = matches!(category, Maintenance::Writers) && !more;
            *cursor = (index + 1) % count;
            if !files.is_empty() {
                // Database-only turns must not move the cursor past file work.
                self.maintenance_db_next = *cursor;
                self.start_file_worker(files, now, writer_round_end)?;
            } else if writer_round_end {
                self.writer_retry_after = Some(Instant::now() + WRITER_RETRY_BACKOFF);
            }
        }
        let file_busy = self.file_worker.is_some();
        let more =
            (0..count).any(|index| self.maintenance_pending[index] && eligible(index, file_busy));
        if !more {
            for index in (0..count).filter(|&index| {
                matches!(Maintenance::ALL[index], Maintenance::Writers)
                    || eligible(index, file_busy)
            }) {
                self.maintenance_pending[index] = true;
            }
        }
        Ok(more)
    }

    fn start_file_worker(
        &mut self,
        files: Vec<FileCandidate>,
        now: i64,
        writer_round_end: bool,
    ) -> Result<(), MediaError> {
        let storage = Arc::clone(&self.context.storage);
        let signal = Arc::clone(&self.context.signal);
        let clock = Arc::clone(&self.context.clock);
        let done = Arc::new(AtomicBool::new(false));
        let completion = Arc::clone(&done);
        let thread = thread::Builder::new()
            .name("media-maintenance".into())
            .spawn(move || {
                let _exit = WorkerExit {
                    signal: &signal,
                    done: &completion,
                };
                MediaProducer::new(&storage)
                    .run_maintenance_files(files, now, &|| clock(), || signal.stopped())
            })?;
        self.file_worker = Some(FileWorker {
            writer_round_end,
            done,
            thread,
        });
        Ok(())
    }

    fn stop_workers(&mut self, mut report: impl FnMut(MediaError)) -> Result<(), MediaError> {
        self.context.signal.stop();
        let mut result = Ok(());
        for worker in self.workers.drain(..) {
            if let Err(error) = join(worker)
                && error != MediaError::Pressure
            {
                report(error);
                result = Err(error);
            }
        }
        let file_result = match self.join_file_worker() {
            Err(MediaError::Pressure) => Ok(()),
            result => result.inspect_err(|error| report(*error)),
        };
        result.and(file_result)
    }

    fn join_file_worker(&mut self) -> Result<(), MediaError> {
        match self.file_worker.take() {
            Some(worker) => {
                let result = worker.thread.join().unwrap_or(Err(MediaError::Unavailable));
                if worker.writer_round_end {
                    self.writer_retry_after = Some(Instant::now() + WRITER_RETRY_BACKOFF);
                }
                result
            }
            None => Ok(()),
        }
    }
}

impl<A> Drop for DeliveryLoop<A> {
    fn drop(&mut self) {
        let _ = self.stop_workers(|_| {});
    }
}

fn join(worker: Worker) -> Result<(), MediaError> {
    match worker.thread.join() {
        Ok(result) => result,
        // A panic while holding storage was recorded before the mutex unlocked.
        Err(_) if worker.panic_reported.load(Ordering::Relaxed) => Ok(()),
        Err(_) => Err(MediaError::Unavailable),
    }
}

struct WorkerExit<'a> {
    signal: &'a DeliverySignal,
    done: &'a AtomicBool,
}

impl Drop for WorkerExit<'_> {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Release);
        self.signal.wake();
    }
}

fn lock(storage: &SharedStorage) -> Result<MutexGuard<'_, MediaStorage>, MediaError> {
    storage.lock().map_err(|_| MediaError::Unavailable)
}

struct DeliveryWorker<'a, A> {
    context: &'a WorkerContext<A>,
    panic_reported: &'a AtomicBool,
}

impl<A> Deref for DeliveryWorker<'_, A> {
    type Target = WorkerContext<A>;

    fn deref(&self) -> &Self::Target {
        self.context
    }
}

impl<A: DeliveryAdapter> DeliveryWorker<'_, A> {
    fn lock_storage(&self) -> Result<DeliveryStorage<'_>, MediaError> {
        DeliveryStorage::lock(
            &self.storage,
            self.failure.owner.get(),
            self.panic_reported,
            AUTOMATIC_WORKER,
        )
    }

    fn deliver_selected(
        &self,
        mut selection: DeliverySelection,
        lane: TransferLane,
        operation: &Arc<Operation>,
    ) -> Result<(), MediaError> {
        let route = selection.route();
        if self.stopping(operation) || !self.route_current(route, operation) {
            return Ok(());
        }
        match selection.open_recorder_archive(operation) {
            Ok(true) => {}
            Ok(false) => {
                self.checkpoint(operation, |store, now| {
                    if self.stopping(operation) || !self.route_current(route, operation) {
                        return Err(MediaError::Unavailable);
                    }
                    store.expire_selected_source(&selection, now, |tx| {
                        if self.stopping(operation) {
                            return Err(MediaError::Unavailable);
                        }
                        self.commit_verified(route, operation, tx)
                    })
                })?;
                return Ok(());
            }
            Err(MediaError::Unavailable) => return Ok(()),
            Err(MediaError::File) if self.stopping(operation) => return Ok(()),
            Err(MediaError::File) => return Err(MediaError::Pressure),
            Err(error) => return Err(error),
        }
        let request = selection.request();
        let max = selection.video_max_bytes();
        let direct = selection.direct_source(operation).and_then(|source| {
            let prepared =
                self.adapter
                    .prepare_direct(source.with_operation(operation), request, max)?;
            let mut reader = PreparedReader {
                payload: prepared.payload,
                operation: Arc::clone(operation),
            };
            let (bytes, sha256) =
                super::fingerprint(&mut reader, max, operation.deadline()).ok()?;
            let description = PartDescription {
                source: prepared.source,
                bytes,
                sha256,
                last: prepared.last,
            };
            match request {
                PartRequest::Regenerate { expected, .. } if expected != description => None,
                _ if description.last => Some((description, reader)),
                _ => None,
            }
        });
        let reservation = if let Some(spool) = self.adapter.shared_transfer_spool()
            && direct.is_none()
        {
            selection.close_unverified_source();
            self.checkpoint_hook(Checkpoint::BeforeWorkspace);
            if self.stopping(operation) || !self.route_current(route, operation) {
                return Ok(());
            }
            match spool.reserve_shared(lane, operation.deadline()) {
                Ok(reservation) => {
                    self.checkpoint_hook(Checkpoint::AfterWorkspace);
                    Some(reservation)
                }
                Err(MediaError::Unavailable) => return Ok(()),
                Err(MediaError::File | MediaError::State(StorageError::Busy)) => {
                    return Err(MediaError::Pressure);
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        if direct.is_some() {
            self.checkpoint_hook(Checkpoint::BeforeDirectAdmission);
        }
        let (attempt, deadline_ms) = loop {
            let admitted = {
                let mut store = self.lock_storage()?;
                if self.stopping(operation) || !self.route_current(route, operation) {
                    return Ok(());
                }
                store.admit_selected_delivery(&selection, (self.clock)()?, |tx| {
                    if self.stopping(operation) {
                        return Err(MediaError::Unavailable);
                    }
                    self.commit_verified(route, operation, tx)
                })
            };
            match admitted {
                Ok(charged) => break charged,
                Err(MediaError::Unavailable) => return Ok(()),
                Err(MediaError::State(StorageError::Busy)) if direct.is_some() => {
                    // There is no workspace charge to release. Keep the
                    // checked payload and retry within the selection deadline.
                    self.checkpoint_hook(Checkpoint::DirectAdmissionBusy);
                    thread::sleep(SETTLE_RETRY);
                }
                Err(MediaError::State(StorageError::Busy)) => {
                    drop(selection);
                    drop(reservation);
                    self.checkpoint_hook(Checkpoint::WorkspaceAdmissionBusy);
                    return Err(MediaError::Pressure);
                }
                Err(error) => return Err(error),
            }
        };
        let pending = selection.into_pending(attempt, deadline_ms);
        let result = self.deliver(pending, operation, reservation.as_ref(), direct);
        if let Some(reservation) = reservation {
            drop(reservation);
            self.signal.capacity_released();
        }
        result
    }

    fn deliver(
        &self,
        pending: PendingSource,
        operation: &Arc<Operation>,
        reservation: Option<&TransferReservation>,
        direct: Option<(PartDescription, PreparedReader<A::Payload>)>,
    ) -> Result<(), MediaError> {
        if !self.route_current(pending.route(), operation) {
            operation.cancel();
        }
        let (mut prep, opened) = pending.open(Some(operation));
        if opened != Ok(true) {
            let now = (self.clock)()?;
            return self.settle(
                |store| match store.check_open_delivery(&prep, opened, now) {
                    Err(MediaError::File) => Ok(()),
                    result => result,
                },
                None,
            );
        }
        let payload = if let Some((description, payload)) = direct {
            if prep.next_part().is_none() {
                self.checkpoint_hook(Checkpoint::BeforeManifest);
                if !self.checkpoint(operation, |store, now| {
                    store.record_delivery_part(&mut prep, description, now)
                })? {
                    return self.fail_preparation(&prep);
                }
            }
            prep.verify(description.source, description.last, payload)
                .ok()
        } else {
            self.prepare(&mut prep, operation, reservation)?
        };
        let Some(payload) = payload else {
            return self.fail_preparation(&prep);
        };
        self.checkpoint_hook(Checkpoint::BeforeDispatch);
        if !self.checkpoint(operation, |store, now| {
            store.mark_delivery_dispatch(&prep, &payload, now)
        })? {
            return self.fail_preparation(&prep);
        }
        // Neither authorization nor age is inherited from the durable marker.
        // Serialize the send-start decision with policy and storage changes.
        self.checkpoint_hook(Checkpoint::AfterMarker);
        let mut dispatch = prep.take_dispatch(payload)?;
        let route = dispatch.route();
        let started = self.checkpoint(operation, |store, now| {
            if self.route_current(route, operation) && store.delivery_can_start(&dispatch, now)? {
                Ok(())
            } else {
                Err(MediaError::Unavailable)
            }
        })?;
        if !started || self.stopping(operation) {
            let now = (self.clock)()?;
            return self.settle(
                |store| store.finish_unstarted_dispatch(&dispatch, now),
                None,
            );
        }
        let outcome = self.adapter.send(&mut dispatch, operation);
        let accepted = matches!(outcome, SendOutcome::Accepted(_));
        if accepted {
            // Publish the receipt before sampling the clock so expiry
            // reconciliation cannot overtake the classification.
            dispatch.lease.set_receipt_pending(true);
        }
        let now = (self.clock)()?;
        let media_expired = operation
            .media_expiry
            .as_ref()
            .is_some_and(|(expiry, _)| now >= *expiry);
        let outcome = if !matches!(outcome, SendOutcome::NotStarted | SendOutcome::Rejected)
            && (operation.cancellation_requested() || (media_expired && accepted))
        {
            SendOutcome::Ambiguous
        } else {
            outcome
        };
        let completion = dispatch.complete(outcome, now);
        let settlement_busy = if matches!(completion.outcome, Some(SendOutcome::Accepted(_))) {
            Checkpoint::ReceiptBusy
        } else {
            Checkpoint::DispatchOutcomeBusy
        };
        self.checkpoint_hook(Checkpoint::BeforeReceipt);
        self.settle(
            |store| {
                let current =
                    store.notice_authorized(route) && self.route_current(route, operation);
                store.finish_delivery_checked(&completion, current, |tx| {
                    self.commit_verified(route, operation, tx)
                })
            },
            Some(settlement_busy),
        )
    }

    fn fail_preparation(&self, prep: &super::Preparation) -> Result<(), MediaError> {
        let now = (self.clock)()?;
        self.settle(|store| store.fail_delivery_preparation(prep, now), None)
    }

    // Retry a checkpoint without reopening the source or regenerating the payload.
    fn checkpoint(
        &self,
        operation: &Operation,
        mut write: impl FnMut(&mut MediaStorage, i64) -> Result<(), MediaError>,
    ) -> Result<bool, MediaError> {
        while !operation.attempt_cancelled() {
            let result = {
                let mut store = self.lock_storage()?;
                if operation.attempt_cancelled() {
                    return Ok(false);
                }
                write(&mut store, (self.clock)()?)
            };
            match result {
                Ok(()) => return Ok(true),
                Err(MediaError::Unavailable) => return Ok(false),
                Err(MediaError::State(StorageError::Busy)) => {
                    self.checkpoint_hook(Checkpoint::Busy);
                    thread::sleep(SETTLE_RETRY);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(false)
    }

    fn prepare(
        &self,
        prep: &mut super::Preparation,
        operation: &Arc<Operation>,
        reservation: Option<&TransferReservation>,
    ) -> Result<Option<super::VerifiedPayload<PreparedReader<A::Payload>>>, MediaError> {
        while !self.stopping(operation) {
            let next = prep.next_part();
            let request = match next {
                Some((part, expected)) => PartRequest::Regenerate { part, expected },
                None => PartRequest::Describe {
                    ordinal: prep.manifest_next,
                    previous: prep.manifest_previous,
                },
            };
            let max = prep.video_max_bytes();
            let Some(source) = prep.source() else {
                return Ok(None);
            };
            let mut source = source.with_operation(operation);
            if source.rewind().is_err() {
                return Ok(None);
            }
            let prepared = if let Some(reservation) = reservation {
                self.adapter
                    .prepare_reserved(source, request, max, operation, reservation)
            } else {
                self.adapter.prepare(source, request, max, operation)
            };
            let Ok(prepared) = prepared else {
                return Ok(None);
            };
            if self.stopping(operation) {
                return Ok(None);
            }
            let mut payload = PreparedReader {
                payload: prepared.payload,
                operation: Arc::clone(operation),
            };
            if next.is_some() {
                return Ok(prep.verify(prepared.source, prepared.last, payload).ok());
            }
            let Ok(description) = prep.describe(prepared.source, prepared.last, &mut payload)
            else {
                return Ok(None);
            };
            drop(payload);
            self.checkpoint_hook(Checkpoint::BeforeManifest);
            if !self.checkpoint(operation, |store, now| {
                store.record_delivery_part(prep, description, now)
            })? {
                return Ok(None);
            }
        }
        Ok(None)
    }

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> Result<(), MediaError> {
        self.checkpoint_hook(Checkpoint::BeforeNotice);
        let dispatched_notice = Arc::new(notice);
        let dispatched = self.checkpoint(operation, |store, now| {
            store.dispatch_notice(&dispatched_notice, now, |tx| {
                if self.stopping(operation) {
                    return Err(MediaError::Unavailable);
                }
                self.commit_verified(notice.route, operation, tx)
            })
        })?;
        if !dispatched {
            return Ok(());
        }
        self.checkpoint_hook(Checkpoint::AfterNoticeDispatch);
        let current = {
            let store = self.lock_storage()?;
            store.notice_authorized(notice.route) && self.route_current(notice.route, operation)
        };
        let outcome = if current && !self.stopping(operation) {
            self.adapter.notify(notice, operation)
        } else {
            NoticeOutcome::Retry
        };
        self.checkpoint_hook(Checkpoint::AfterNoticeOutcome);
        let delay = match outcome {
            NoticeOutcome::Ambiguous | NoticeOutcome::Delivered => return Ok(()),
            NoticeOutcome::RateLimited(delay) => delay,
            NoticeOutcome::Retry => Duration::ZERO,
        };
        let now = (self.clock)()?;
        let settled = self.settle(
            |store| store.retry_dispatched_notice(notice, now, delay),
            Some(Checkpoint::NoticeRetryBusy),
        );
        match settled {
            // The shutdown grace elapsed. Preserve a known nonacceptance
            // independently of the SQLite writer before releasing the owner.
            Err(MediaError::State(StorageError::Busy)) => {
                self.lock_storage()?.save_notice_retry(notice, now, delay)
            }
            result => result,
        }
    }

    fn settle(
        &self,
        mut write: impl FnMut(&mut MediaStorage) -> Result<(), MediaError>,
        shutdown_busy: Option<Checkpoint>,
    ) -> Result<(), MediaError> {
        loop {
            let result = {
                let mut store = self.lock_storage()?;
                write(&mut store)
            };
            match result {
                // A concurrent terminal transition has invalidated the attempt.
                Err(MediaError::Unavailable) => return Ok(()),
                Err(MediaError::State(StorageError::Busy))
                    if self.signal.retry_settlement(shutdown_busy.is_some()) =>
                {
                    if let Some(stage) = shutdown_busy {
                        self.checkpoint_hook(stage);
                    }
                    thread::sleep(SETTLE_RETRY);
                }
                result => return result,
            }
        }
    }
}

impl<A: DeliveryAdapter> WorkerContext<A> {
    fn checkpoint_hook(&self, _stage: Checkpoint) {
        #[cfg(test)]
        if let Some(hook) = &self.hook {
            hook(_stage);
        }
    }

    fn route_current(&self, route: RouteId, operation: &Operation) -> bool {
        self.adapter.route_bound(route, operation)
    }

    fn commit_verified(
        &self,
        route: RouteId,
        operation: &Operation,
        tx: rusqlite::Transaction<'_>,
    ) -> Result<(), MediaError> {
        // A busy commit must retry from a fresh authorization decision.
        // Once authorized, this commit can finish independently of proof expiry.
        tx.busy_timeout(Duration::ZERO)?;
        let result = if self.route_current(route, operation) {
            self.checkpoint_hook(Checkpoint::AfterCommitDecision);
            tx.execute_batch("COMMIT").map_err(MediaError::from)
        } else {
            Err(MediaError::Unavailable)
        };
        tx.busy_timeout(LOCK_WAIT)?;
        result
    }

    fn stopping(&self, operation: &Operation) -> bool {
        operation.is_cancelled() || self.signal.stopped()
    }
}
