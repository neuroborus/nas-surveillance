use super::{
    Dispatch, PartDescription, PayloadError, SendOutcome, SourceReader, SourceSpan, TransferPartId,
};
use crate::{
    orchestrator::RouteId,
    storage::{
        AdmissionPass, FileCandidate, IncidentId, Maintenance, MediaError, MediaJobId,
        MediaStorage, PendingSource, StorageError,
    },
};
use std::{
    io::{self, Read, Seek, SeekFrom},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, Weak,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

const STORAGE_POLL: Duration = Duration::from_secs(1);
const SETTLE_RETRY: Duration = Duration::from_millis(20);
const SHUTDOWN_RECEIPT_GRACE: Duration = Duration::from_secs(1);

pub struct PreparedPart<P> {
    pub source: SourceSpan,
    pub last: bool,
    pub payload: P,
}

/// A manifest ordinal is a preparation coordinate. Only a sealed description
/// carries a stable transfer identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartRequest {
    Describe {
        job: MediaJobId,
        ordinal: u64,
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

    fn prepare(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        operation: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError>;

    /// Return `SendOutcome::NotStarted` when cancellation stopped the operation
    /// before it started an outbound request for the part.
    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Self::Payload>>,
        operation: &Operation,
    ) -> SendOutcome;

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> NoticeOutcome;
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
    Retry,
    RateLimited(Duration),
}

/// An absolute monotonic deadline shared by preparation and send. Adapters
/// must interrupt their waits on cancellation or deadline and join any work
/// they started before returning.
pub struct Operation {
    deadline: Instant,
    media_expiry: Option<(i64, Arc<Clock>)>,
    cancelled: Mutex<bool>,
    changed: Condvar,
}

impl Operation {
    fn new(deadline: Instant, media_expiry: Option<(i64, Arc<Clock>)>) -> Self {
        Self {
            deadline,
            media_expiry,
            cancelled: Mutex::new(false),
            changed: Condvar::new(),
        }
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub fn is_cancelled(&self) -> bool {
        self.attempt_cancelled() || self.media_expired()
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
        *self.cancelled.lock().unwrap()
    }

    pub(super) fn check(&self) -> io::Result<()> {
        if self.is_cancelled() {
            Err(io::ErrorKind::TimedOut.into())
        } else {
            Ok(())
        }
    }

    /// Wait until cancellation or deadline without polling a media reader.
    pub fn wait_cancelled(&self) {
        while !self.is_cancelled() {
            let mut wait = self.deadline.saturating_duration_since(Instant::now());
            if let Some((expiry, clock)) = &self.media_expiry {
                let remaining = clock().map_or(0, |now| expiry.saturating_sub(now).max(0));
                wait = wait
                    .min(Duration::from_millis(remaining as u64))
                    .min(STORAGE_POLL);
            }
            drop(
                self.changed
                    .wait_timeout_while(self.cancelled.lock().unwrap(), wait, |value| !*value)
                    .unwrap(),
            );
        }
    }

    fn cancel(&self) {
        *self.cancelled.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

#[derive(Default)]
pub(crate) struct DeliverySignal {
    state: Mutex<SignalState>,
    changed: Condvar,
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
            .get_or_insert_with(|| Instant::now() + SHUTDOWN_RECEIPT_GRACE);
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

    fn retry_settlement(&self, preserve_receipt: bool) -> bool {
        self.state
            .lock()
            .unwrap()
            .shutdown_deadline
            .is_none_or(|deadline| preserve_receipt && Instant::now() < deadline)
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
}

type Clock = dyn Fn() -> Result<i64, MediaError> + Send + Sync;
type SharedStorage = Arc<Mutex<MediaStorage>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checkpoint {
    BeforeManifest,
    BeforeDispatch,
    BeforeReceipt,
    ReceiptBusy,
    AfterMarker,
    BeforeNotice,
    Busy,
}

struct WorkerContext<A> {
    adapter: A,
    storage: SharedStorage,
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

struct Worker {
    work: Work,
    operation: Arc<Operation>,
    done: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), MediaError>>,
}

struct FileWorker {
    done: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), MediaError>>,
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
    maintenance_pending: [bool; Maintenance::ALL.len()],
    preview_selection: Option<AdmissionPass>,
    archive_selection: Option<AdmissionPass>,
    notice_first: bool,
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
        let signal = Arc::new(DeliverySignal::default());
        let (archive_workers, attempt_timeout) = lock(&storage)?.attach_delivery(&signal)?;
        Ok(Self {
            context: Arc::new(WorkerContext {
                adapter,
                storage,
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
            maintenance_pending: [true; Maintenance::ALL.len()],
            preview_selection: None,
            archive_selection: None,
            notice_first: false,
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

    /// Run until stopped. Shutdown cancels and joins workers before returning.
    pub fn run(mut self) -> Result<(), MediaError> {
        while !self.context.signal.stopped() {
            let wait = match self.tick() {
                Ok(wait) => wait,
                Err(MediaError::State(StorageError::Busy)) => SETTLE_RETRY,
                Err(error) => return Err(error),
            };
            self.context.signal.wait(wait);
        }
        self.stop_workers()
    }

    pub(crate) fn tick(&mut self) -> Result<Duration, MediaError> {
        self.reap()?;
        if self
            .file_worker
            .as_ref()
            .is_some_and(|worker| worker.done.load(Ordering::Acquire))
        {
            self.join_file_worker()?;
        }
        let now = (self.context.clock)()?;
        let storage = Arc::clone(&self.context.storage);
        let (more, retry) = {
            let mut store = lock(&storage)?;
            let more = self.maintain(&mut store, now)?;
            for worker in &self.workers {
                let terminal = match worker.work {
                    Work::Preview(job) | Work::Archive(job) => store.delivery_terminal(job)?,
                    Work::Notice(notice) => !store.notice_authorized(notice.route),
                };
                if terminal || worker.operation.is_cancelled() {
                    worker.operation.cancel();
                }
            }
            (more, store.next_delivery_wake(now)?)
        };

        let previews = self
            .workers
            .iter()
            .filter(|worker| matches!(worker.work, Work::Preview(_)))
            .count();
        let free = self
            .archive_workers
            .saturating_sub(self.workers.len() - previews);
        let jobs = lock(&self.context.storage)?.select_delivery(
            true,
            previews,
            1,
            now,
            &mut self.preview_selection,
        )?;
        let preview_started = match jobs.first() {
            Some(&job) => self.start_media(Work::Preview(job), job)?,
            None => false,
        };
        let more_previews = previews == 0 && !preview_started && self.preview_selection.is_some();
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
            [storage_wait, deadline_wait]
                .into_iter()
                .flatten()
                .fold(STORAGE_POLL, Duration::min)
        })
    }

    fn maintain(&mut self, store: &mut MediaStorage, now: i64) -> Result<bool, MediaError> {
        let count = Maintenance::ALL.len();
        let file_busy = self.file_worker.is_some();
        let eligible = |index: usize| !file_busy || !Maintenance::ALL[index].uses_files();
        let cursor = if file_busy {
            &mut self.maintenance_db_next
        } else {
            &mut self.maintenance_next
        };
        let next = (0..count)
            .map(|offset| (*cursor + offset) % count)
            .find(|&index| self.maintenance_pending[index] && eligible(index));
        if let Some(index) = next {
            let (more, files) = store.delivery_maintenance(Maintenance::ALL[index], now)?;
            self.maintenance_pending[index] = more;
            *cursor = (index + 1) % count;
            if !files.is_empty() {
                // Database-only turns must not move the cursor past file work.
                self.maintenance_db_next = *cursor;
                self.start_file_worker(files, now)?;
            }
        }
        let more = (0..count).any(|index| {
            self.maintenance_pending[index]
                && (self.file_worker.is_none() || !Maintenance::ALL[index].uses_files())
        });
        if !more {
            for index in (0..count).filter(|&index| {
                self.file_worker.is_none() || !Maintenance::ALL[index].uses_files()
            }) {
                self.maintenance_pending[index] = true;
            }
        }
        Ok(more)
    }

    fn start_file_worker(&mut self, files: Vec<FileCandidate>, now: i64) -> Result<(), MediaError> {
        let storage = Arc::clone(&self.context.storage);
        let signal = Arc::clone(&self.context.signal);
        let done = Arc::new(AtomicBool::new(false));
        let completion = Arc::clone(&done);
        let thread = thread::Builder::new()
            .name("media-maintenance".into())
            .spawn(move || {
                let _exit = WorkerExit {
                    signal: &signal,
                    done: &completion,
                };
                for candidate in files {
                    if signal.stopped() {
                        break;
                    }
                    let file = lock(&storage)?.prepare_maintenance_file(candidate, now);
                    if let Some(file) = file {
                        let result = file.run();
                        let cleanup = lock(&storage)?.finish_maintenance_file(&file, result);
                        if let Some(cleanup) = cleanup {
                            cleanup.run()?;
                        }
                    }
                }
                Ok(())
            })?;
        self.file_worker = Some(FileWorker { done, thread });
        Ok(())
    }

    fn fill_archive_slots(&mut self, free: usize, now: i64) -> Result<bool, MediaError> {
        let (jobs, notice) = {
            let store = lock(&self.context.storage)?;
            let notice = if self
                .workers
                .iter()
                .any(|worker| matches!(worker.work, Work::Notice(_)))
            {
                None
            } else {
                store.select_notice(now)?
            };
            let running = self
                .workers
                .iter()
                .filter(|worker| matches!(worker.work, Work::Archive(_)))
                .count();
            let media_slots = free - usize::from(notice.is_some() && self.notice_first);
            (
                store.select_delivery(
                    false,
                    running,
                    media_slots,
                    now,
                    &mut self.archive_selection,
                )?,
                notice,
            )
        };
        let mut available = free;
        let mut notice = notice;
        if let Some(next) = notice.filter(|_| self.notice_first) {
            self.start_notice(next)?;
            notice = None;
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
        if let Some(next) = notice.filter(|_| available > 0) {
            self.start_notice(next)?;
            self.notice_first = false;
            available -= 1;
        }
        Ok(available > 0 && self.archive_selection.is_some())
    }

    fn start_media(&mut self, work: Work, job: MediaJobId) -> Result<bool, MediaError> {
        let reserved = {
            let mut store = lock(&self.context.storage)?;
            store.reserve_delivery(job, (self.context.clock)()?)
        };
        let pending = match reserved {
            Ok(pending) => pending,
            Err(MediaError::Unavailable) => return Ok(false),
            Err(error) => return Err(error),
        };
        let deadline = pending.deadline();
        let expiry = (pending.expires_at(), Arc::clone(&self.context.clock));
        self.spawn(
            work,
            pending.route(),
            deadline,
            Some(expiry),
            move |context, operation| context.deliver(pending, operation),
        )?;
        Ok(true)
    }

    fn start_notice(&mut self, notice: DeliveryNotice) -> Result<(), MediaError> {
        self.spawn(
            Work::Notice(notice),
            notice.route,
            Instant::now() + self.attempt_timeout,
            None,
            move |context, operation| context.notify(notice, operation),
        )
    }

    fn spawn(
        &mut self,
        work: Work,
        route: RouteId,
        deadline: Instant,
        expiry: Option<(i64, Arc<Clock>)>,
        body: impl FnOnce(&WorkerContext<A>, &Arc<Operation>) -> Result<(), MediaError> + Send + 'static,
    ) -> Result<(), MediaError> {
        let operation = Arc::new(Operation::new(deadline, expiry));
        // Register under the same policy lock that applies revocations.
        {
            let store = lock(&self.context.storage)?;
            self.context.signal.register(route, &operation);
            let terminal = match work {
                Work::Preview(job) | Work::Archive(job) => store.delivery_terminal(job)?,
                Work::Notice(_) => false,
            };
            if terminal || !store.notice_authorized(route) || self.context.signal.stopped() {
                operation.cancel();
            }
        }
        let done = Arc::new(AtomicBool::new(false));
        let context = Arc::clone(&self.context);
        let control = Arc::clone(&operation);
        let completion = Arc::clone(&done);
        let thread = thread::Builder::new()
            .name("automatic-delivery".into())
            .spawn(move || {
                let _signal = WorkerExit {
                    signal: &context.signal,
                    done: &completion,
                };
                body(&context, &control)
            })?;
        self.workers.push(Worker {
            work,
            operation,
            done,
            thread,
        });
        Ok(())
    }

    fn reap(&mut self) -> Result<(), MediaError> {
        let mut index = 0;
        while index < self.workers.len() {
            if self.workers[index].done.load(Ordering::Acquire) {
                join(self.workers.swap_remove(index))?;
            } else {
                index += 1;
            }
        }
        Ok(())
    }
}

impl<A> DeliveryLoop<A> {
    fn stop_workers(&mut self) -> Result<(), MediaError> {
        self.context.signal.stop();
        let mut result = Ok(());
        for worker in self.workers.drain(..) {
            if let Err(error) = join(worker) {
                result = Err(error);
            }
        }
        result.and(self.join_file_worker())
    }

    fn join_file_worker(&mut self) -> Result<(), MediaError> {
        match self.file_worker.take() {
            Some(worker) => worker.thread.join().unwrap_or(Err(MediaError::Unavailable)),
            None => Ok(()),
        }
    }
}

impl<A> Drop for DeliveryLoop<A> {
    fn drop(&mut self) {
        let _ = self.stop_workers();
    }
}

fn join(worker: Worker) -> Result<(), MediaError> {
    worker.thread.join().unwrap_or(Err(MediaError::Unavailable))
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

impl<A: DeliveryAdapter> WorkerContext<A> {
    fn deliver(
        &self,
        pending: PendingSource,
        operation: &Arc<Operation>,
    ) -> Result<(), MediaError> {
        let (mut prep, opened) = pending.open(Some(operation));
        if opened != Ok(true) {
            let now = (self.clock)()?;
            return self.settle(
                |store| match store.check_open_delivery(&prep, opened, now) {
                    Err(MediaError::File) => Ok(()),
                    result => result,
                },
                false,
            );
        }
        let Some(payload) = self.prepare(&mut prep, operation)? else {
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
        let started = self.checkpoint(operation, |store, now| {
            if store.delivery_can_start(&dispatch, now)? {
                Ok(())
            } else {
                Err(MediaError::Unavailable)
            }
        })?;
        if !started || self.stopping(operation) {
            let now = (self.clock)()?;
            return self.settle(
                |store| store.finish_unstarted_dispatch(&dispatch, now),
                false,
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
        let outcome = if !matches!(outcome, SendOutcome::NotStarted)
            && (operation.cancellation_requested() || (media_expired && accepted))
        {
            SendOutcome::Ambiguous
        } else {
            outcome
        };
        let completion = dispatch.complete(outcome, now);
        let preserve_receipt = matches!(completion.outcome, Some(SendOutcome::Accepted(_)));
        self.checkpoint_hook(Checkpoint::BeforeReceipt);
        self.settle(|store| store.finish_delivery(&completion), preserve_receipt)
    }

    fn checkpoint_hook(&self, _stage: Checkpoint) {
        #[cfg(test)]
        if let Some(hook) = &self.hook {
            hook(_stage);
        }
    }

    fn fail_preparation(&self, prep: &super::Preparation) -> Result<(), MediaError> {
        let now = (self.clock)()?;
        self.settle(|store| store.fail_delivery_preparation(prep, now), false)
    }

    // Retry a checkpoint without reopening the source or regenerating the payload.
    fn checkpoint(
        &self,
        operation: &Operation,
        mut write: impl FnMut(&mut MediaStorage, i64) -> Result<(), MediaError>,
    ) -> Result<bool, MediaError> {
        while !operation.attempt_cancelled() {
            let result = {
                let mut store = lock(&self.storage)?;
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
    ) -> Result<Option<super::VerifiedPayload<PreparedReader<A::Payload>>>, MediaError> {
        while !self.stopping(operation) {
            let next = prep.next_part();
            let request = match next {
                Some((part, expected)) => PartRequest::Regenerate { part, expected },
                None => PartRequest::Describe {
                    job: prep.target.job,
                    ordinal: prep.manifest_next,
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
            let Ok(prepared) = self.adapter.prepare(source, request, max, operation) else {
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
        let started = {
            let store = lock(&self.storage)?;
            store.notice_authorized(notice.route) && !self.stopping(operation)
        };
        if !started || self.stopping(operation) {
            return Ok(());
        }
        let outcome = self.adapter.notify(notice, operation);
        let cancelled = self.stopping(operation);
        let now = (self.clock)()?;
        let retry = match outcome {
            NoticeOutcome::Delivered if !cancelled => None,
            NoticeOutcome::RateLimited(delay) if !cancelled => Some((now, delay)),
            _ => Some((now, Duration::ZERO)),
        };
        self.settle(
            |store| store.finish_notice(notice, retry).map(|_| ()),
            false,
        )
    }

    fn stopping(&self, operation: &Operation) -> bool {
        operation.is_cancelled() || self.signal.stopped()
    }

    fn settle(
        &self,
        mut write: impl FnMut(&mut MediaStorage) -> Result<(), MediaError>,
        preserve_receipt: bool,
    ) -> Result<(), MediaError> {
        loop {
            let result = {
                let mut store = lock(&self.storage)?;
                write(&mut store)
            };
            match result {
                // A concurrent terminal transition has invalidated the attempt.
                Err(MediaError::Unavailable) => return Ok(()),
                Err(MediaError::State(StorageError::Busy))
                    if self.signal.retry_settlement(preserve_receipt) =>
                {
                    if preserve_receipt {
                        self.checkpoint_hook(Checkpoint::ReceiptBusy);
                    }
                    thread::sleep(SETTLE_RETRY);
                }
                result => return result,
            }
        }
    }
}
