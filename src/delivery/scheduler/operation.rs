use super::{Clock, STORAGE_POLL};
use crate::orchestrator::RouteId;
use std::{
    io,
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const WATCH_POLL: Duration = Duration::from_millis(20);
const SHUTDOWN_SETTLEMENT_GRACE: Duration = Duration::from_secs(1);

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

    pub(super) fn attempt_cancelled(&self) -> bool {
        Instant::now() >= self.deadline || self.cancellation_requested()
    }

    fn media_expired(&self) -> bool {
        self.media_expiry
            .as_ref()
            .is_some_and(|(expiry, clock)| !clock().is_ok_and(|now| now < *expiry))
    }

    pub(super) fn media_expired_at(&self, now: i64) -> bool {
        self.media_expiry
            .as_ref()
            .is_some_and(|(expiry, _)| now >= *expiry)
    }

    pub(super) fn cancellation_requested(&self) -> bool {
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

    pub(super) fn take_capacity_release(&self) -> bool {
        self.capacity_released.swap(false, Ordering::AcqRel)
    }

    pub(super) fn register(&self, route: RouteId, operation: &Arc<Operation>) {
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

    pub(super) fn stop(&self) {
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

    pub(super) fn wait(&self, interval: Duration) {
        let state = self.state.lock().unwrap();
        let (mut state, _) = self
            .changed
            .wait_timeout_while(state, interval, |state| {
                !state.wake && state.shutdown_deadline.is_none()
            })
            .unwrap();
        state.wake = false;
    }

    pub(super) fn stopped(&self) -> bool {
        self.state.lock().unwrap().shutdown_deadline.is_some()
    }

    pub(super) fn retry_settlement(&self, during_shutdown: bool) -> bool {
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
    pub(super) fn new(signal: &Arc<DeliverySignal>) -> Self {
        Self(Arc::downgrade(signal))
    }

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
