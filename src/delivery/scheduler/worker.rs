use super::{
    AUTOMATIC_WORKER, Clock, DeliverySignal, DeliveryStorage, Operation, SETTLE_RETRY,
    SchedulerFailure, SharedStorage,
};
use crate::{
    delivery::{DeliveryAdapter, DeliveryNotice, NoticeOutcome},
    orchestrator::RouteId,
    storage::{LOCK_WAIT, MediaError, MediaStorage, StorageError},
};
use std::{
    ops::Deref,
    sync::{Arc, atomic::AtomicBool},
    thread,
    time::Duration,
};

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

pub(super) struct WorkerContext<A> {
    pub(super) adapter: A,
    pub(super) storage: SharedStorage,
    pub(super) failure: SchedulerFailure,
    pub(super) signal: Arc<DeliverySignal>,
    pub(super) clock: Arc<Clock>,
    #[cfg(test)]
    pub(super) hook: Option<Box<dyn Fn(Checkpoint) + Send + Sync>>,
}

pub(super) struct DeliveryWorker<'a, A> {
    pub(super) context: &'a WorkerContext<A>,
    pub(super) panic_reported: &'a AtomicBool,
}

impl<A> Deref for DeliveryWorker<'_, A> {
    type Target = WorkerContext<A>;

    fn deref(&self) -> &Self::Target {
        self.context
    }
}

impl<A: DeliveryAdapter> DeliveryWorker<'_, A> {
    pub(super) fn lock_storage(&self) -> Result<DeliveryStorage<'_>, MediaError> {
        DeliveryStorage::lock(
            &self.storage,
            self.failure.owner.get(),
            self.panic_reported,
            AUTOMATIC_WORKER,
        )
    }

    // Retry a checkpoint without reopening the source or regenerating the payload.
    pub(super) fn checkpoint(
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

    pub(super) fn notify(
        &self,
        notice: DeliveryNotice,
        operation: &Operation,
    ) -> Result<(), MediaError> {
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

    pub(super) fn settle(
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
    pub(super) fn checkpoint_hook(&self, _stage: Checkpoint) {
        #[cfg(test)]
        if let Some(hook) = &self.hook {
            hook(_stage);
        }
    }

    pub(super) fn route_current(&self, route: RouteId, operation: &Operation) -> bool {
        self.adapter.route_bound(route, operation)
    }

    pub(super) fn commit_verified(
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

    pub(super) fn stopping(&self, operation: &Operation) -> bool {
        operation.is_cancelled() || self.signal.stopped()
    }
}
