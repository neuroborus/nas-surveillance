use super::{
    AUTOMATIC_WORKER, Clock, DeliverySignal, DeliveryStorage, Operation, SETTLE_RETRY,
    SchedulerFailure, SharedStorage,
};
use crate::{
    delivery::{
        DeliveryAdapter, DeliveryNotice, NoticeOutcome, PartDescription, PartRequest, Preparation,
        PreparedReader, SendOutcome, VerifiedPayload, adapter::fingerprint,
    },
    orchestrator::RouteId,
    storage::{
        DeliverySelection, LOCK_WAIT, MediaError, MediaStorage, PendingSource, StorageError,
        TransferLane, TransferReservation,
    },
};
use std::{
    io::Seek,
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
    fn lock_storage(&self) -> Result<DeliveryStorage<'_>, MediaError> {
        DeliveryStorage::lock(
            &self.storage,
            self.failure.owner.get(),
            self.panic_reported,
            AUTOMATIC_WORKER,
        )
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

    pub(super) fn deliver_selected(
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
            let (bytes, sha256) = fingerprint(&mut reader, max, operation.deadline()).ok()?;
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

    pub(super) fn deliver(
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
        let media_expired = operation.media_expired_at(now);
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

    fn fail_preparation(&self, prep: &Preparation) -> Result<(), MediaError> {
        let now = (self.clock)()?;
        self.settle(|store| store.fail_delivery_preparation(prep, now), None)
    }

    fn prepare(
        &self,
        prep: &mut Preparation,
        operation: &Arc<Operation>,
        reservation: Option<&TransferReservation>,
    ) -> Result<Option<VerifiedPayload<PreparedReader<A::Payload>>>, MediaError> {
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
}

impl<A: DeliveryAdapter> WorkerContext<A> {
    pub(super) fn checkpoint_hook(&self, _stage: Checkpoint) {
        #[cfg(test)]
        if let Some(hook) = &self.hook {
            hook(_stage);
        }
    }

    fn route_current(&self, route: RouteId, operation: &Operation) -> bool {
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
