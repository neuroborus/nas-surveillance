use super::{
    DispatchSource, FileVersion, IncidentId, Media, MediaError, MediaId, MediaJobId, MediaStorage,
    SourceClaim, UploadLease,
};
use crate::{
    config::DeliverySettings,
    delivery::{
        AttemptId, DeliveryCompletion, DeliveryFailure, DeliveryStatus, Dispatch, NoticeKind,
        Operation, PartDescription, PartRequest, Preparation, Receipt, SendOutcome, SourceKind,
        SourceReader, SourceSpan, TransferPartId, VerifiedPayload,
    },
    orchestrator::RouteId,
};
use rusqlite::{OptionalExtension, Row, Transaction, TransactionBehavior, params};
use std::{
    io::Read,
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) struct Policy {
    video_max_bytes: u64,
    pub(super) max_attempts: u32,
    initial_ms: u64,
    max_ms: u64,
}

impl Policy {
    pub(super) fn new(settings: &DeliverySettings) -> Self {
        Self {
            video_max_bytes: settings.video_max_bytes,
            max_attempts: settings.max_attempts,
            initial_ms: u64::from(settings.retry_initial_seconds) * 1000,
            max_ms: u64::from(settings.retry_max_seconds) * 1000,
        }
    }

    pub(super) fn retry_at(&self, now_ms: i64, count: u32, rate_delay: Duration) -> i64 {
        let backoff = (self.initial_ms << count.saturating_sub(1).min(31)).min(self.max_ms);
        let delay = u128::from(backoff).max(rate_delay.as_nanos().div_ceil(1_000_000));
        now_ms.saturating_add(i64::try_from(delay).unwrap_or(i64::MAX))
    }
}

#[derive(Clone, Copy)]
struct Active {
    id: AttemptId,
    job: MediaJobId,
    part: Option<u64>,
}

impl Active {
    fn row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            id: AttemptId(row.get(0)?),
            job: MediaJobId(row.get(1)?),
            part: row.get(2)?,
        })
    }

    fn preparation(prep: &Preparation) -> Self {
        Self {
            id: prep.attempt,
            job: prep.target.job,
            part: None,
        }
    }

    fn dispatch(send: &DeliveryCompletion) -> Self {
        Self {
            id: send.attempt,
            job: send.part.job,
            part: Some(send.part.ordinal),
        }
    }

    fn interruption(self) -> Failed {
        if self.part.is_some() {
            Failed::DispatchInterrupted
        } else {
            Failed::PreparationInterrupted
        }
    }

    fn finish(
        self,
        tx: &Transaction<'_>,
        outcome: &str,
        retry: Option<i64>,
    ) -> Result<(), MediaError> {
        let updated = tx.execute(
            "UPDATE delivery_attempts SET outcome = ?, retry_at_ms = ?
             WHERE id = ? AND job = ? AND part IS ? AND outcome IS NULL",
            (outcome, retry, self.id.0, self.job.0, self.part),
        )?;
        require_update(updated)
    }
}

#[derive(Clone, Copy)]
enum Failed {
    Preparation,
    MissingSource,
    PreparationTimeout,
    PreparationInterrupted,
    GuardDenied,
    Transient,
    RateLimited(Duration),
    Ambiguous,
    DispatchTimeout,
    DispatchNotStarted,
    DispatchInterrupted,
    Rejected,
}

impl Failed {
    fn outcome(self) -> &'static str {
        match self {
            Self::Preparation => "preparation_failed",
            Self::MissingSource => "source_missing",
            Self::PreparationTimeout => "preparation_timed_out",
            Self::PreparationInterrupted => "preparation_interrupted",
            Self::GuardDenied => "dispatch_denied",
            Self::Transient => "transient",
            Self::RateLimited(_) => "rate_limited",
            Self::Ambiguous => "ambiguous",
            Self::DispatchTimeout => "dispatch_timed_out",
            Self::DispatchNotStarted => "dispatch_not_started",
            Self::DispatchInterrupted => "dispatch_interrupted",
            Self::Rejected => "rejected",
        }
    }

    fn ambiguous(self) -> bool {
        matches!(
            self,
            Self::Ambiguous | Self::DispatchTimeout | Self::DispatchInterrupted
        )
    }
}

struct DeliveryInput {
    source: DispatchSource,
    media: Media,
    claim: SourceClaim,
    kind: SourceKind,
    archive_digest: Option<[u8; 32]>,
    target: TransferPartId,
    expected: Option<PartDescription>,
}

/// A bounded selection with an unopened lease and no durable attempt.
pub(crate) struct DeliverySelection {
    input: DeliveryInput,
    lease: UploadLease,
    video_max_bytes: u64,
}

impl DeliverySelection {
    pub(crate) fn into_pending(self, attempt: AttemptId, deadline_ms: i64) -> PendingSource {
        PendingSource {
            claim: self.input.claim,
            preparation: Preparation {
                lease: Some(self.lease),
                attempt,
                deadline_ms,
                route: self.input.source.route,
                video_max_bytes: self.video_max_bytes,
                target: self.input.target,
                kind: self.input.kind,
                expected: self.input.expected,
                manifest_next: 0,
                manifest_previous: None,
            },
        }
    }

    pub(crate) fn route(&self) -> RouteId {
        self.input.source.route
    }

    pub(crate) fn deadline(&self) -> Instant {
        self.lease.deadline()
    }

    pub(crate) fn expires_ms(&self) -> i64 {
        self.input.source.expires_ms
    }

    pub(crate) fn request(&self) -> PartRequest {
        match self.input.expected {
            Some(expected) => PartRequest::Regenerate {
                part: self.input.target,
                expected,
            },
            None => PartRequest::Describe {
                ordinal: 0,
                previous: None,
            },
        }
    }

    pub(crate) fn direct_source(&mut self, operation: &Operation) -> Option<SourceReader<'_>> {
        if self.lease.byte_len()
            >= self
                .video_max_bytes
                .min(crate::config::HOSTED_VIDEO_LIMIT_BYTES)
        {
            return None;
        }
        let opened = if self.is_recorder_archive() {
            self.lease.recorder_archive_current()
        } else {
            self.input.claim.open(&mut self.lease, || {
                operation.check().map_err(|_| MediaError::Unavailable)
            }) == Ok(true)
        };
        opened.then_some(SourceReader::from_lease(
            &mut self.lease,
            self.input.target.job,
            self.input.kind,
        ))
    }

    pub(crate) fn close_unverified_source(&mut self) {
        if !self.is_recorder_archive() {
            self.lease.file = None;
        }
    }

    pub(crate) fn is_recorder_archive(&self) -> bool {
        self.input.archive_digest.is_some()
    }

    /// Verify the selected publication against the descriptor that will
    /// remain in the lease through preparation and settlement.
    pub(crate) fn open_recorder_archive(
        &mut self,
        operation: &Operation,
    ) -> Result<bool, MediaError> {
        let Some(digest) = self.input.archive_digest else {
            return Ok(true);
        };
        let check = || operation.check().map_err(|_| MediaError::Unavailable);
        let bytes = self.lease.byte_len();
        let Some(file) = self.input.claim.verified_file(bytes, check)? else {
            return Ok(false);
        };
        let version = FileVersion::read(&file)?;
        if !super::owned_preview::matches_digest_checked(&file, bytes, &digest, &check)?
            || FileVersion::read(&file)? != version
        {
            return Ok(false);
        }
        self.lease.file = Some(file.take(bytes));
        self.lease.recorder_archive = Some(version);
        Ok(true)
    }

    pub(crate) fn video_max_bytes(&self) -> u64 {
        self.video_max_bytes
    }
}

/// A durable attempt and deletion-protecting lease awaiting source verification.
pub(crate) struct PendingSource {
    preparation: Preparation,
    claim: SourceClaim,
}

impl PendingSource {
    pub(crate) fn route(&self) -> RouteId {
        self.preparation.route
    }

    pub(crate) fn open(
        mut self,
        operation: Option<&Operation>,
    ) -> (Preparation, Result<bool, MediaError>) {
        let lease = self.preparation.lease.as_mut().expect("reserved lease");
        if lease.file().is_some() {
            return (self.preparation, Ok(true));
        }
        let deadline = lease.deadline();
        let result = self.claim.open(lease, || {
            if Instant::now() >= deadline || operation.is_some_and(Operation::is_cancelled) {
                Err(MediaError::Unavailable)
            } else {
                Ok(())
            }
        });
        (self.preparation, result)
    }
}

impl MediaStorage {
    /// Start a preparation using the coordinator's current UTC Unix milliseconds.
    /// Recorder publications are verified before charging the attempt.
    pub fn begin_delivery(
        &mut self,
        job: MediaJobId,
        now_ms: i64,
    ) -> Result<Preparation, MediaError> {
        let started = Instant::now();
        let mut selection = self.select_delivery_input(job, now_ms, started + self.lease_time)?;
        let deadline_ms = now_ms.saturating_add(self.lease_time.as_millis() as i64);
        let operation = selection.is_recorder_archive().then(|| {
            // Account for elapsed time during publication verification and
            // SQLite admission using the caller's clock origin.
            let until_expiry = Duration::from_millis(selection.expires_ms().abs_diff(now_ms));
            Operation::new(started + self.lease_time.min(until_expiry), None)
        });
        let commit = |tx: Transaction<'_>| {
            let Some(operation) = &operation else {
                return Ok(tx.commit()?);
            };
            // A busy commit must return so a retry can recheck media age.
            tx.busy_timeout(Duration::ZERO)?;
            let result = if operation.is_cancelled() {
                Err(MediaError::Unavailable)
            } else {
                tx.execute_batch("COMMIT").map_err(MediaError::from)
            };
            tx.busy_timeout(super::super::LOCK_WAIT)?;
            result
        };
        if let Some(operation) = &operation
            && !selection.open_recorder_archive(operation)?
        {
            self.expire_selected_source(&selection, now_ms, commit)?;
            return Err(MediaError::File);
        }
        let attempt = self.charge_delivery(&selection, now_ms, deadline_ms, commit)?;
        let pending = selection.into_pending(attempt, deadline_ms);
        let (prep, result) = pending.open(None);
        self.check_open_delivery(&prep, result, now_ms)?;
        Ok(prep)
    }

    fn delivery_input(&self, job: MediaJobId, now_ms: i64) -> Result<DeliveryInput, MediaError> {
        let source = self.dispatch_source(job, now_ms)?;
        let kind = source.kind.ok_or(MediaError::Unavailable)?;
        let (ordinal, sealed): (u64, bool) = self.storage.db.query_row(
            "SELECT next_transfer_part, manifest_sealed FROM media_jobs WHERE id = ?",
            [job.0],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let target = TransferPartId { job, ordinal };
        let expected = if sealed {
            Some(read_part(&self.storage.db, target)?)
        } else {
            None
        };
        let media = self.get(source.media, "ready")?;
        let claim = self.source_claim(&media);
        let archive_digest = if kind == SourceKind::Archive && media.handoff {
            let digest: Vec<u8> = self
                .storage
                .db
                .query_row(
                    "SELECT digest FROM recording_outcomes
                 WHERE media = ? AND claim = ? AND generation = ? AND closed_ms = ? AND bytes = ?",
                    (
                        media.id.0,
                        &claim.identity,
                        media.output_generation,
                        media.closed_ms,
                        media.source_bytes,
                    ),
                    |row| row.get(0),
                )
                .optional()?
                .ok_or(MediaError::Unavailable)?;
            Some(digest.try_into().map_err(|_| MediaError::File)?)
        } else {
            None
        };
        Ok(DeliveryInput {
            source,
            media,
            claim,
            kind,
            archive_digest,
            target,
            expected,
        })
    }

    pub(crate) fn select_delivery_input(
        &mut self,
        job: MediaJobId,
        now_ms: i64,
        deadline: Instant,
    ) -> Result<DeliverySelection, MediaError> {
        self.require_lease_slot(job)?;
        let input = self.delivery_input(job, now_ms)?;
        let lease = self.reserve_upload_lease(job, &input.media, deadline);
        Ok(DeliverySelection {
            input,
            lease,
            video_max_bytes: self.delivery.video_max_bytes,
        })
    }

    pub(crate) fn admit_selected_delivery(
        &mut self,
        selection: &DeliverySelection,
        now_ms: i64,
        commit: impl FnOnce(Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<(AttemptId, i64), MediaError> {
        let remaining = selection
            .lease
            .deadline()
            .saturating_duration_since(Instant::now());
        let deadline_ms = now_ms.saturating_add(remaining.as_nanos().div_ceil(1_000_000) as i64);
        let attempt = self.charge_delivery(selection, now_ms, deadline_ms, commit)?;
        Ok((attempt, deadline_ms))
    }

    pub(crate) fn expire_selected_source(
        &mut self,
        selection: &DeliverySelection,
        now_ms: i64,
        commit: impl FnOnce(Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        let tx = Transaction::new_unchecked(&self.storage.db, TransactionBehavior::Immediate)?;
        self.recheck_selection(selection, now_ms)?;
        require_update(tx.execute(
            "UPDATE media_jobs SET expiry = 'missing', retry_at_ms = 0, notice_pending = 1
             WHERE id = ? AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
            [selection.input.target.job.0],
        )?)?;
        commit(tx)?;
        self.wake_delivery();
        Ok(())
    }

    fn recheck_selection(
        &self,
        selection: &DeliverySelection,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        if !Arc::ptr_eq(&self.owner, &selection.lease.owner) {
            return Err(MediaError::Unavailable);
        }
        let saved = &selection.input;
        let current = self.delivery_input(saved.target.job, now_ms)?;
        if current.source != saved.source
            || current.target != saved.target
            || current.expected != saved.expected
            || current.media.source_bytes != saved.media.source_bytes
            || current.media.output_generation != saved.media.output_generation
            || current.media.closed_ms != saved.media.closed_ms
            || current.archive_digest != saved.archive_digest
            || current.claim.path != saved.claim.path
            || current.claim.identity != saved.claim.identity
            || current.claim.digest != saved.claim.digest
            || Instant::now() >= selection.lease.deadline()
        {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn charge_delivery(
        &mut self,
        selection: &DeliverySelection,
        now_ms: i64,
        deadline_ms: i64,
        commit: impl FnOnce(Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<AttemptId, MediaError> {
        let job = selection.input.target.job;
        // Take the write lock before rechecking the publication on this
        // connection. Lock contention can outlast the file verification.
        let tx = Transaction::new_unchecked(&self.storage.db, TransactionBehavior::Immediate)?;
        self.recheck_selection(selection, now_ms)?;
        require_update(tx.execute(
            "UPDATE media_jobs SET attempt_count = attempt_count + 1
             WHERE id = ? AND retry_at_ms <= ? AND attempt_count < ?
               AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)
               AND NOT EXISTS (SELECT 1 FROM delivery_attempts a
                               WHERE a.job = media_jobs.id AND a.outcome IS NULL)",
            (job.0, now_ms, self.delivery.max_attempts),
        )?)?;
        tx.execute(
            "INSERT INTO delivery_attempts(job, started_ms, deadline_ms) VALUES (?, ?, ?)",
            (job.0, now_ms, deadline_ms),
        )?;
        let attempt = AttemptId(tx.last_insert_rowid());
        if selection.is_recorder_archive() && !selection.lease.recorder_archive_current() {
            return Err(MediaError::Unavailable);
        }
        commit(tx)?;

        Ok(attempt)
    }

    pub(crate) fn check_open_delivery(
        &mut self,
        prep: &Preparation,
        result: Result<bool, MediaError>,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        let (reason, error) = match result {
            Ok(true) => return Ok(()),
            Ok(false) => (Failed::MissingSource, MediaError::File),
            Err(error) if expired(self.preparation_lease(prep)?, prep.deadline_ms, now_ms) => {
                (Failed::PreparationTimeout, error)
            }
            Err(error) => (Failed::Preparation, error),
        };
        self.fail_attempt(Active::preparation(prep), reason, now_ms)?;
        Err(error)
    }

    /// Build the ordered manifest once, with one descriptor row per call.
    /// An interrupted unsealed manifest is discarded with the attempt.
    pub fn record_delivery_part(
        &mut self,
        prep: &mut Preparation,
        part: PartDescription,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        let lease = self.preparation_lease(prep)?;
        let ordinal = prep
            .next_manifest_ordinal()
            .ok_or(MediaError::Unavailable)?;
        if expired(lease, prep.deadline_ms, now_ms)
            || part.bytes == 0
            || part.bytes > prep.video_max_bytes
            || part.source.start >= part.source.end
            || part.source.end > i64::MAX as u64
        {
            return Err(MediaError::Unavailable);
        }

        let tx = self.storage.db.transaction()?;
        require_update(tx.execute(
            "INSERT INTO delivery_parts(job, ordinal, source_start, source_end, bytes, fingerprint, is_last)
             SELECT job, ?, ?, ?, ?, ?, ? FROM delivery_attempts
             WHERE id = ? AND job = ? AND part IS NULL AND outcome IS NULL",
            params![ordinal, part.source.start, part.source.end, part.bytes, part.sha256, part.last,
                prep.attempt.0, prep.target.job.0],
        )?)?;
        let expected = if part.last {
            tx.execute(
                "UPDATE media_jobs SET manifest_sealed = 1 WHERE id = ?",
                [prep.target.job.0],
            )?;
            Some(read_part(&tx, prep.target)?)
        } else {
            None
        };
        tx.commit()?;
        prep.expected = expected;
        prep.manifest_next += 1;
        prep.manifest_previous = Some(part.source);
        Ok(())
    }

    /// Record a preparation failure after the adapter operation stops.
    pub fn fail_delivery_preparation(
        &mut self,
        prep: &Preparation,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        let lease = self.preparation_lease(prep)?;
        let reason = if expired(lease, prep.deadline_ms, now_ms) {
            Failed::PreparationTimeout
        } else {
            Failed::Preparation
        };
        self.fail_attempt(Active::preparation(prep), reason, now_ms)
    }

    /// Revalidate dispatch and commit the marker before returning a send reader.
    /// Dispatch retains the charged attempt, original deadline and source lease.
    pub fn dispatch_delivery<P: Read>(
        &mut self,
        prep: &mut Preparation,
        payload: VerifiedPayload<P>,
        now_ms: i64,
    ) -> Result<Dispatch<P>, MediaError> {
        self.mark_delivery_dispatch(prep, &payload, now_ms)?;
        prep.take_dispatch(payload)
    }

    pub(crate) fn mark_delivery_dispatch<P>(
        &mut self,
        prep: &Preparation,
        payload: &VerifiedPayload<P>,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        let lease = self.preparation_lease(prep)?;
        if !payload.lease_identity.ptr_eq(&lease.identity()) {
            return Err(MediaError::Unavailable);
        }
        if lease.recorder_archive().is_some() && !lease.recorder_archive_current() {
            return Err(MediaError::Unavailable);
        }
        let denial = if expired(lease, prep.deadline_ms, now_ms) {
            Some(Failed::PreparationTimeout)
        } else {
            match self.dispatch_source(prep.target.job, now_ms) {
                Ok(_) => None,
                Err(MediaError::Unavailable) => Some(Failed::GuardDenied),
                Err(error) => return Err(error),
            }
        };
        if let Some(reason) = denial {
            self.fail_attempt(Active::preparation(prep), reason, now_ms)?;
            return Err(MediaError::Unavailable);
        }
        require_update(self.storage.db.execute(
            "UPDATE delivery_attempts SET part = ?, dispatched_ms = ?
             WHERE id = ? AND job = ? AND part IS NULL AND outcome IS NULL
               AND EXISTS (SELECT 1 FROM delivery_parts
                           WHERE job = ? AND ordinal = ? AND receipt IS NULL)",
            params![
                prep.target.ordinal,
                now_ms,
                prep.attempt.0,
                prep.target.job.0,
                prep.target.job.0,
                prep.target.ordinal
            ],
        )?)?;
        Ok(())
    }

    pub(crate) fn delivery_can_start<P>(
        &self,
        dispatch: &Dispatch<P>,
        now_ms: i64,
    ) -> Result<bool, MediaError> {
        if expired(&dispatch.lease, dispatch.deadline_ms, now_ms)
            || (dispatch.lease.recorder_archive().is_some()
                && !dispatch.lease.recorder_archive_current())
        {
            return Ok(false);
        }
        match self.dispatch_source(dispatch.part.job, now_ms) {
            Ok(_) => Ok(true),
            Err(MediaError::Unavailable) => Ok(false),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn finish_unstarted_dispatch<P>(
        &mut self,
        dispatch: &Dispatch<P>,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        self.fail_attempt(
            Active {
                id: dispatch.attempt,
                job: dispatch.part.job,
                part: Some(dispatch.part.ordinal),
            },
            Failed::DispatchNotStarted,
            now_ms,
        )
    }

    /// Persist the classified completion. Retry a failed database write with
    /// the same completion handle.
    pub fn finish_delivery(&mut self, completion: &DeliveryCompletion) -> Result<(), MediaError> {
        self.finish_delivery_checked(completion, true, |tx| Ok(tx.commit()?))
    }

    pub(crate) fn finish_delivery_checked(
        &mut self,
        completion: &DeliveryCompletion,
        route_current: bool,
        commit: impl FnOnce(rusqlite::Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        self.check_delivery_lease(&completion.lease)?;
        let active = Active::dispatch(completion);
        let failure = match &completion.outcome {
            None => Failed::DispatchTimeout,
            Some(SendOutcome::Accepted(_)) if !route_current => {
                completion.lease.set_receipt_pending(false);
                Failed::DispatchInterrupted
            }
            Some(SendOutcome::Accepted(receipt)) => {
                match self.confirm_delivery(active, completion.part, receipt, commit) {
                    Ok(()) => {
                        completion.lease.set_receipt_pending(false);
                        return Ok(());
                    }
                    Err(MediaError::Unavailable) => {
                        completion.lease.set_receipt_pending(false);
                        Failed::DispatchInterrupted
                    }
                    Err(error) => return Err(error),
                }
            }
            Some(SendOutcome::Transient) => Failed::Transient,
            Some(SendOutcome::NotStarted) => Failed::DispatchNotStarted,
            Some(SendOutcome::RateLimited(delay)) => Failed::RateLimited(*delay),
            Some(SendOutcome::Ambiguous) => Failed::Ambiguous,
            Some(SendOutcome::Rejected) => Failed::Rejected,
        };
        self.fail_attempt(active, failure, completion.completed_ms)
    }

    pub fn delivery_status(&self, job: MediaJobId) -> Result<DeliveryStatus, MediaError> {
        let mut status = self.storage
            .db
            .query_row(
                "SELECT confirmed, coalesce(expiry, delivery_failure), nullif(retry_at_ms, 0), possible_duplicate,
                    ambiguity_notice_pending, notice_pending
             FROM media_jobs WHERE id = ? AND kind != 'legacy_spool'",
                [job.0],
                |row| {
                    let reason: Option<String> = row.get(1)?;
                    let failure = delivery_failure(reason.as_deref())?;
                    Ok(DeliveryStatus {
                        confirmed: row.get(0)?,
                        failure,
                        retry_at_ms: row.get(2)?,
                        possible_duplicate: row.get(3)?,
                        ambiguity_notice_pending: row.get(4)?,
                        failure_notice_pending: row.get(5)?,
                    })
                },
            )
            .optional()?
            .ok_or(MediaError::Unavailable)?;
        if let Some(notice) = self.dispatched_notice.upgrade()
            && let NoticeKind::Job {
                job: dispatched,
                failure,
                possible_duplicate,
            } = notice.kind
            && dispatched == job
        {
            status.failure_notice_pending |= failure.is_some() && failure == status.failure;
            status.ambiguity_notice_pending |= possible_duplicate;
        }
        Ok(status)
    }

    pub fn delivery_receipt(&self, part: TransferPartId) -> Result<Option<Receipt>, MediaError> {
        let receipt = self
            .storage
            .db
            .query_row(
                "SELECT receipt FROM delivery_parts WHERE job = ? AND ordinal = ?",
                (part.job.0, part.ordinal),
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        Ok(receipt.and_then(Receipt::new))
    }

    pub(crate) fn diagnostic_archive_open(
        &self,
        incident: IncidentId,
        media: MediaId,
    ) -> Result<bool, MediaError> {
        Ok(self.storage.db.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM media m JOIN event_parts p ON p.id = m.part
                 WHERE m.id = ?1 AND p.incident_id = ?2 AND m.phase = 'writing'
                   AND m.handoff = 1 AND m.closed_ms IS NULL AND m.handoff_closed_ms IS NULL
                   AND m.recording_stop_ns IS NULL AND m.seal_bytes = 0
             )",
            (media.0, incident.0),
            |row| row.get(0),
        )?)
    }

    /// Match a diagnostic offer against the checked job, source revision and attempt.
    /// The same row joins prove durable acceptance when a receipt is supplied.
    pub(crate) fn diagnostic_dispatch(
        &self,
        media: crate::service::EventMedia,
        route: RouteId,
        part: TransferPartId,
        attempt: AttemptId,
        receipt: Option<&str>,
    ) -> Result<bool, MediaError> {
        let kind = match media.kind {
            crate::service::EventMediaKind::Recording => "archive",
            crate::service::EventMediaKind::Preview => "preview",
        };
        Ok(self.storage.db.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM delivery_attempts a
                 JOIN media_jobs j ON j.id = a.job
                 JOIN delivery_parts p ON p.job = a.job AND p.ordinal = a.part
                 WHERE a.id = ?1 AND a.job = ?2 AND a.part = ?3
                   AND j.media_key = ?4 AND j.incident_key = ?5 AND j.route = ?6 AND j.kind = ?7
                   AND p.is_last AND a.dispatched_ms IS NOT NULL AND (
                       (?8 IS NULL AND a.outcome IS NULL AND p.receipt IS NULL) OR
                       (a.outcome = 'accepted' AND p.receipt = ?8 AND j.confirmed = 1)
                   )
             )",
            (
                attempt.0,
                part.job.0,
                part.ordinal,
                media.revision,
                media.event.0,
                route.0,
                kind,
                receipt,
            ),
            |row| row.get(0),
        )?)
    }

    // The configured limit may have fallen since a retry was recorded.
    pub(super) fn recover_attempt_budget_page(
        &mut self,
        sweep: &mut super::Sweep,
    ) -> Result<bool, MediaError> {
        let tx = self.storage.db.transaction()?;
        let mut page = *sweep;
        let jobs = page.page(
            &tx,
            "SELECT coalesce(max(id), 0) FROM media_jobs",
            "SELECT id, attempt_count FROM media_jobs INDEXED BY delivery_open_jobs_by_id
             WHERE kind IN ('archive', 'preview')
               AND confirmed = 0 AND expiry IS NULL AND delivery_failure IS NULL
               AND id > ? AND id <= ? ORDER BY id LIMIT ?",
            |row| row.get::<_, u32>(1),
        )?;
        for (id, count) in jobs {
            if count >= self.delivery.max_attempts {
                tx.execute(
                    "UPDATE media_jobs SET delivery_failure = 'exhausted',
                            notice_pending = 1, retry_at_ms = 0
                     WHERE id = ? AND EXISTS (
                         SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id
                     )",
                    [id],
                )?;
            }
        }
        tx.commit()?;
        *sweep = page;
        Ok(sweep.more())
    }

    pub(super) fn replay_attempt_page(&mut self, now_ms: i64) -> Result<bool, MediaError> {
        let mut sweep = self.delivery_attempts;
        let active = sweep.page(
            &self.storage.db,
            "SELECT coalesce(max(id), 0) FROM delivery_attempts",
            "SELECT id, job, part FROM delivery_attempts
             WHERE outcome IS NULL AND id > ? AND id <= ? ORDER BY id LIMIT ?",
            Active::row,
        )?;
        for (_, active) in active {
            if self
                .leases
                .get(&active.job)
                .is_none_or(|(_, lease)| lease.strong_count() == 0)
            {
                self.interrupt_attempt(active, now_ms)?;
            }
        }
        self.delivery_attempts = sweep;
        Ok(sweep.more())
    }

    fn interrupt_attempt(&mut self, active: Active, now_ms: i64) -> Result<(), MediaError> {
        self.fail_attempt(active, active.interruption(), now_ms)
    }

    fn preparation_lease<'a>(&self, prep: &'a Preparation) -> Result<&'a UploadLease, MediaError> {
        let lease = prep.lease.as_ref().ok_or(MediaError::Unavailable)?;
        self.check_delivery_lease(lease)?;
        Ok(lease)
    }

    fn check_delivery_lease(&self, lease: &UploadLease) -> Result<(), MediaError> {
        if !Arc::ptr_eq(&self.owner, &lease.owner) {
            return Err(MediaError::Unavailable);
        }
        Ok(())
    }

    fn confirm_delivery(
        &mut self,
        active: Active,
        part: TransferPartId,
        receipt: &Receipt,
        commit: impl FnOnce(rusqlite::Transaction<'_>) -> Result<(), MediaError>,
    ) -> Result<(), MediaError> {
        let tx = self.storage.db.transaction()?;
        active.finish(&tx, "accepted", None)?;
        let last = tx.query_row(
            "UPDATE delivery_parts SET receipt = ? WHERE job = ? AND ordinal = ? AND receipt IS NULL
             RETURNING is_last",
            (receipt.as_str(), part.job.0, part.ordinal), |row| row.get::<_, bool>(0),
        ).optional()?.ok_or(MediaError::Unavailable)?;
        require_update(tx.execute(
            "UPDATE media_jobs SET next_transfer_part = next_transfer_part + 1, attempt_count = 0,
                    retry_at_ms = 0, confirmed = ?
             WHERE id = ? AND next_transfer_part = ? AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)
               AND NOT EXISTS (SELECT 1 FROM delivery_route_policy p
                               WHERE p.route = media_jobs.route AND media_jobs.id <= p.revoked_job)",
            (last, part.job.0, part.ordinal),
        )?)?;
        commit(tx)?;
        self.wake_delivery();
        Ok(())
    }

    fn fail_attempt(
        &mut self,
        active: Active,
        reason: Failed,
        now_ms: i64,
    ) -> Result<(), MediaError> {
        let cutoff = self.delivery_age_cutoff(now_ms);
        let tx = self.storage.db.transaction()?;
        let (count, open, sealed, route, closed_ms, revoked, owned_expiry) = tx.query_row(
            "SELECT j.attempt_count, EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = j.id),
                    j.manifest_sealed, j.route, m.closed_ms,
                    EXISTS (SELECT 1 FROM delivery_route_policy p
                            WHERE p.route = j.route AND j.id <= p.revoked_job),
                    CASE WHEN m.owned_preview = 1 THEN coalesce(r.expires_ms, 9223372036854775807) END
             FROM media_jobs j LEFT JOIN media m ON m.id = j.media
             LEFT JOIN owned_preview_requests r ON m.spool_incident = r.incident WHERE j.id = ?",
            [active.job.0],
            |row| {
                Ok((
                    row.get::<_, u32>(0)?,
                    row.get::<_, bool>(1)?,
                    row.get::<_, bool>(2)?,
                    RouteId(row.get::<_, i64>(3)? as u64),
                    row.get::<_, Option<i64>>(4)?,
                    row.get::<_, bool>(5)?,
                    row.get::<_, Option<i64>>(6)?,
                ))
            },
        )?;
        let elapsed = owned_expiry.map_or_else(
            || closed_ms.is_some_and(|closed| closed <= cutoff),
            |expiry| expiry <= now_ms,
        );
        let expiry = if elapsed {
            Some("retention")
        } else {
            matches!(reason, Failed::MissingSource).then_some("missing")
        };
        let revoked = revoked || !self.storage.delivery_routes.contains(&route);
        let failure = if expiry.is_some() {
            None
        } else if revoked {
            Some("revoked")
        } else {
            match reason {
                Failed::Rejected => Some("rejected"),
                _ if count >= self.delivery.max_attempts => Some("exhausted"),
                _ => None,
            }
        };
        let retry = (open && expiry.is_none() && failure.is_none()).then(|| {
            let delay = match reason {
                Failed::RateLimited(delay) => delay,
                _ => Duration::ZERO,
            };
            self.delivery.retry_at(now_ms, count, delay)
        });
        finish_failed_attempt(&tx, active, reason, retry, sealed)?;
        if open {
            tx.execute(
                "UPDATE media_jobs SET delivery_failure = ?, expiry = ?, retry_at_ms = ?,
                        notice_pending = notice_pending OR ? OR ?
                 WHERE id = ? AND EXISTS (SELECT 1 FROM pending_media_jobs p WHERE p.id = media_jobs.id)",
                (
                    failure,
                    expiry,
                    retry.unwrap_or(0),
                    expiry.is_some() && (!elapsed || !revoked),
                    failure.is_some(),
                    active.job.0,
                ),
            )?;
        }
        tx.commit()?;
        self.wake_delivery();
        Ok(())
    }
}

fn finish_failed_attempt(
    tx: &Transaction<'_>,
    active: Active,
    reason: Failed,
    retry: Option<i64>,
    sealed: bool,
) -> Result<(), MediaError> {
    active.finish(tx, reason.outcome(), retry)?;
    if !sealed {
        tx.execute("DELETE FROM delivery_parts WHERE job = ?", [active.job.0])?;
    }
    if reason.ambiguous() {
        tx.execute(
            "UPDATE media_jobs SET possible_duplicate = 1, ambiguity_notice_pending = 1
                 WHERE id = ? AND possible_duplicate = 0",
            [active.job.0],
        )?;
    }
    Ok(())
}

pub(super) fn delivery_failure(reason: Option<&str>) -> rusqlite::Result<Option<DeliveryFailure>> {
    Ok(Some(match reason {
        None => return Ok(None),
        Some("exhausted") => DeliveryFailure::Exhausted,
        Some("rejected") => DeliveryFailure::Rejected,
        Some("revoked") => DeliveryFailure::Revoked,
        Some("retention") => DeliveryFailure::Retention,
        Some("retired") => DeliveryFailure::Retired,
        Some("missing") => DeliveryFailure::Missing,
        Some(_) => return Err(rusqlite::Error::InvalidQuery),
    }))
}

fn expired(lease: &UploadLease, deadline_ms: i64, now_ms: i64) -> bool {
    now_ms >= deadline_ms || Instant::now() >= lease.deadline()
}

fn require_update(updated: usize) -> Result<(), MediaError> {
    if updated != 1 {
        return Err(MediaError::Unavailable);
    }
    Ok(())
}

fn read_part(
    db: &rusqlite::Connection,
    part: TransferPartId,
) -> Result<PartDescription, MediaError> {
    Ok(db.query_row(
        "SELECT source_start, source_end, bytes, fingerprint, is_last FROM delivery_parts
         WHERE job = ? AND ordinal = ?",
        (part.job.0, part.ordinal),
        |row| {
            Ok(PartDescription {
                source: SourceSpan {
                    start: row.get(0)?,
                    end: row.get(1)?,
                },
                bytes: row.get(2)?,
                sha256: row.get(3)?,
                last: row.get(4)?,
            })
        },
    )?)
}
