//! Transport-neutral adapter protocol for automatic delivery.

use std::{
    fmt,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Take},
    sync::{Arc, Weak, atomic::AtomicBool},
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};

use crate::{
    orchestrator::RouteId,
    storage::{IncidentId, MediaJobId, TransferReservation, TransferSpool, UploadLease},
};

use super::{AttemptId, scheduler::Operation};

/// A stable identifier within this database, suitable for captions and status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TransferPartId {
    pub job: MediaJobId,
    pub ordinal: u64,
}

impl fmt::Display for TransferPartId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.job, self.ordinal)
    }
}

/// Reproducible, half-open source coordinates. An adapter uses the same units
/// for every preparation of a source, for example bytes or media timestamps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceSpan {
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartDescription {
    pub source: SourceSpan,
    pub bytes: u64,
    pub sha256: [u8; 32],
    pub last: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadError {
    /// The preparation could not reserve its required resources.
    Admission,
    Io,
    Deadline,
    Size,
    Changed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryFailure {
    Exhausted,
    Rejected,
    Revoked,
    Retention,
    Retired,
    Missing,
}

impl DeliveryFailure {
    pub(crate) fn storage_reason(self) -> &'static str {
        match self {
            Self::Exhausted => "exhausted",
            Self::Rejected => "rejected",
            Self::Revoked => "revoked",
            Self::Retention => "retention",
            Self::Retired => "retired",
            Self::Missing => "missing",
        }
    }
}

/// An opaque, bounded acknowledgement assigned by a transport.
pub struct Receipt(String);

impl Receipt {
    pub fn new(value: String) -> Option<Self> {
        (!value.is_empty() && value.len() <= 256).then_some(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

pub enum SendOutcome {
    Accepted(Receipt),
    /// The adapter stopped before starting any outbound request for this part.
    NotStarted,
    Transient,
    RateLimited(Duration),
    /// The transport cannot establish whether the remote accepted the part.
    Ambiguous,
    Rejected,
}

/// Bounded access to a preparation's checked source descriptor.
pub struct SourceReader<'a> {
    lease: &'a mut UploadLease,
    operation: Option<&'a Operation>,
    job: MediaJobId,
    kind: SourceKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceKind {
    Preview,
    Archive,
}

impl<'a> SourceReader<'a> {
    pub(crate) fn from_lease(
        lease: &'a mut UploadLease,
        job: MediaJobId,
        kind: SourceKind,
    ) -> Self {
        Self {
            lease,
            operation: None,
            job,
            kind,
        }
    }

    pub fn byte_len(&self) -> u64 {
        self.lease.byte_len()
    }

    pub fn job(&self) -> MediaJobId {
        self.job
    }

    pub fn kind(&self) -> SourceKind {
        self.kind
    }

    pub(crate) fn file(&self) -> Option<&File> {
        self.lease.file()
    }

    pub(crate) fn recorder_archive(&self) -> Option<crate::storage::FileVersion> {
        self.lease.recorder_archive()
    }

    pub(crate) fn operation(&self) -> Option<&'a Operation> {
        self.operation
    }

    pub(super) fn with_operation(mut self, operation: &'a Operation) -> Self {
        self.operation = Some(operation);
        self
    }

    fn check_cancelled(&self) -> io::Result<()> {
        if let Some(operation) = self.operation {
            operation.check()?;
        }
        Ok(())
    }
}

impl Read for SourceReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.check_cancelled()?;
        let result = self.lease.read(buf);
        self.check_cancelled()?;
        result
    }
}

impl Seek for SourceReader<'_> {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.check_cancelled()?;
        let result = self.lease.seek(position);
        self.check_cancelled()?;
        result
    }
}

/// One job-owned preparation charge. The coordinator retains this value
/// until preparation stops, then records failure or hands it to dispatch.
pub struct Preparation {
    pub(crate) lease: Option<UploadLease>,
    pub(crate) attempt: AttemptId,
    pub(crate) deadline_ms: i64,
    pub(crate) route: RouteId,
    pub(crate) video_max_bytes: u64,
    pub(crate) target: TransferPartId,
    pub(crate) kind: SourceKind,
    pub(crate) expected: Option<PartDescription>,
    pub(crate) manifest_next: u64,
    pub(crate) manifest_previous: Option<SourceSpan>,
}

impl Preparation {
    pub fn attempt(&self) -> AttemptId {
        self.attempt
    }

    /// The input bound and deadline are attached to the checked descriptor.
    pub fn source(&mut self) -> Option<SourceReader<'_>> {
        self.lease
            .as_mut()
            .map(|lease| SourceReader::from_lease(lease, self.target.job, self.kind))
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.lease.as_ref().map(UploadLease::deadline)
    }

    pub fn video_max_bytes(&self) -> u64 {
        self.video_max_bytes
    }

    /// While creating the initial manifest, record one description at a time
    /// in ordinal order. The part IDs are available once the manifest is sealed.
    pub fn next_manifest_ordinal(&self) -> Option<u64> {
        self.expected.is_none().then_some(self.manifest_next)
    }

    pub fn next_part(&self) -> Option<(TransferPartId, PartDescription)> {
        self.expected.map(|expected| (self.target, expected))
    }

    /// Inspect a payload using fixed-size reads and rewind it for subsequent use.
    /// Drop each payload after describing it when building the initial manifest.
    pub fn describe(
        &self,
        source: SourceSpan,
        last: bool,
        payload: &mut (impl Read + Seek),
    ) -> Result<PartDescription, PayloadError> {
        let deadline = self.deadline().ok_or(PayloadError::Deadline)?;
        let (bytes, sha256) = fingerprint(payload, self.video_max_bytes, deadline)?;
        Ok(PartDescription {
            source,
            bytes,
            sha256,
            last,
        })
    }

    /// Verify the actual payload before handing it to the transport. The
    /// adapter supplies an exclusively owned, immutable payload reader.
    pub fn verify<P: Read + Seek>(
        &self,
        source: SourceSpan,
        last: bool,
        mut payload: P,
    ) -> Result<VerifiedPayload<P>, PayloadError> {
        let expected = self.expected.ok_or(PayloadError::Changed)?;
        if expected.source != source
            || expected.last != last
            || expected != self.describe(source, last, &mut payload)?
        {
            return Err(PayloadError::Changed);
        }
        Ok(VerifiedPayload {
            lease_identity: self
                .lease
                .as_ref()
                .ok_or(PayloadError::Deadline)?
                .identity(),
            payload: payload.take(expected.bytes),
        })
    }
}

impl Preparation {
    pub(crate) fn take_dispatch<P>(
        &mut self,
        payload: VerifiedPayload<P>,
    ) -> Result<Dispatch<P>, crate::storage::MediaError> {
        let lease = self
            .lease
            .take()
            .ok_or(crate::storage::MediaError::Unavailable)?;
        Ok(Dispatch {
            lease,
            attempt: self.attempt,
            part: self.target,
            route: self.route,
            deadline_ms: self.deadline_ms,
            bytes: payload.payload.limit(),
            payload: payload.payload,
        })
    }
}

/// A verified immutable payload, bound to the preparation that verified it.
pub struct VerifiedPayload<P> {
    pub(crate) lease_identity: Weak<AtomicBool>,
    pub(crate) payload: Take<P>,
}

/// An authorized send whose dispatch marker is durable. The transport reads
/// only the prepared payload. Keep this value until the transport stops.
pub struct Dispatch<P> {
    // Close the prepared payload before releasing the source lease.
    pub(crate) payload: Take<P>,
    pub(crate) lease: UploadLease,
    pub(crate) attempt: AttemptId,
    pub(crate) part: TransferPartId,
    pub(crate) route: RouteId,
    pub(crate) deadline_ms: i64,
    pub(crate) bytes: u64,
}

/// A stopped transport's result, classified at completion and retained across
/// database write retries. This handle keeps the attempt's source lease alive.
pub struct DeliveryCompletion {
    pub(crate) lease: UploadLease,
    pub(crate) attempt: AttemptId,
    pub(crate) part: TransferPartId,
    pub(crate) completed_ms: i64,
    pub(crate) outcome: Option<SendOutcome>,
}

impl<P> Dispatch<P> {
    pub fn attempt(&self) -> AttemptId {
        self.attempt
    }

    pub fn part(&self) -> TransferPartId {
        self.part
    }

    pub fn route(&self) -> RouteId {
        self.route
    }

    pub fn byte_len(&self) -> u64 {
        self.bytes
    }

    pub fn deadline(&self) -> Instant {
        self.lease.deadline()
    }

    /// Capture the result when the transport stops. A late result is treated
    /// as uncertain acceptance unless the adapter never started a request.
    pub fn complete(self, outcome: SendOutcome, now_ms: i64) -> DeliveryCompletion {
        let known_unstarted = matches!(outcome, SendOutcome::NotStarted);
        let on_time = now_ms < self.deadline_ms && Instant::now() < self.deadline();
        self.lease
            .set_receipt_pending(on_time && matches!(outcome, SendOutcome::Accepted(_)));
        drop(self.payload);
        DeliveryCompletion {
            lease: self.lease,
            attempt: self.attempt,
            part: self.part,
            completed_ms: now_ms,
            outcome: (known_unstarted || on_time).then_some(outcome),
        }
    }
}

impl<P: Read> Read for Dispatch<P> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if Instant::now() >= self.deadline() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let count = self.payload.read(buf)?;
        if count == 0 && !buf.is_empty() && self.payload.limit() != 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(count)
    }
}

pub(super) fn fingerprint(
    payload: &mut (impl Read + Seek),
    max_bytes: u64,
    deadline: Instant,
) -> Result<(u64, [u8; 32]), PayloadError> {
    payload
        .seek(SeekFrom::Start(0))
        .map_err(|_| PayloadError::Io)?;
    let mut bounded = payload.take(max_bytes + 1);
    let mut buffer = [0; 16 * 1024];
    let mut hash = Sha256::new();
    loop {
        if Instant::now() >= deadline {
            return Err(PayloadError::Deadline);
        }
        let count = match bounded.read(&mut buffer) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => result.map_err(|_| PayloadError::Io)?,
        };
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
    }
    let bytes = max_bytes + 1 - bounded.limit();
    if bytes == 0 || bytes > max_bytes {
        return Err(PayloadError::Size);
    }
    bounded
        .into_inner()
        .seek(SeekFrom::Start(0))
        .map_err(|_| PayloadError::Io)?;
    if Instant::now() >= deadline {
        return Err(PayloadError::Deadline);
    }
    Ok((bytes, hash.finalize().into()))
}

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
    pub(super) payload: P,
    pub(super) operation: Arc<Operation>,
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

pub(crate) struct Checked<A>(pub(super) A);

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryNotice {
    pub route: RouteId,
    pub kind: NoticeKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoticeKind {
    Job {
        job: MediaJobId,
        failure: Option<DeliveryFailure>,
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
