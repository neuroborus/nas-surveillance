//! Transport-neutral preparation and dispatch checkpoints for automatic delivery.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptId(pub(crate) i64);

impl fmt::Display for AttemptId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryStatus {
    pub confirmed: bool,
    pub failure: Option<DeliveryFailure>,
    pub retry_at_ms: Option<i64>,
    pub possible_duplicate: bool,
    /// Includes a live dispatch while its outcome or retry restoration is pending.
    pub ambiguity_notice_pending: bool,
    /// Includes a live dispatch for the current failure.
    pub failure_notice_pending: bool,
}

mod adapter;
mod scheduler;

pub use adapter::{
    CheckedDeliveryAdapter, DeliveryAdapter, DeliveryCompletion, DeliveryFailure, DeliveryNotice,
    Dispatch, NoticeKind, NoticeOutcome, PartDescription, PartRequest, PayloadError, PayloadIo,
    Preparation, PreparedPart, PreparedReader, PreviewFailure, Receipt, SendOutcome, SourceKind,
    SourceReader, SourceSpan, TransferPartId, VerifiedPayload,
};
#[cfg(test)]
pub(crate) use scheduler::Checkpoint;
pub(crate) use scheduler::{DeliveryFault, DeliverySignal, ReportDeliveryFault};
pub use scheduler::{DeliveryHandle, DeliveryLoop, Operation};
