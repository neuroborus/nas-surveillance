use std::sync::Arc;

use super::{BotClient, Error, Failure, StreamMedia, VideoOptions, private_chat_id};
use crate::{
    delivery::{
        CheckedDeliveryAdapter, DeliveryAdapter, DeliveryNotice, Dispatch, NoticeKind,
        NoticeOutcome, Operation, PartRequest, PayloadError, PreparedPart, PreparedReader, Receipt,
        SendOutcome, SourceReader,
    },
    orchestrator::RouteId,
    storage::{TransferReservation, TransferSpool},
    transfer::{DeliveryPayload, direct_delivery, prepare_delivery, prepare_reserved_delivery},
};

/// The hosted Telegram adapter for the durable automatic delivery loop.
pub struct HostedDelivery {
    client: Arc<BotClient>,
    spool: TransferSpool,
}

impl HostedDelivery {
    pub fn new(client: Arc<BotClient>, spool: TransferSpool) -> Self {
        Self { client, spool }
    }
}

impl DeliveryAdapter for HostedDelivery {
    type Payload = DeliveryPayload;

    fn route_verified(&self, route: RouteId) -> bool {
        self.verify_route(route)
    }

    fn bind_route(&self, route: RouteId, operation: &Arc<Operation>) -> bool {
        self.bind_attempt(route, operation)
    }

    fn route_bound(&self, route: RouteId, operation: &Operation) -> bool {
        self.verify_attempt(route, operation)
    }

    fn prepare(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        _operation: &Operation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        prepare_delivery(source, request, video_max_bytes, &self.spool)
    }

    fn shared_transfer_spool(&self) -> Option<&TransferSpool> {
        Some(&self.spool)
    }

    fn prepare_direct(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
    ) -> Option<PreparedPart<Self::Payload>> {
        direct_delivery(source, request, video_max_bytes)
    }

    fn prepare_reserved(
        &self,
        source: SourceReader<'_>,
        request: PartRequest,
        video_max_bytes: u64,
        _operation: &Operation,
        reservation: &TransferReservation,
    ) -> Result<PreparedPart<Self::Payload>, PayloadError> {
        prepare_reserved_delivery(source, request, video_max_bytes, reservation)
    }

    fn send(
        &self,
        dispatch: &mut Dispatch<PreparedReader<Self::Payload>>,
        operation: &Operation,
    ) -> SendOutcome {
        let interval = dispatch.prepared_payload().info().part.interval;
        let duration = (interval.end - interval.start)
            .as_micros()
            .div_ceil(1_000_000);
        let Ok(duration_seconds) = u32::try_from(duration) else {
            return SendOutcome::NotStarted;
        };
        let caption = format!("🎬 <b>Recording part</b> <code>{}</code>", dispatch.part());
        let options = VideoOptions {
            caption: Some(&caption),
            duration_seconds: Some(duration_seconds),
            ..VideoOptions::default()
        };
        if !self.route_bound(dispatch.route(), operation) {
            return SendOutcome::NotStarted;
        }
        match self.client.send_dispatched_video(
            dispatch,
            StreamMedia::HtmlVideo(options),
            operation,
        ) {
            Ok(receipt) if self.route_bound(dispatch.route(), operation) => {
                Receipt::new(receipt.message_id.to_string())
                    .map_or(SendOutcome::Ambiguous, SendOutcome::Accepted)
            }
            Ok(_) => SendOutcome::Ambiguous,
            Err(Error::Terminal(Failure::BotBlocked)) => {
                self.client.verification.block(dispatch.route(), operation);
                SendOutcome::Rejected
            }
            Err(
                Error::NotStarted | Error::Terminal(Failure::RequestSetup | Failure::MediaSize),
            ) => SendOutcome::NotStarted,
            Err(Error::Retryable(_)) => SendOutcome::Transient,
            Err(Error::RateLimited { retry_after }) => SendOutcome::RateLimited(retry_after),
            Err(Error::Ambiguous(_)) => SendOutcome::Ambiguous,
            Err(Error::Terminal(_)) => SendOutcome::Rejected,
        }
    }

    fn notify(&self, notice: DeliveryNotice, operation: &Operation) -> NoticeOutcome {
        if !self.route_bound(notice.route, operation) {
            return NoticeOutcome::Retry;
        }
        let text = match notice.kind {
            NoticeKind::Preview { incident, .. } => format!(
                "⚠️ <b>Event preview unavailable</b>\nEvent <code>{}</code>",
                incident.get()
            ),
            NoticeKind::Job {
                job,
                failure,
                possible_duplicate,
            } => {
                let mut text = format!("⚠️ <b>Recording delivery</b> <code>{job}</code>");
                if failure.is_some() {
                    text.push_str("\n<i>Delivery stopped with parts unconfirmed.</i>");
                }
                if possible_duplicate {
                    text.push_str("\n<i>A retry may duplicate a part from an earlier attempt.</i>");
                }
                text
            }
        };
        match self
            .client
            .send_automatic_html(notice.route, &text, operation)
        {
            Ok(_) => NoticeOutcome::Delivered,
            Err(Error::RateLimited { retry_after }) => NoticeOutcome::RateLimited(retry_after),
            Err(Error::Ambiguous(_)) => NoticeOutcome::Ambiguous,
            Err(Error::NotStarted | Error::Retryable(_) | Error::Terminal(_)) => {
                NoticeOutcome::Retry
            }
        }
    }
}

impl CheckedDeliveryAdapter for HostedDelivery {
    fn verify_route(&self, route: RouteId) -> bool {
        self.spool.is_ready() && self.client.verification.contains(route)
    }

    fn bind_attempt(&self, route: RouteId, operation: &Arc<Operation>) -> bool {
        self.spool.is_ready() && self.client.verification.bind(route, operation)
    }

    fn verify_attempt(&self, route: RouteId, operation: &Operation) -> bool {
        // Closing workspace admission does not revoke a bound receipt.
        self.client.verification.is_bound(route, operation)
    }
}

impl BotClient {
    pub(super) fn send_automatic_html(
        &self,
        route: RouteId,
        text: &str,
        operation: &Operation,
    ) -> Result<super::Receipt, Error> {
        let chat = private_chat_id(route).ok_or(Error::NotStarted)?;
        if !self.verification.is_bound(route, operation) {
            return Err(Error::NotStarted);
        }
        match self.send_html_message(chat, text, &[], None, operation) {
            Err(Error::Terminal(Failure::BotBlocked)) => {
                self.verification.block(route, operation);
                Err(Error::Terminal(Failure::BotBlocked))
            }
            Ok(_) if !self.verification.is_bound(route, operation) => {
                Err(Error::Ambiguous(Failure::Exchange))
            }
            error => error,
        }
    }
}
