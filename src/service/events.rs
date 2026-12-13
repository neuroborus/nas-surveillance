use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{
    config::Settings,
    orchestrator::{ControlOrigin, Denial, RouteId},
    storage::{Incident, IncidentId, StorageError},
};

use super::{
    Admission, Control, Coordinator, EventReader, QueuedNotice, ReplyPort, Request, RequestTicket,
    Signals,
    workers::{PublicationOperation, StorageOperation},
};

pub(super) const EVENT_NOTICES: usize = 32;
const DELIVERY_ATTEMPTS: usize = 16;
const HANDLE_LIFETIME: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventMediaKind {
    Preview,
    Recording,
}

/// Publication identity. An adapter must change the revision when it replaces
/// an output, including removal and republication under the same event ID.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventMedia {
    pub event: IncidentId,
    pub kind: EventMediaKind,
    pub revision: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EventAvailability {
    pub preview_revision: Option<u64>,
    pub recording: Option<FinalizedRecording>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FinalizedRecording {
    pub total_duration: Duration,
    /// Absent if the finalized recording is no longer available.
    pub revision: Option<u64>,
}

impl EventAvailability {
    pub fn revision(self, kind: EventMediaKind) -> Option<u64> {
        match kind {
            EventMediaKind::Preview => self.preview_revision,
            EventMediaKind::Recording => self.recording?.revision,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadyEvent {
    pub incident: Incident,
    pub kind: EventMediaKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventSummary {
    pub incident: Incident,
    pub preview: Option<MediaHandle>,
    pub recording: Option<RecordingSummary>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordingSummary {
    pub total_duration: Duration,
    pub media: Option<MediaHandle>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventNotification {
    pub destination: RouteId,
    pub ready: EventMediaKind,
    pub event: EventSummary,
}

/// An opaque, expiring reference scoped to one service and authorized recipient.
/// Holding a handle does not pin archive storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MediaHandle {
    service: usize,
    recipient: Recipient,
    media: EventMedia,
    expires: Instant,
}

impl MediaHandle {
    pub(crate) fn media(self) -> EventMedia {
        self.media
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryAttempt {
    service: usize,
    sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryOutcome {
    Delivered,
    RetryableFailure,
    TerminalFailure,
    Ambiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryCommand {
    Begin(MediaHandle),
    Report(DeliveryAttempt, DeliveryOutcome),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventCommand {
    Recent,
    Open(MediaHandle),
    Delivery(DeliveryCommand),
}

pub enum EventReply {
    Recent(Vec<EventSummary>),
    Opened(EventReader),
    Delivery {
        attempt: DeliveryAttempt,
        file: EventReader,
    },
    DeliveryReported {
        attempt: DeliveryAttempt,
        outcome: DeliveryOutcome,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventError {
    Denied(Denial),
    Busy,
    Stopped,
    Storage(StorageError),
    Unavailable,
    MediaRead,
    StaleHandle,
    StaleAttempt,
}

type EventResult = Result<EventReply, EventError>;

impl Control {
    /// Submit an operation with the exact actor and route verified by the adapter.
    pub fn submit_event(
        &self,
        origin: ControlOrigin,
        command: EventCommand,
    ) -> Result<RequestTicket<Result<EventReply, EventError>>, Admission> {
        self.enqueue(origin, |reply| {
            Request::Event(EventRequest {
                command: Operation::Requester(command),
                reply,
            })
        })
    }

    /// Open an exact revision already observed by the diagnostic. The same
    /// requester policy and publication lease checks apply as for other opens.
    pub(crate) fn open_diagnostic_revision(
        &self,
        origin: ControlOrigin,
        media: EventMedia,
    ) -> Result<RequestTicket<Result<EventReply, EventError>>, Admission> {
        self.submit_event(
            origin,
            EventCommand::Open(MediaHandle {
                service: self.signals.event_handles.service_id(),
                recipient: Recipient::Requester(origin),
                media,
                expires: Instant::now() + HANDLE_LIFETIME,
            }),
        )
    }

    /// The adapter must independently verify the route at each handoff and
    /// receipt. Use None when route verification fails.
    pub fn submit_automatic_delivery(
        &self,
        verified_destination: Option<RouteId>,
        command: DeliveryCommand,
    ) -> Result<RequestTicket<Result<EventReply, EventError>>, Admission> {
        let origin = ControlOrigin {
            actor: None,
            route: verified_destination,
        };
        self.enqueue(origin, |reply| {
            Request::Event(EventRequest {
                command: Operation::Automatic(command),
                reply,
            })
        })
    }

    /// Take a best-effort readiness notice only for a currently verified and
    /// configured destination. Durable publication and delivery stay downstream.
    pub fn take_event_notification(
        &self,
        verified_destination: Option<RouteId>,
    ) -> Option<EventNotification> {
        self.dequeue_event_notice(verified_destination?)
            .map(|(entry, _)| entry.value)
    }

    pub(crate) fn take_event_notice(&self, route: RouteId) -> Option<super::NoticeHandoff> {
        let (entry, queue) = self.dequeue_event_notice(route)?;
        Some(super::NoticeHandoff {
            notice: super::AutomaticNotice::Event(entry.value),
            queue,
            order: entry.order,
        })
    }

    fn dequeue_event_notice(
        &self,
        route: RouteId,
    ) -> Option<(QueuedNotice<EventNotification>, Arc<()>)> {
        if self.signals.shutdown.load(Ordering::Acquire) {
            return None;
        }
        let mut notices = self.signals.notices.lock().unwrap();
        let destination = notices
            .iter_mut()
            .find(|destination| destination.route == route)?;
        Some((
            destination.events.pop_front()?,
            destination.identity.clone(),
        ))
    }
}

pub(super) struct EventRequest {
    command: Operation,
    reply: ReplyPort<EventResult>,
}

enum Operation {
    Requester(EventCommand),
    Automatic(DeliveryCommand),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Recipient {
    Requester(ControlOrigin),
    Automatic(RouteId),
}

#[derive(Clone, Copy)]
pub(super) struct EventUpdate {
    pub(super) ready: ReadyEvent,
    pub(super) availability: EventAvailability,
}

impl Signals {
    pub(super) fn notify_event(&self, event: EventUpdate) {
        for destination in &mut *self.notices.lock().unwrap() {
            let entry = destination.stamp(EventNotification {
                destination: destination.route,
                ready: event.ready.kind,
                event: self.event_handles.summary(
                    Recipient::Automatic(destination.route),
                    event.ready.incident,
                    event.availability,
                ),
            });
            destination.queue_event(entry);
        }
    }
}

pub(super) struct HandleIssuer(usize);

impl HandleIssuer {
    pub(super) fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        Self(
            NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
                .expect("service identifiers exhausted"),
        )
    }

    pub(super) fn service_id(&self) -> usize {
        self.0
    }

    fn summary(
        &self,
        recipient: Recipient,
        incident: Incident,
        availability: EventAvailability,
    ) -> EventSummary {
        let expires = Instant::now() + HANDLE_LIFETIME;
        let handle = |kind, revision| MediaHandle {
            service: self.0,
            recipient,
            media: EventMedia {
                event: incident.id,
                kind,
                revision,
            },
            expires,
        };
        EventSummary {
            incident,
            preview: availability
                .preview_revision
                .map(|r| handle(EventMediaKind::Preview, r)),
            recording: availability.recording.map(|recording| RecordingSummary {
                total_duration: recording.total_duration,
                media: recording
                    .revision
                    .map(|r| handle(EventMediaKind::Recording, r)),
            }),
        }
    }
}

pub(super) struct Events {
    pending: Option<Pending>,
    attempts: Vec<ActiveAttempt>,
    sequence: u64,
    attempt_timeout: Duration,
}

enum Pending {
    History(ReplyPort<EventResult>),
    Open {
        reply: ReplyPort<EventResult>,
        handle: MediaHandle,
        deliver: bool,
    },
}

struct ActiveAttempt {
    id: DeliveryAttempt,
    recipient: Recipient,
    media: EventMedia,
    expires: Instant,
}

impl Events {
    pub(super) fn new(settings: &Settings) -> Self {
        Self {
            pending: None,
            attempts: Vec::new(),
            sequence: 0,
            attempt_timeout: Duration::from_secs(u64::from(
                settings.delivery().attempt_timeout_seconds,
            )),
        }
    }

    pub(super) fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn stop_pending(&mut self) {
        if let Some(Pending::History(reply) | Pending::Open { reply, .. }) = self.pending.take() {
            reply.reply(Err(EventError::Stopped));
        }
    }
}

impl Coordinator<'_> {
    pub(super) fn request_event(&mut self, request: EventRequest) {
        let EventRequest { command, reply } = request;
        let result = match command {
            Operation::Requester(_) => self
                .authorize_requester(reply.origin)
                .map(|()| Recipient::Requester(reply.origin)),
            Operation::Automatic(_) => self
                .automatic_destination(reply.origin.route)
                .map(Recipient::Automatic),
        };
        let recipient = match result {
            Ok(recipient) if !self.shutting_down => recipient,
            Ok(_) => {
                reply.reply(Err(EventError::Stopped));
                return;
            }
            Err(denial) => {
                reply.reply(Err(EventError::Denied(denial)));
                return;
            }
        };
        let command = match command {
            Operation::Requester(command) => command,
            Operation::Automatic(command) => EventCommand::Delivery(command),
        };
        match command {
            EventCommand::Recent if self.events.has_pending() => {
                reply.reply(Err(EventError::Busy));
            }
            EventCommand::Recent => {
                self.events.pending = Some(Pending::History(reply));
                self.storage.send(StorageOperation::History);
            }
            EventCommand::Open(handle) => self.open_event(reply, recipient, handle, false),
            EventCommand::Delivery(DeliveryCommand::Begin(handle)) => {
                self.open_event(reply, recipient, handle, true);
            }
            EventCommand::Delivery(DeliveryCommand::Report(attempt, outcome)) => {
                let result = self.delivery_receipt(recipient, attempt, outcome);
                reply.reply(result);
            }
        }
    }

    fn automatic_destination(&self, route: Option<RouteId>) -> Result<RouteId, Denial> {
        let route = route.ok_or(Denial::MissingRoute)?;
        if route.0 == 0 {
            Err(Denial::InvalidRoute)
        } else if self.signals.allows_automatic_delivery(route) {
            Ok(route)
        } else {
            Err(Denial::Unauthorized)
        }
    }

    fn reauthorize(&self, recipient: Recipient) -> Result<(), EventError> {
        match recipient {
            Recipient::Requester(origin) => self.authorize_requester(origin),
            Recipient::Automatic(route) => self.automatic_destination(Some(route)).map(|_| ()),
        }
        .map_err(EventError::Denied)?;
        if self.shutting_down {
            return Err(EventError::Stopped);
        }
        Ok(())
    }

    pub(super) fn event_history(&mut self, result: Result<Vec<Incident>, StorageError>) {
        let reply = self.take_history_reply();
        match self
            .reauthorize(Recipient::Requester(reply.origin))
            .and(result.map_err(EventError::Storage))
        {
            Ok(incidents) => {
                self.events.pending = Some(Pending::History(reply));
                self.publisher
                    .send(PublicationOperation::Inspect(incidents));
            }
            Err(error) => {
                reply.reply(Err(error));
            }
        }
    }

    fn take_history_reply(&mut self) -> ReplyPort<EventResult> {
        let Some(Pending::History(reply)) = self.events.pending.take() else {
            unreachable!("unexpected history report");
        };
        reply
    }

    pub(super) fn events_inspected(&mut self, events: Vec<(Incident, EventAvailability)>) {
        let reply = self.take_history_reply();
        let recipient = Recipient::Requester(reply.origin);
        let result = self.reauthorize(recipient).map(|()| {
            EventReply::Recent(
                events
                    .into_iter()
                    .map(|(incident, availability)| {
                        self.signals
                            .event_handles
                            .summary(recipient, incident, availability)
                    })
                    .collect(),
            )
        });
        reply.reply(result);
    }

    fn check_handle(&self, recipient: Recipient, handle: MediaHandle) -> Result<(), EventError> {
        if handle.service != self.signals.event_handles.0
            || handle.recipient != recipient
            || handle.expires <= Instant::now()
        {
            Err(EventError::StaleHandle)
        } else {
            Ok(())
        }
    }

    fn open_event(
        &mut self,
        reply: ReplyPort<EventResult>,
        recipient: Recipient,
        handle: MediaHandle,
        deliver: bool,
    ) {
        if let Err(error) = self.check_handle(recipient, handle) {
            reply.reply(Err(error));
            return;
        }
        if self.events.has_pending()
            || (deliver && !self.can_begin_delivery(recipient, handle.media))
        {
            reply.reply(Err(EventError::Busy));
            return;
        }
        self.events.pending = Some(Pending::Open {
            reply,
            handle,
            deliver,
        });
        self.publisher
            .send(PublicationOperation::Open(handle.media));
    }

    pub(super) fn event_media_opened(&mut self, result: io::Result<Option<EventReader>>) {
        let Some(Pending::Open {
            reply,
            handle,
            deliver,
        }) = self.events.pending.take()
        else {
            unreachable!("unexpected event media report");
        };
        let recipient = handle.recipient;
        let result = self
            .reauthorize(recipient)
            .and_then(|()| self.check_handle(recipient, handle))
            .and_then(|()| {
                result.map_err(|error| match error.kind() {
                    io::ErrorKind::WouldBlock => EventError::Busy,
                    _ => EventError::MediaRead,
                })
            })
            .and_then(|file| file.ok_or(EventError::Unavailable));
        let file = match result {
            Ok(file) => file,
            Err(error) => {
                reply.reply(Err(error));
                return;
            }
        };
        if !deliver {
            reply.reply(Ok(EventReply::Opened(file)));
            return;
        }
        // Only one open/inspect is in flight, so the reserved attempt capacity
        // cannot be consumed while publication opens this output.
        let now = Instant::now();
        self.events.attempts.retain(|active| active.expires > now);
        self.events.sequence = self
            .events
            .sequence
            .checked_add(1)
            .expect("delivery attempt identifiers exhausted");
        let attempt = DeliveryAttempt {
            service: handle.service,
            sequence: self.events.sequence,
        };
        if reply.reply(Ok(EventReply::Delivery { attempt, file })) {
            self.events.attempts.push(ActiveAttempt {
                id: attempt,
                recipient,
                media: handle.media,
                expires: now + self.events.attempt_timeout,
            });
        }
    }

    fn can_begin_delivery(&self, recipient: Recipient, media: EventMedia) -> bool {
        let now = Instant::now();
        let active = self
            .events
            .attempts
            .iter()
            .filter(|attempt| attempt.expires > now);
        let matching = active.clone().any(|attempt| {
            attempt.recipient == recipient
                && attempt.media.event == media.event
                && attempt.media.kind == media.kind
        });
        !matching && active.count() < DELIVERY_ATTEMPTS
    }

    fn delivery_receipt(
        &mut self,
        recipient: Recipient,
        attempt: DeliveryAttempt,
        outcome: DeliveryOutcome,
    ) -> EventResult {
        let now = Instant::now();
        let index = self
            .events
            .attempts
            .iter()
            .position(|active| {
                active.id == attempt && active.recipient == recipient && active.expires > now
            })
            .ok_or(EventError::StaleAttempt)?;
        self.events.attempts.swap_remove(index);
        Ok(EventReply::DeliveryReported { attempt, outcome })
    }
}
