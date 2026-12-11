//! Nonblocking binding between verified Telegram actions and typed service control.

use std::{
    collections::VecDeque,
    sync::mpsc::{Receiver, SyncSender, TryRecvError, sync_channel},
    task::Poll,
    time::Instant,
};

use crate::{
    camera::{Source, TrackState},
    orchestrator::{
        ActualState, Command, ControlOrigin, DesiredState, MediaFailure, RecordingWriteError,
        RouteId,
    },
    service::{
        Admission, Control, EventCommand, EventError, EventMediaKind, EventReply, EventSummary,
        ManualCommand, ManualError, ManualKind, ManualMedia, ManualReply, Notice, Pressure,
        RecordingStatus, Reply, RequestTicket, ServiceStatus,
    },
    storage::Incident,
};

use super::{
    Error, InlineButton,
    control::{Acknowledgement, Action, Dispatch, PollSession, PollSource, Step, buttons},
};

pub const REQUESTER_CAPACITY: usize = 32;
pub const ACKNOWLEDGEMENT_CAPACITY: usize = 32;
const MAX_TEXT: usize = 4096;

pub struct Text {
    pub destination: RouteId,
    pub text: String,
    menu: bool,
}

impl Text {
    pub fn keyboard(&self) -> Option<[InlineButton<'static>; 8]> {
        self.menu.then(buttons)
    }
}

pub enum Outbound {
    Text(Text),
    /// BeginDelivery and Report must use this requester on the same Control
    /// port. BeginDelivery supplies the revocable reader and attempt ID.
    Manual {
        requester: ControlOrigin,
        media: ManualMedia,
    },
}

/// The caller schedules polling and drains outbound intents without waiting on
/// any individual core ticket. Outbound calls belong to the consumer.
pub struct Adapter {
    control: Control,
    session: PollSession,
    requests: VecDeque<(ControlOrigin, Pending)>,
    ack_tx: SyncSender<Acknowledgement>,
    ack_rx: Receiver<Acknowledgement>,
}

impl Adapter {
    pub fn new(control: Control, offset: i64, username: Option<&str>) -> Result<Self, Error> {
        let (ack_tx, ack_rx) = sync_channel(ACKNOWLEDGEMENT_CAPACITY);
        Ok(Self {
            control,
            session: PollSession::new(offset, username)?,
            requests: VecDeque::with_capacity(REQUESTER_CAPACITY),
            ack_tx,
            ack_rx,
        })
    }

    pub fn offset(&self) -> i64 {
        self.session.offset()
    }

    pub fn dropped_acknowledgements(&self) -> u64 {
        self.session.dropped_acknowledgements()
    }

    pub fn step(
        &mut self,
        source: &mut impl PollSource,
        now: impl Fn() -> Instant,
        stopping: impl Fn() -> bool,
    ) -> Step {
        let Self {
            control,
            session,
            requests,
            ack_tx,
            ..
        } = self;
        requests.retain(|(origin, _)| control.authorize_requester(*origin).is_ok());
        session.step(
            source,
            now,
            stopping,
            |origin, action| {
                if control.authorize_requester(origin).is_err() {
                    return Dispatch::Refused;
                }
                // This exclusive borrow reserves space before local acceptance or
                // core submission. A failed admission leaves the space vacant.
                if requests.len() == REQUESTER_CAPACITY {
                    return Dispatch::Backpressure;
                }
                match submit(control, origin, action) {
                    Ok(pending) => {
                        requests.push_back((origin, pending));
                        Dispatch::Accepted
                    }
                    Err(Admission::Busy) => Dispatch::Backpressure,
                    Err(Admission::Stopped) => Dispatch::Refused,
                }
            },
            ack_tx,
        )
    }

    pub fn take_acknowledgement(&mut self) -> Option<Acknowledgement> {
        self.ack_rx
            .try_iter()
            .find(|ack| self.control.authorize_requester(ack.requester).is_ok())
    }

    #[cfg(test)]
    pub(crate) fn has_ready_capture(&mut self, requester: ControlOrigin) -> bool {
        self.requests.iter_mut().any(|(origin, pending)| {
            *origin == requester
                && pending.refresh(*origin)
                && matches!(pending, Pending::Captured(_))
        })
    }

    /// The caller supplies its currently verified private delivery routes on
    /// each call. A notice uses only otherwise idle outbound capacity.
    pub fn take_outbound(&mut self, verified_private: &[RouteId]) -> Option<Outbound> {
        for _ in 0..self.requests.len() {
            let (origin, mut pending) = self.requests.pop_front()?;
            if self.control.authorize_requester(origin).is_err() {
                continue;
            }
            if !pending.refresh(origin) {
                self.requests.push_back((origin, pending));
                continue;
            }
            let outbound = pending.take(origin);
            if self.control.authorize_requester(origin).is_ok() {
                if matches!(&pending, Pending::Text { pages, .. } if !pages.is_empty()) {
                    self.requests.push_back((origin, pending));
                }
                if outbound.is_some() {
                    return outbound;
                }
            }
        }
        if self.requests.len() == REQUESTER_CAPACITY {
            return None;
        }
        self.take_notice(verified_private).map(Outbound::Text)
    }

    fn take_notice(&self, verified_private: &[RouteId]) -> Option<Text> {
        if verified_private.is_empty() {
            return None;
        }
        if let Some(notice) = self.control.take_verified_notification(verified_private) {
            return Some(Text {
                destination: notice.destination,
                text: format!(
                    "{} ({} occurrences)",
                    notice_text(notice.notice),
                    notice.occurrences
                ),
                menu: false,
            });
        }
        verified_private.iter().copied().find_map(|route| {
            let notice = self.control.take_event_notification(Some(route))?;
            Some(Text {
                destination: notice.destination,
                text: format!(
                    "{}\n{}",
                    match notice.ready {
                        EventMediaKind::Preview => "Event preview ready",
                        EventMediaKind::Recording => "Event recording finalized",
                    },
                    event_row(&notice.event),
                ),
                menu: false,
            })
        })
    }
}

enum Pending {
    Control(RequestTicket),
    Events(RequestTicket<Result<EventReply, EventError>>),
    Manual(RequestTicket<Result<ManualReply, ManualError>>),
    Text { pages: VecDeque<String>, menu: bool },
    Captured(ManualMedia),
    Discard,
}

impl Pending {
    fn text(text: impl Into<String>) -> Self {
        Self::Text {
            pages: VecDeque::from([text.into()]),
            menu: false,
        }
    }

    // True when this reservation can hand off a result or be released.
    fn refresh(&mut self, origin: ControlOrigin) -> bool {
        let result = match self {
            Self::Control(ticket) => routed(ticket, origin, control_reply),
            Self::Events(ticket) => routed(ticket, origin, event_reply),
            Self::Manual(ticket) => routed(ticket, origin, manual_reply),
            _ => return true,
        };
        match result {
            Poll::Ready(result) => {
                *self = result;
                true
            }
            Poll::Pending => false,
        }
    }

    fn take(&mut self, requester: ControlOrigin) -> Option<Outbound> {
        match self {
            Self::Text { pages, menu } => Some(Outbound::Text(Text {
                destination: requester.route?,
                text: pages.pop_front()?,
                menu: *menu,
            })),
            Self::Captured(media) => Some(Outbound::Manual {
                requester,
                media: *media,
            }),
            _ => None,
        }
    }
}

fn routed<T>(
    ticket: &mut RequestTicket<T>,
    origin: ControlOrigin,
    render: impl FnOnce(T) -> Pending,
) -> Poll<Pending> {
    match ticket.try_recv() {
        Ok(reply) if reply.requester == origin => Poll::Ready(render(reply.result)),
        Ok(_) | Err(TryRecvError::Disconnected) => Poll::Ready(Pending::Discard),
        Err(TryRecvError::Empty) => Poll::Pending,
    }
}

fn submit(control: &Control, origin: ControlOrigin, action: Action) -> Result<Pending, Admission> {
    let command = match action {
        Action::Start => {
            return Ok(Pending::Text {
                pages: VecDeque::from(["Surveillance controls".into()]),
                menu: true,
            });
        }
        Action::Help => {
            let commands = buttons().map(|button| button.callback_data).join(", /");
            return Ok(Pending::text(format!("Available commands\n/{commands}")));
        }
        Action::Arm => Command::Arm,
        Action::Disarm => Command::Disarm,
        Action::Status => Command::Status,
        Action::Events => {
            return control
                .submit_event(origin, EventCommand::Recent)
                .map(Pending::Events);
        }
        Action::Snapshot | Action::Clip => {
            let kind = if action == Action::Snapshot {
                ManualKind::Snapshot
            } else {
                ManualKind::Clip
            };
            return control
                .submit_manual(origin, ManualCommand::Capture(kind))
                .map(Pending::Manual);
        }
    };
    control.submit(origin, command).map(Pending::Control)
}

fn control_reply(reply: Reply) -> Pending {
    match reply {
        Reply::Denied(_) => Pending::Discard,
        Reply::Busy => Pending::text("Control is busy. Try again."),
        Reply::Status(status) => Pending::text(status_text(status)),
        Reply::Acknowledged(state) => {
            Pending::text(format!("Desired state set to {}.", desired(state)))
        }
        Reply::WriteFailed(_) => Pending::text("Could not save the requested state."),
    }
}

fn event_reply(reply: Result<EventReply, EventError>) -> Pending {
    match reply {
        Ok(EventReply::Recent(events)) if events.is_empty() => Pending::text("No recent events."),
        Ok(EventReply::Recent(events)) => {
            let mut pages = VecDeque::new();
            let heading = "Recent events";
            let mut page = heading.to_owned();
            for event in events {
                let row = event_row(&event);
                // All prose and numeric fields are ASCII and each row has a
                // fixed number of bounded fields.
                if page.len() + 1 + row.len() > MAX_TEXT {
                    pages.push_back(std::mem::replace(&mut page, heading.to_owned()));
                }
                page.push('\n');
                page.push_str(&row);
            }
            pages.push_back(page);
            Pending::Text { pages, menu: false }
        }
        Err(EventError::Busy) => Pending::text("Event history is busy. Try again."),
        Err(EventError::Denied(_) | EventError::Stopped) | Ok(_) => Pending::Discard,
        Err(_) => Pending::text("Event history is unavailable."),
    }
}

fn manual_reply(reply: Result<ManualReply, ManualError>) -> Pending {
    let message = match reply {
        Ok(ManualReply::Captured(media)) => return Pending::Captured(media),
        Err(ManualError::Denied(_) | ManualError::Stopped) | Ok(_) => return Pending::Discard,
        Err(ManualError::Busy) => "Manual capture is busy. Try again.",
        Err(ManualError::Unavailable | ManualError::SourceLost) => {
            "Manual capture source is unavailable."
        }
        Err(ManualError::Cancelled) => "Manual capture was cancelled.",
        Err(ManualError::TimedOut) => "Manual capture timed out.",
        Err(ManualError::Capacity) => "Manual capture capacity was exceeded.",
        Err(ManualError::BuildFailed | ManualError::StaleHandle | ManualError::StaleAttempt) => {
            "Manual capture failed."
        }
    };
    Pending::text(message)
}

fn status_text(status: ServiceStatus) -> String {
    use std::fmt::Write as _;

    let mut text = format!(
        "Desired state: {}\nActual state: {}\nCamera: {}\nMicrophone: {}\nRecording: {}\nFree space: {}\nPending deliveries: {}\nLast event: {}\nUptime: {} s",
        desired(status.lifecycle.desired),
        match status.lifecycle.actual {
            ActualState::Disarmed => "disarmed",
            ActualState::Initializing => "initializing",
            ActualState::Armed => "armed",
            ActualState::StartingRecording => "starting recording",
            ActualState::Recording => "recording",
            ActualState::Finalizing => "finalizing",
            ActualState::Stopping => "stopping",
            ActualState::Error => "error",
        },
        track(status.camera),
        track(status.microphone),
        match status.recording {
            RecordingStatus::Idle => "idle",
            RecordingStatus::Starting => "starting",
            RecordingStatus::Active => "active",
            RecordingStatus::Sealing => "sealing",
        },
        status
            .publication
            .archive_free_bytes
            .map_or_else(|| "unknown".into(), |bytes| format!("{bytes} bytes")),
        status
            .publication
            .pending_deliveries
            .map_or_else(|| "unknown".into(), |count| count.to_string()),
        status
            .last_event
            .map_or_else(|| "none".into(), incident_text),
        status.uptime.as_secs(),
    );
    if let Some(failure) = status.lifecycle.last_media_failure {
        let _ = write!(text, "\n{}", media_failure(failure));
    }
    if let Some(failure) = status.lifecycle.recording_write_failure {
        let _ = write!(text, "\n{}", recording_failure(failure));
    }
    if status.shutting_down {
        text.push_str("\nService is shutting down");
    }
    text
}

fn desired(state: DesiredState) -> &'static str {
    match state {
        DesiredState::Armed => "armed",
        DesiredState::Disarmed => "disarmed",
    }
}

fn track(state: TrackState) -> &'static str {
    match state {
        TrackState::Disabled => "disabled",
        TrackState::Starting => "starting",
        TrackState::Running => "available",
        TrackState::Reopening => "reconnecting",
        TrackState::Exhausted => "unavailable",
        TrackState::Stopped => "stopped",
    }
}

fn incident_text(event: Incident) -> String {
    format!(
        "Event {} at {} ms UTC since epoch",
        event.id.get(),
        event.triggered_at_ms
    )
}

fn event_row(event: &EventSummary) -> String {
    let availability = |available| {
        if available {
            "available"
        } else {
            "unavailable"
        }
    };
    let duration = event.recording.map_or_else(
        || "unknown".into(),
        |recording| {
            format!(
                "{}.{:03} s",
                recording.total_duration.as_secs(),
                recording.total_duration.subsec_millis()
            )
        },
    );
    format!(
        "{} | preview {} | original {} | duration {}",
        incident_text(event.incident),
        availability(event.preview.is_some()),
        availability(
            event
                .recording
                .is_some_and(|recording| recording.media.is_some())
        ),
        duration,
    )
}

fn notice_text(notice: Notice) -> &'static str {
    match notice {
        Notice::Started => "Surveillance service started",
        Notice::ShuttingDown => "Surveillance service is shutting down",
        Notice::Stopped => "Surveillance service stopped",
        Notice::MediaFailed(failure) => media_failure(failure),
        Notice::MediaRecovered => "Capture recovered",
        Notice::RecordingWriteFailed(failure) => recording_failure(failure),
        Notice::RecordingWriteRecovered => "Recording writes recovered",
        Notice::TrackFailed(Source::Camera, _) => "Camera became unavailable",
        Notice::TrackFailed(Source::Microphone, _) => "Microphone became unavailable",
        Notice::TrackRecovered(Source::Camera) => "Camera recovered",
        Notice::TrackRecovered(Source::Microphone) => "Microphone recovered",
        Notice::IntentFailed(_) => "Could not save surveillance state",
        Notice::Pressure(Pressure::Control) => "Control queue is full",
        Notice::Pressure(Pressure::Capture) => "Capture queue is full",
        Notice::Pressure(Pressure::RecorderInput) => "Recorder input queue is full",
        Notice::PublicationFailed => "Publication or delivery failed",
        Notice::PublicationRecovered => "Publication or delivery recovered",
    }
}

fn media_failure(failure: MediaFailure) -> &'static str {
    match failure {
        MediaFailure::Acquisition => "Capture initialization failed",
        MediaFailure::SourceLost => "Capture source was lost",
        MediaFailure::RecordingStart => "Recording could not start",
        MediaFailure::Finalization => "Recording finalization failed",
        MediaFailure::Release => "Capture resources could not be released",
    }
}

fn recording_failure(failure: RecordingWriteError) -> &'static str {
    match failure {
        RecordingWriteError::StorageFull => "Recording storage is full",
        RecordingWriteError::WriteFailed => "Recording write failed",
    }
}
