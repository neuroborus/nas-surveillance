//! Nonblocking binding between verified Telegram actions and typed service control.

mod hosted;
mod manual;
mod typing;

pub use manual::ManualShutdown;

use std::{
    collections::VecDeque,
    io,
    mem::MaybeUninit,
    sync::{
        Arc,
        mpsc::{Receiver, SyncSender, TryRecvError, sync_channel},
    },
    task::Poll,
    time::Instant,
};

use crate::{
    camera::{Source, SourceFailure, TrackState},
    delivery::Operation,
    orchestrator::{
        ActualState, Command, ControlOrigin, DesiredState, MediaFailure, RecordingWriteError,
        RouteId,
    },
    service::{
        Admission, AutomaticNotice, Control, EventCommand, EventError, EventMediaKind, EventReply,
        EventSummary, ManualCommand, ManualError, ManualKind, ManualMedia, ManualReply, Notice,
        NoticeHandoff, Pressure, RecordingStatus, Reply, RequestTicket, ServiceStatus,
    },
    storage::{Incident, PolicyObserver},
};

use super::{
    BotClient, Error, Failure, InlineButton, MAX_HTML_TEXT_BYTES, Receipt, ReplyTarget,
    control::{
        Acknowledgement, Action, COMMANDS, Dispatch, PollSession, PollSource, Step, buttons,
    },
    private_chat_id,
    verification::NoticeScope,
};

pub const REQUESTER_CAPACITY: usize = 32;
pub const ACKNOWLEDGEMENT_CAPACITY: usize = 32;

pub struct Text {
    pub destination: RouteId,
    pub text: String,
    style: TextStyle,
    origin: TextOrigin,
}

#[derive(Clone, Copy)]
enum TextStyle {
    Html,
    Menu,
}

struct Request {
    origin: ControlOrigin,
    target: ReplyTarget,
    typing: Option<Arc<typing::Lifetime>>,
}

impl Request {
    fn new(origin: ControlOrigin, target: ReplyTarget) -> Self {
        Self {
            origin,
            target,
            typing: None,
        }
    }

    fn take_typing(&mut self) -> Self {
        Self {
            origin: self.origin,
            target: self.target,
            typing: self.typing.take(),
        }
    }
}

enum TextOrigin {
    Requester(Control, Request),
    Automatic(NoticeScope, NoticeHandoff),
}

impl Text {
    pub fn keyboard(&self) -> Option<[InlineButton<'static>; 8]> {
        matches!(self.style, TextStyle::Menu).then(buttons)
    }

    /// Send a requester reply, rechecking the original pair throughout the
    /// exchange. Automatic notices use their separate delivery authorization.
    fn send_requester(&self, client: &BotClient) -> Result<Receipt, Error> {
        let TextOrigin::Requester(control, requester) = &self.origin else {
            return Err(Error::NotStarted);
        };
        let chat = requester
            .origin
            .route
            .filter(|&route| route == self.destination)
            .and_then(private_chat_id)
            .ok_or(Error::NotStarted)?;
        let operation = requester_operation(control.clone(), requester.origin, client);
        let keyboard = self.keyboard();
        let row = keyboard.as_ref().map(|buttons| buttons.as_slice());
        let rows = row.as_slice();
        client.send_html_message(chat, &self.text, rows, Some(requester.target), &operation)
    }

    fn for_requester(
        control: &Control,
        requester: Request,
        text: String,
        style: TextStyle,
    ) -> Option<Self> {
        Some(Self {
            destination: requester.origin.route?,
            text,
            style,
            origin: TextOrigin::Requester(control.clone(), requester),
        })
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
/// any individual core ticket. The consumer schedules the text handoff.
pub struct Adapter {
    session: PollSession,
    binding: Binding,
}

struct Binding {
    control: Control,
    client: Arc<BotClient>,
    _notice_policy: Arc<PolicyObserver>,
    requests: VecDeque<(Request, Pending)>,
    ack_tx: SyncSender<Acknowledgement>,
    ack_rx: Receiver<Acknowledgement>,
    manual: Option<manual::Worker>,
}

impl Adapter {
    pub fn new(
        control: Control,
        client: Arc<BotClient>,
        offset: i64,
        username: Option<&str>,
    ) -> Result<Self, Error> {
        let session = PollSession::new(offset, username)?;
        let notice_policy = control.notice_policy_observer();
        if !client.delivery_policy.observe_notices(&notice_policy) {
            return Err(Error::Terminal(Failure::RequestSetup));
        }
        let (ack_tx, ack_rx) = sync_channel(ACKNOWLEDGEMENT_CAPACITY);
        Ok(Self {
            session,
            binding: Binding {
                control,
                client,
                _notice_policy: notice_policy,
                requests: VecDeque::with_capacity(REQUESTER_CAPACITY),
                ack_tx,
                ack_rx,
                manual: None,
            },
        })
    }

    /// Connect hosted photo and clip delivery to this binder. The caller
    /// continues to poll and drain text and callback replies. Use
    /// [Self::manual_shutdown] to stop the worker independently of polling.
    pub fn with_manual_delivery(mut self) -> io::Result<Self> {
        self.binding.start_manual(false)?;
        Ok(self)
    }

    /// Forward withdrawal of private-chat verification for the exact pair.
    pub fn revoke_requester(&self, requester: ControlOrigin) -> bool {
        self.binding.control.revoke_requester(requester)
    }

    pub fn offset(&self) -> i64 {
        self.session.offset()
    }

    pub fn dropped_acknowledgements(&self) -> u64 {
        self.session.dropped_acknowledgements()
    }

    /// Get the shared stop handle for hosted manual delivery.
    pub fn manual_shutdown(&self) -> Option<ManualShutdown> {
        self.binding
            .manual
            .as_ref()
            .map(|worker| worker.shutdown().clone())
    }

    pub fn step(&mut self, now: impl Fn() -> Instant, stopping: impl Fn() -> bool) -> Step {
        self.step_with_source(&mut Arc::clone(&self.binding.client), now, stopping)
    }

    pub(crate) fn step_with_source(
        &mut self,
        source: &mut impl PollSource,
        now: impl Fn() -> Instant,
        stopping: impl Fn() -> bool,
    ) -> Step {
        let Binding {
            control,
            requests,
            ack_tx,
            manual,
            ..
        } = &mut self.binding;
        requests.retain(|(request, _)| control.authorize_requester(request.origin).is_ok());
        let step = self.session.step_with_reply(
            source,
            now,
            || {
                control.checked_shutdown_requested()
                    || stopping()
                    || manual
                        .as_ref()
                        .is_some_and(|worker| worker.shutdown().is_requested())
            },
            |origin, action, target| {
                dispatch(
                    control,
                    requests,
                    Request::new(origin, target),
                    action,
                    None,
                )
            },
            ack_tx,
        );
        match step {
            Step::Ready | Step::Backpressure => control.set_transport_available(true),
            Step::Stopped | Step::Fault(_) => {
                control.set_transport_available(false);
                if let Some(worker) = manual {
                    worker.shutdown().request();
                }
            }
            Step::Waiting(_) => {}
        }
        step
    }

    pub fn take_acknowledgement(&mut self) -> Option<Acknowledgement> {
        self.binding.take_acknowledgement()
    }

    #[cfg(test)]
    pub(crate) fn ready_capture(&mut self, requester: ControlOrigin) -> Option<ManualMedia> {
        self.binding
            .requests
            .iter_mut()
            .find_map(|(request, pending)| {
                if request.origin == requester
                    && pending.refresh(request)
                    && let Pending::Captured(media) = pending
                {
                    return Some(*media);
                }
                None
            })
    }

    /// A notice uses spare outbound capacity and only currently verified routes.
    pub fn take_outbound(&mut self) -> Option<Outbound> {
        let binding = &mut self.binding;
        binding.take_requester_outbound(true).or_else(|| {
            binding
                .take_notice(&binding.client.verification.routes())
                .map(Outbound::Text)
        })
    }

    /// Send a dequeued text intent only while its original authorization holds.
    pub fn send_text(&self, text: Text) -> Result<Receipt, Error> {
        text.send(&self.binding.control, &self.binding.client)
    }
}

impl Binding {
    fn start_manual(&mut self, hosted: bool) -> io::Result<()> {
        drop(self.manual.take());
        self.manual = Some(manual::Worker::start(
            self.control.clone(),
            self.client.clone(),
            hosted,
        )?);
        Ok(())
    }

    fn take_acknowledgement(&mut self) -> Option<Acknowledgement> {
        self.ack_rx
            .try_iter()
            .find(|ack| self.control.authorize_requester(ack.requester).is_ok())
    }

    fn take_requester_outbound(&mut self, handoff_manual: bool) -> Option<Outbound> {
        for _ in 0..self.requests.len() {
            let (mut request, mut pending) = self.requests.pop_front()?;
            let origin = request.origin;
            if self.control.authorize_requester(origin).is_err() {
                continue;
            }
            if !pending.refresh(&mut request)
                || (!handoff_manual && matches!(pending, Pending::Captured(_)))
            {
                self.requests.push_back((request, pending));
                continue;
            }
            if self.control.authorize_requester(origin).is_err() {
                continue;
            }
            if let (Pending::Captured(media), Some(worker)) = (&pending, &self.manual) {
                if let Err((Admission::Busy, request)) = worker.enqueue(request, *media) {
                    return manual_busy().take(&self.control, request);
                }
                continue;
            }
            let outbound = pending.take(&self.control, request.take_typing());
            if matches!(&pending, Pending::Text { pages, .. } if !pages.is_empty()) {
                self.requests.push_back((request, pending));
            }
            if outbound.is_some() {
                return outbound;
            }
        }
        if handoff_manual && let Some(worker) = &self.manual {
            while let Some((requester, notice)) = worker.take_notice() {
                if !self.control.is_shutting_down()
                    && self.control.authorize_requester(requester.origin).is_ok()
                {
                    return Pending::warning(notice).take(&self.control, requester);
                }
            }
        }
        None
    }

    fn take_notice(&self, verified_private: &[RouteId]) -> Option<Text> {
        if self.requests.len() == REQUESTER_CAPACITY || self.control.is_shutting_down() {
            return None;
        }
        let scopes = self.client.verification.notice_scopes(verified_private);
        let routes: Vec<_> = scopes.iter().map(|scope| scope.route).collect();
        let handoff = self.control.take_health_notice(&routes).or_else(|| {
            routes
                .into_iter()
                .find_map(|route| self.control.take_event_notice(route))
        })?;
        let destination = handoff.notice.destination();
        let Some(scope) = scopes.into_iter().find(|scope| scope.route == destination) else {
            self.control.return_unstarted_notice(handoff);
            return None;
        };
        let text = match &handoff.notice {
            AutomaticNotice::Health(notice) => {
                format_health_notice(notice.notice, notice.occurrences)
            }
            AutomaticNotice::Event(notice) => {
                let ready = match notice.ready {
                    EventMediaKind::Preview => "🎬 <b>Event preview ready</b>",
                    EventMediaKind::Recording => "✅ <b>Event recording finalized</b>",
                };
                let event = notice.event.incident;
                let identity = utc_timestamp(event.triggered_at_ms).map_or_else(
                    || incident_text(event),
                    |timestamp| format!("Event {} at {timestamp}", event.id.get()),
                );
                format!(
                    "{ready}\n{} | duration {}",
                    escape_html(&identity),
                    event_duration(&notice.event)
                )
            }
        };
        Some(Text {
            destination,
            text,
            style: TextStyle::Html,
            origin: TextOrigin::Automatic(scope, handoff),
        })
    }
}

impl Text {
    fn send(self, control: &Control, client: &BotClient) -> Result<Receipt, Error> {
        match self {
            Text {
                destination,
                text,
                origin: TextOrigin::Automatic(scope, handoff),
                ..
            } => {
                let verification = client.verification.clone();
                let selected = scope.clone();
                let stop = control.clone();
                let operation = Arc::new(Operation::watching(
                    Instant::now() + client.send_timeout,
                    move || {
                        stop.is_shutting_down() || !verification.notice_scope_current(&selected)
                    },
                ));
                let result = if scope.route == destination
                    && client.verification.bind_notice(&scope, &operation)
                {
                    client.send_automatic_html(scope.route, &text, &operation)
                } else {
                    Err(Error::NotStarted)
                };
                if matches!(result, Err(Error::NotStarted))
                    || (control.is_shutting_down()
                        && matches!(result, Err(Error::Terminal(Failure::RequestSetup))))
                {
                    control.return_unstarted_notice(handoff);
                }
                result
            }
            text => text.send_requester(client),
        }
    }
}

fn requester_operation(
    control: Control,
    requester: ControlOrigin,
    client: &BotClient,
) -> Operation {
    Operation::watching(Instant::now() + client.send_timeout, move || {
        control.is_shutting_down() || control.authorize_requester(requester).is_err()
    })
}

fn manual_busy() -> Pending {
    Pending::warning("Manual delivery is busy. Try again.")
}

fn dispatch(
    control: &Control,
    requests: &mut VecDeque<(Request, Pending)>,
    mut request: Request,
    action: Action,
    typing: Option<&SyncSender<typing::Activity>>,
) -> Dispatch {
    let origin = request.origin;
    if control.is_shutting_down() || control.authorize_requester(origin).is_err() {
        return Dispatch::Refused;
    }
    // Reserve capacity before admitting a command to the core.
    if requests.len() == REQUESTER_CAPACITY {
        return Dispatch::Backpressure;
    }
    match submit(control, origin, action) {
        Ok(pending) => {
            request.typing = typing.and_then(|lane| typing::Activity::start(lane, origin));
            requests.push_back((request, pending));
            Dispatch::Accepted
        }
        Err(Admission::Busy) => Dispatch::Backpressure,
        Err(Admission::Stopped) => Dispatch::Refused,
    }
}

enum Pending {
    Control(RequestTicket),
    Events(RequestTicket<Result<EventReply, EventError>>),
    Manual(RequestTicket<Result<ManualReply, ManualError>>),
    Text {
        pages: VecDeque<String>,
        style: TextStyle,
    },
    Captured(ManualMedia),
    Opening(ManualMedia, RequestTicket<Result<ManualReply, ManualError>>),
    Discard,
}

impl Pending {
    fn text(text: impl Into<String>, style: TextStyle) -> Self {
        Self::Text {
            pages: VecDeque::from([text.into()]),
            style,
        }
    }

    fn warning(message: &str) -> Self {
        Self::text(
            format!("⚠️ <i>{}</i>", escape_html(message)),
            TextStyle::Html,
        )
    }

    // True when this reservation can hand off a result or be released.
    fn refresh(&mut self, request: &mut Request) -> bool {
        let origin = request.origin;
        let result = match self {
            Self::Control(ticket) => routed(ticket, origin, control_reply),
            Self::Events(ticket) => routed(ticket, origin, event_reply),
            Self::Manual(ticket) => routed(ticket, origin, |result| {
                if matches!(result, Err(ManualError::Cancelled | ManualError::TimedOut)) {
                    drop(request.typing.take());
                }
                manual_reply(result)
            }),
            Self::Opening(media, ticket) => {
                let media = *media;
                match ticket.try_recv() {
                    Ok(reply) if reply.requester == origin => {
                        if let (Ok(ManualReply::Opened(reader)), Some(typing)) =
                            (reply.result, &request.typing)
                        {
                            typing.watch_media(reader);
                        } else {
                            drop(request.typing.take());
                        }
                        Poll::Ready(Self::Captured(media))
                    }
                    Err(TryRecvError::Empty) => Poll::Pending,
                    _ => {
                        drop(request.typing.take());
                        Poll::Ready(Self::Captured(media))
                    }
                }
            }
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

    fn take(&mut self, control: &Control, requester: Request) -> Option<Outbound> {
        match self {
            Self::Text { pages, style } => {
                Text::for_requester(control, requester, pages.pop_front()?, *style)
                    .map(Outbound::Text)
            }
            Self::Captured(media) => Some(Outbound::Manual {
                requester: requester.origin,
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

fn escape_html(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&#39;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

fn help_text() -> String {
    use std::fmt::Write as _;

    let mut text = String::from("<b>Available commands</b>");
    for command in COMMANDS {
        let _ = write!(
            text,
            "\n<code>/{}</code> — {}",
            escape_html(command.name),
            escape_html(command.description)
        );
    }
    text.push_str(
        "\n\n<i>Commands require an exact configured Telegram user ID and private chat ID pair. \
         Automatic delivery uses a separate list of verified private chats.</i>\n\nDisarming \
         cancels active manual work. Status and new manual captures remain available while disarmed.",
    );
    text
}

fn submit(control: &Control, origin: ControlOrigin, action: Action) -> Result<Pending, Admission> {
    let command = match action {
        Action::Start => {
            return Ok(Pending::text(
                "<b>Surveillance controls</b>",
                TextStyle::Menu,
            ));
        }
        Action::Help => return Ok(Pending::text(help_text(), TextStyle::Html)),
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
        Reply::Busy => Pending::warning("Control is busy. Try again."),
        Reply::Status(status) => Pending::text(status_text(status), TextStyle::Html),
        Reply::Acknowledged(state) => Pending::text(
            format!("✅ Desired state set to <b>{}</b>.", desired(state)),
            TextStyle::Html,
        ),
        Reply::WriteFailed(_) => Pending::warning("Could not save the requested state."),
    }
}

fn event_reply(reply: Result<EventReply, EventError>) -> Pending {
    match reply {
        Ok(EventReply::Recent(events)) if events.is_empty() => {
            Pending::text("<i>No recent events.</i>", TextStyle::Html)
        }
        Ok(EventReply::Recent(events)) => {
            let mut pages = VecDeque::new();
            let heading = "<b>Recent events</b>";
            let mut page = heading.to_owned();
            for event in events {
                let row = event_row(&event);
                // Rows contain only bounded fields and complete markup.
                if page.len() + 1 + row.len() > MAX_HTML_TEXT_BYTES {
                    pages.push_back(std::mem::replace(&mut page, heading.to_owned()));
                }
                page.push('\n');
                page.push_str(&row);
            }
            pages.push_back(page);
            Pending::Text {
                pages,
                style: TextStyle::Html,
            }
        }
        Err(EventError::Busy) => Pending::warning("Event history is busy. Try again."),
        Err(EventError::Denied(_) | EventError::Stopped) | Ok(_) => Pending::Discard,
        Err(_) => Pending::warning("Event history is unavailable."),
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
        Err(ManualError::ScratchRejected(_)) => "Checked capture scratch was rejected.",
        Err(ManualError::Cancelled) => "Manual capture was cancelled.",
        Err(ManualError::TimedOut) => "Manual capture timed out.",
        Err(ManualError::Capacity) => "Manual capture capacity was exceeded.",
        Err(ManualError::BuildFailed | ManualError::StaleHandle | ManualError::StaleAttempt) => {
            "Manual capture failed."
        }
    };
    Pending::warning(message)
}

fn status_text(status: ServiceStatus) -> String {
    use std::fmt::Write as _;

    let mut text = format!(
        "<b>Surveillance status</b>\nDesired state: {}\nActual state: {}\nCamera: {}\nMicrophone: {}\nRecording: {}\nFree space: {}\nPending deliveries: {}\nLast event: {}\nUptime: {} s",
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
            .map_or_else(|| "none".into(), |event| escape_html(&incident_text(event))),
        status.uptime.as_secs(),
    );
    if let Some(failure) = status.lifecycle.last_media_failure {
        let _ = write!(text, "\n⚠️ <i>{}</i>", escape_html(media_failure(failure)));
    }
    if let Some(failure) = status.lifecycle.recording_write_failure {
        let _ = write!(
            text,
            "\n⚠️ <i>{}</i>",
            escape_html(recording_failure(failure))
        );
    }
    if status.shutting_down {
        text.push_str("\n⚠️ <i>Service is shutting down</i>");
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

fn utc_timestamp(millis: i64) -> Option<String> {
    let seconds = libc::time_t::try_from(i128::from(millis.div_euclid(1_000))).ok()?;
    let mut time = MaybeUninit::<libc::tm>::uninit();
    // gmtime_r initializes the caller-owned output on success.
    let time = unsafe { libc::gmtime_r(&seconds, time.as_mut_ptr()).as_ref()? };
    Some(format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03} UTC",
        i64::from(time.tm_year) + 1900,
        time.tm_mon + 1,
        time.tm_mday,
        time.tm_hour,
        time.tm_min,
        time.tm_sec,
        millis.rem_euclid(1_000),
    ))
}

fn event_duration(event: &EventSummary) -> String {
    event.recording.map_or_else(
        || "unknown".into(),
        |recording| {
            format!(
                "{}.{:03} s",
                recording.total_duration.as_secs(),
                recording.total_duration.subsec_millis()
            )
        },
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
    format!(
        "<b>{}</b> | preview {} | original {} | duration {}",
        escape_html(&incident_text(event.incident)),
        availability(event.preview.is_some()),
        availability(
            event
                .recording
                .is_some_and(|recording| recording.media.is_some())
        ),
        event_duration(event),
    )
}

fn format_health_notice(notice: Notice, occurrences: u64) -> String {
    let mut text = format!(
        "{} <b>{}</b>",
        notice_icon(notice),
        escape_html(notice_text(notice))
    );
    if occurrences > 1 {
        text.push_str(&format!(" ({occurrences} occurrences)"));
    }
    let detail = match notice {
        Notice::TrackFailed(Source::Camera, failure) => match failure {
            SourceFailure::Unavailable => "The video source is unavailable.",
            SourceFailure::EncoderUnavailable => "The video encoder is unavailable.",
            SourceFailure::EncoderFailed => "Video encoding failed.",
            SourceFailure::BoundaryTimeout => "Timed out waiting for a video segment boundary.",
            SourceFailure::EndOfInput => "The video input ended.",
            SourceFailure::ProcessExit => "Video capture stopped unexpectedly.",
            SourceFailure::Timeout => "Video capture timed out.",
            SourceFailure::TimestampReset => "A video timestamp was rejected.",
            SourceFailure::InvalidOutput => "Video capture produced invalid output.",
        },
        Notice::TrackRecovered(Source::Camera) => "Video capture is available again.",
        _ => return text,
    };
    text.push('\n');
    text.push_str(&escape_html(detail));
    text
}

fn notice_icon(notice: Notice) -> &'static str {
    match notice {
        Notice::Started | Notice::ShuttingDown | Notice::Stopped => "ℹ️",
        Notice::MediaRecovered
        | Notice::RecordingWriteRecovered
        | Notice::TrackRecovered(_)
        | Notice::PublicationRecovered => "✅",
        _ => "⚠️",
    }
}

fn notice_text(notice: Notice) -> &'static str {
    match notice {
        Notice::Started => "Surveillance service started",
        Notice::ShuttingDown => "Surveillance service is shutting down",
        Notice::Stopped => "Surveillance service stopped",
        Notice::MediaFailed(failure) => media_failure(failure),
        Notice::SourceOpenFailed(_) => "Checked capture scratch was rejected",
        Notice::MediaRecovered => "Capture recovered",
        Notice::RecordingWriteFailed(failure) => recording_failure(failure),
        Notice::RecordingWriteRecovered => "Recording writes recovered",
        Notice::TrackFailed(Source::Camera, _) => "Camera unavailable",
        Notice::CameraTimestampRejected => "Camera timestamp rejected",
        Notice::CameraEncoderFallback => "Camera switched to software encoding",
        Notice::TrackFailed(Source::Microphone, _) => "Microphone became unavailable",
        Notice::TrackRecovered(Source::Camera) => "Camera back online",
        Notice::TrackRecovered(Source::Microphone) => "Microphone recovered",
        Notice::IntentFailed(_) => "Could not save surveillance state",
        Notice::Pressure(Pressure::Control) => "Control queue is full",
        Notice::Pressure(Pressure::Capture) => "Capture queue is full",
        Notice::Pressure(Pressure::RecorderHandoff) => {
            "Recorder handoff is full. Retrying retained media"
        }
        Notice::RecorderMediaDropped(Source::Camera) => {
            "Recorder dropped video during manual collection"
        }
        Notice::RecorderMediaDropped(Source::Microphone) => {
            "Recorder dropped audio during manual collection"
        }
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
        RecordingWriteError::CaptureRead => "Recording write failed (capture read)",
        RecordingWriteError::StagingWrite => "Recording write failed (staging)",
        RecordingWriteError::StagingFull => "Recording storage is full (staging)",
        RecordingWriteError::ArchiveWrite => "Recording write failed (archive)",
        RecordingWriteError::ArchiveFull => "Recording storage is full (archive)",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::telegram::{
        ChatId,
        tests::{async_response, mock_send, request_bytes},
    };
    use serde_json::{Value, json};
    use std::time::Duration;

    #[test]
    fn camera_health_notices_render_failure_details_and_recovery() {
        for (failure, detail) in [
            (
                SourceFailure::Unavailable,
                "The video source is unavailable.",
            ),
            (
                SourceFailure::EncoderUnavailable,
                "The video encoder is unavailable.",
            ),
            (SourceFailure::EncoderFailed, "Video encoding failed."),
            (
                SourceFailure::BoundaryTimeout,
                "Timed out waiting for a video segment boundary.",
            ),
            (SourceFailure::EndOfInput, "The video input ended."),
            (
                SourceFailure::ProcessExit,
                "Video capture stopped unexpectedly.",
            ),
            (SourceFailure::Timeout, "Video capture timed out."),
            (
                SourceFailure::TimestampReset,
                "A video timestamp was rejected.",
            ),
            (
                SourceFailure::InvalidOutput,
                "Video capture produced invalid output.",
            ),
        ] {
            let notice = Notice::TrackFailed(Source::Camera, failure);
            assert_eq!(
                format_health_notice(notice, 1),
                format!("⚠️ <b>Camera unavailable</b>\n{detail}")
            );
            assert_eq!(
                format_health_notice(notice, 2),
                format!("⚠️ <b>Camera unavailable</b> (2 occurrences)\n{detail}")
            );
        }
        assert_eq!(
            format_health_notice(Notice::TrackRecovered(Source::Camera), 1),
            "✅ <b>Camera back online</b>\nVideo capture is available again."
        );
        assert_eq!(
            format_health_notice(Notice::CameraTimestampRejected, 1),
            "⚠️ <b>Camera timestamp rejected</b>"
        );
    }

    #[test]
    fn recorder_notices_render_track_and_write_phase() {
        for (notice, expected) in [
            (
                Notice::RecorderMediaDropped(Source::Camera),
                "Recorder dropped video during manual collection",
            ),
            (
                Notice::RecorderMediaDropped(Source::Microphone),
                "Recorder dropped audio during manual collection",
            ),
            (
                Notice::RecordingWriteFailed(RecordingWriteError::CaptureRead),
                "Recording write failed (capture read)",
            ),
            (
                Notice::RecordingWriteFailed(RecordingWriteError::StagingWrite),
                "Recording write failed (staging)",
            ),
            (
                Notice::RecordingWriteFailed(RecordingWriteError::ArchiveWrite),
                "Recording write failed (archive)",
            ),
        ] {
            assert_eq!(notice_text(notice), expected);
        }
    }

    #[test]
    fn mismatched_reply_target_never_reaches_telegram() {
        let (client, calls) = mock_send(|_| async { panic!("unexpected send") });
        let chat = ChatId(2001);
        let target = ReplyTarget {
            chat: ChatId(2002),
            message_id: 41,
        };
        let operation = Operation::watching(Instant::now() + Duration::from_secs(5), || false);
        assert!(matches!(
            client.send_html_message(chat, "<b>Status</b>", &[], Some(target), &operation),
            Err(Error::Terminal(Failure::RequestSetup))
        ));
        assert!(matches!(
            client.send_media_stream::<io::Empty>(
                chat,
                Some(target),
                1,
                super::super::StreamMedia::Photo(Some("<b>Snapshot</b>")),
                &operation,
                |_| panic!("unexpected reader"),
            ),
            Err(Error::Terminal(Failure::RequestSetup))
        ));
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[test]
    fn escaped_command_warning_reaches_telegram_as_html() {
        let Pending::Text { mut pages, .. } = Pending::warning("<b> & \"quoted\" ' 📷") else {
            panic!("expected command warning");
        };
        let (client, _) = mock_send(|request| async move {
            assert_eq!(request.url().path(), "/botsynthetic/sendMessage");
            let body: Value = serde_json::from_slice(&request_bytes(request).await?).unwrap();
            assert_eq!(
                body,
                json!({
                    "chat_id": 2001,
                    "parse_mode": "HTML",
                    "text": "⚠️ <i>&lt;b&gt; &amp; &quot;quoted&quot; &#39; 📷</i>"
                })
            );
            Ok(async_response(
                200,
                r#"{"ok":true,"result":{"message_id":46,"chat":{"id":2001}}}"#,
            ))
        });
        let operation = Operation::watching(Instant::now() + Duration::from_secs(5), || false);
        let receipt = client
            .send_html_message(
                ChatId(2001),
                &pages.pop_front().unwrap(),
                &[],
                None,
                &operation,
            )
            .unwrap();
        assert_eq!(receipt.message_id, 46);
    }
}
