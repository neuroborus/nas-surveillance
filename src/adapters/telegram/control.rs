//! Telegram control classification and a caller-scheduled polling session.

use std::{
    collections::VecDeque,
    sync::{Arc, mpsc::SyncSender},
    time::{Duration, Instant},
};

use crate::orchestrator::{ActorId, ControlOrigin, RouteId};

use super::{
    BotClient, CallbackContext, ChatKind, Error, Failure, InlineButton, MAX_UPDATES, Message,
    ReplyTarget, Update, UpdateKind, User,
};

const POLL_WAIT_SECONDS: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Start,
    Arm,
    Disarm,
    Status,
    Snapshot,
    Clip,
    Events,
    Help,
}

pub(super) struct CommandSpec {
    action: Action,
    pub(super) name: &'static str,
    label: &'static str,
    pub(super) description: &'static str,
}

// Each name is both the bare slash command and the exact callback payload.
pub(super) const COMMANDS: [CommandSpec; 8] = [
    CommandSpec {
        action: Action::Start,
        name: "start",
        label: "Start",
        description: "Open the surveillance control keyboard",
    },
    CommandSpec {
        action: Action::Arm,
        name: "arm",
        label: "Arm",
        description: "Enable automatic surveillance",
    },
    CommandSpec {
        action: Action::Disarm,
        name: "disarm",
        label: "Disarm",
        description: "Disable automatic surveillance and cancel active manual work",
    },
    CommandSpec {
        action: Action::Status,
        name: "status",
        label: "Status",
        description: "Show current surveillance status",
    },
    CommandSpec {
        action: Action::Snapshot,
        name: "snapshot",
        label: "Snapshot",
        description: "Take an on-demand photo",
    },
    CommandSpec {
        action: Action::Clip,
        name: "clip",
        label: "Clip",
        description: "Record an on-demand five-second video",
    },
    CommandSpec {
        action: Action::Events,
        name: "events",
        label: "Events",
        description: "List recent recorded events",
    },
    CommandSpec {
        action: Action::Help,
        name: "help",
        label: "Help",
        description: "Show commands and access rules",
    },
];

pub fn buttons() -> [InlineButton<'static>; COMMANDS.len()] {
    COMMANDS.map(|command| InlineButton {
        text: command.label,
        callback_data: command.name,
    })
}

fn action(key: &str) -> Option<Action> {
    COMMANDS
        .iter()
        .find(|command| command.name == key)
        .map(|command| command.action)
}

/// An eligible request. The core must still authorize this actor and route.
pub struct Control<'a> {
    pub origin: ControlOrigin,
    pub action: Action,
    pub callback_id: Option<&'a str>,
}

/// The trusted username, when supplied, is the bot username without an '@'.
pub fn classify<'a>(update: &'a Update, trusted_username: Option<&str>) -> Option<Control<'a>> {
    classify_request(update, trusted_username).map(|(control, _)| control)
}

fn classify_request<'a>(
    update: &'a Update,
    trusted_username: Option<&str>,
) -> Option<(Control<'a>, ReplyTarget)> {
    let (message, sender, action, callback_id) = match &update.kind {
        UpdateKind::Message(message) if message.sender_chat.is_none() => (
            message,
            message.from.as_ref()?,
            command(message, trusted_username)?,
            None,
        ),
        UpdateKind::CallbackQuery(callback) => {
            let CallbackContext::Message(message) = &callback.context else {
                return None;
            };
            if callback.id.trim().is_empty() {
                return None;
            }
            (
                message,
                callback.from.as_ref()?,
                action(callback.data.as_deref()?)?,
                Some(callback.id.as_str()),
            )
        }
        _ => return None,
    };
    let (origin, target) = private_request(sender, message)?;
    Some((
        Control {
            origin,
            action,
            callback_id,
        },
        target,
    ))
}

fn private_request(sender: &User, message: &Message) -> Option<(ControlOrigin, ReplyTarget)> {
    let chat = message.chat.as_ref()?;
    if chat.kind != ChatKind::Private
        || chat.id.0 <= 0
        || sender.id.0 <= 0
        || message.message_id <= 0
        || message.date <= 0
    {
        return None;
    }
    let origin = ControlOrigin {
        actor: Some(ActorId(u64::try_from(sender.id.0).ok()?)),
        route: Some(RouteId(u64::try_from(chat.id.0).ok()?)),
    };
    let target = ReplyTarget {
        chat: chat.id,
        message_id: message.message_id,
    };
    Some((origin, target))
}

fn command(message: &Message, trusted_username: Option<&str>) -> Option<Action> {
    let text = message.text.as_deref()?;
    // Keep trailing whitespace on single UTF-16 code units so every in-range
    // entity position in the accepted ASCII token and whitespace is a boundary.
    let token = text.trim_end_matches(|ch: char| ch.is_whitespace() && ch.len_utf16() == 1);
    let name = token.strip_prefix('/')?;
    let key = if let Some((key, username)) = name.split_once('@') {
        if !(5..=32).contains(&username.len())
            || !username
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            || !username.eq_ignore_ascii_case(trusted_username?)
        {
            return None;
        }
        key
    } else {
        name
    };
    let action = action(key)?;

    // The entire recognized token is ASCII. Comparing its full length with
    // the leading entity proves both UTF-16 boundaries before using the action.
    let token_len = u32::try_from(token.len()).ok()?;
    let text_len = u32::try_from(text.encode_utf16().count()).ok()?;
    let mut commands = message
        .entities
        .iter()
        .filter(|entity| entity.kind == "bot_command");
    let entity = commands.next()?;
    if entity.offset != 0 || entity.length != token_len || commands.next().is_some() {
        return None;
    }
    if message.entities.iter().any(|entity| {
        entity.length == 0
            || entity
                .offset
                .checked_add(entity.length)
                .is_none_or(|end| end > text_len)
    }) {
        return None;
    }
    Some(action)
}

/// A source returns one bounded response. The hosted implementation enforces
/// the HTTP deadline and byte cap before returning decoded updates.
pub trait PollSource {
    fn poll(&mut self, offset: i64, wait_seconds: u32, limit: usize) -> Result<Vec<Update>, Error>;
}

impl PollSource for BotClient {
    fn poll(&mut self, offset: i64, wait_seconds: u32, limit: usize) -> Result<Vec<Update>, Error> {
        self.get_updates(offset, wait_seconds, limit)
    }
}

impl PollSource for Arc<BotClient> {
    fn poll(&mut self, offset: i64, wait_seconds: u32, limit: usize) -> Result<Vec<Update>, Error> {
        self.get_updates(offset, wait_seconds, limit)
    }
}

/// Outcome from a nonblocking typed core ingress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dispatch {
    Accepted,
    /// The core refused the action without issuing effects or a reply.
    Refused,
    /// The core took no ownership and the same action can be retried.
    Backpressure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// A batch completed or an oversized response lowered the next poll limit.
    Ready,
    Backpressure,
    /// Remaining delay before polling can resume.
    Waiting(Duration),
    Stopped,
    Fault(Error),
}

/// A callback acknowledgement bound to the exact origin of its accepted action.
pub struct Acknowledgement {
    pub requester: ControlOrigin,
    pub id: String,
}

/// Owns one batch and an in-memory cursor. The next poll confirms earlier IDs
/// with Telegram. Interruptions can replay actions whose offsets were unconfirmed.
pub struct PollSession {
    username: Option<String>,
    offset: i64,
    limit: usize,
    pending: VecDeque<Update>,
    backoff: Duration,
    retry: Option<(Instant, Duration)>,
    finished: Option<Step>,
    dropped_acknowledgements: u64,
}

impl PollSession {
    pub fn new(offset: i64, trusted_username: Option<&str>) -> Result<Self, Error> {
        if offset < 0 {
            return Err(Error::Terminal(Failure::InvalidOffset));
        }
        Ok(Self {
            username: trusted_username.map(str::to_owned),
            offset,
            limit: MAX_UPDATES,
            pending: VecDeque::new(),
            backoff: INITIAL_BACKOFF,
            retry: None,
            finished: None,
            dropped_acknowledgements: 0,
        })
    }

    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Accepted callbacks dropped because the acknowledgement queue was full
    /// or its consumer disconnected.
    pub fn dropped_acknowledgements(&self) -> u64 {
        self.dropped_acknowledgements
    }

    /// Perform at most one poll and process one bounded batch. Use a monotonic
    /// clock, a stop signal that can change in flight, and nonblocking ingress.
    /// Call again when the retry delay expires or core ingress can accept work.
    /// The acknowledgement consumer owns any outbound requests.
    pub fn step(
        &mut self,
        source: &mut impl PollSource,
        now: impl Fn() -> Instant,
        stopping: impl Fn() -> bool,
        mut dispatch: impl FnMut(ControlOrigin, Action) -> Dispatch,
        acknowledgements: &SyncSender<Acknowledgement>,
    ) -> Step {
        self.step_with_reply(
            source,
            now,
            stopping,
            |origin, action, _| dispatch(origin, action),
            acknowledgements,
        )
    }

    pub(super) fn step_with_reply(
        &mut self,
        source: &mut impl PollSource,
        now: impl Fn() -> Instant,
        stopping: impl Fn() -> bool,
        mut dispatch: impl FnMut(ControlOrigin, Action, ReplyTarget) -> Dispatch,
        acknowledgements: &SyncSender<Acknowledgement>,
    ) -> Step {
        if let Some(result) = self.finished {
            return result;
        }
        if stopping() {
            return self.finish(Step::Stopped);
        }
        if self.pending.is_empty() {
            if let Some((since, delay)) = self.retry {
                let remaining = delay.saturating_sub(now().saturating_duration_since(since));
                if !remaining.is_zero() {
                    return Step::Waiting(remaining);
                }
            }
            if stopping() {
                return self.finish(Step::Stopped);
            }
            let response = source.poll(self.offset, POLL_WAIT_SECONDS, self.limit);
            let returned = now();
            if stopping() {
                return self.finish(Step::Stopped);
            }
            let mut updates = match response {
                Ok(updates) => updates,
                Err(error) => return self.poll_failed(error, returned),
            };
            if updates.len() > self.limit || updates.iter().any(|update| update.update_id < 0) {
                return self.finish(Step::Fault(Error::Retryable(Failure::InvalidResponse)));
            }
            self.retry = None;
            self.backoff = INITIAL_BACKOFF;
            updates.sort_by_key(|update| update.update_id);
            self.pending = updates.into();
        }
        while let Some(update) = self.pending.front() {
            if stopping() {
                return self.finish(Step::Stopped);
            }
            if update.update_id < self.offset {
                self.pending.pop_front();
                continue;
            }
            let next_offset = match update.next_offset() {
                Ok(offset) => offset,
                Err(error) => return self.finish(Step::Fault(error)),
            };
            let mut acknowledgement = None;
            if let Some((control, target)) = classify_request(update, self.username.as_deref()) {
                if stopping() {
                    return self.finish(Step::Stopped);
                }
                match dispatch(control.origin, control.action, target) {
                    Dispatch::Accepted => {
                        acknowledgement = control.callback_id.map(|id| Acknowledgement {
                            requester: control.origin,
                            id: id.to_owned(),
                        });
                    }
                    Dispatch::Refused => {}
                    Dispatch::Backpressure => return Step::Backpressure,
                }
            }
            self.offset = next_offset;
            self.pending.pop_front();
            if let Some(id) = acknowledgement
                && acknowledgements.try_send(id).is_err()
            {
                self.dropped_acknowledgements = self.dropped_acknowledgements.saturating_add(1);
            }
        }
        Step::Ready
    }

    fn poll_failed(&mut self, error: Error, returned: Instant) -> Step {
        let delay = match error {
            Error::Retryable(Failure::ResponseTooLarge) if self.limit > 1 => {
                self.limit /= 2;
                self.retry = None;
                return Step::Ready;
            }
            Error::Retryable(Failure::ResponseTooLarge | Failure::InvalidResponse)
            | Error::Terminal(_)
            | Error::Ambiguous(_) => return self.finish(Step::Fault(error)),
            Error::RateLimited { retry_after } => retry_after,
            Error::Retryable(_) | Error::NotStarted => {
                let delay = self.backoff;
                self.backoff = (2 * delay).min(MAX_BACKOFF);
                delay
            }
        };
        self.retry = Some((returned, delay));
        Step::Waiting(delay)
    }

    fn finish(&mut self, result: Step) -> Step {
        self.pending.clear();
        self.finished = Some(result);
        result
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, sync::mpsc::sync_channel};

    use serde_json::{Value, json};

    use crate::orchestrator::{Command, ControlResult, Denial, DesiredState, Orchestrator};

    use super::*;

    fn message(id: i64, text: &str, length: u32) -> Value {
        json!({
            "update_id": id,
            "message": {
                "message_id": 41, "date": 100,
                "from": {"id": 11},
                "chat": {"id": 22, "type": "private"},
                "text": text,
                "entities": [{"type": "bot_command", "offset": 0, "length": length}]
            }
        })
    }

    fn callback(id: i64, data: &str) -> Value {
        json!({
            "update_id": id,
            "callback_query": {
                "id": format!("query-{id}"), "from": {"id": 11}, "data": data,
                "message": {
                    "message_id": 41, "date": 100,
                    "from": {"id": 99},
                    "chat": {"id": 22, "type": "private"}
                }
            }
        })
    }

    fn decoded(value: Value) -> Update {
        serde_json::from_value(value).unwrap()
    }

    fn origin(actor: u64, route: u64) -> ControlOrigin {
        ControlOrigin {
            actor: Some(ActorId(actor)),
            route: Some(RouteId(route)),
        }
    }

    #[test]
    fn slash_commands_and_keyboard_payloads_share_actions() {
        let expected = [
            (Action::Start, "start", "Start"),
            (Action::Arm, "arm", "Arm"),
            (Action::Disarm, "disarm", "Disarm"),
            (Action::Status, "status", "Status"),
            (Action::Snapshot, "snapshot", "Snapshot"),
            (Action::Clip, "clip", "Clip"),
            (Action::Events, "events", "Events"),
            (Action::Help, "help", "Help"),
        ];
        for ((button, command), (expected, name, label)) in
            buttons().into_iter().zip(COMMANDS).zip(expected)
        {
            assert_eq!(command.name, name);
            assert_eq!(button.callback_data, name);
            assert_eq!(button.text, label);
            assert!((1..=32).contains(&name.len()));
            assert!(
                name.bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
            );
            assert!((1..=256).contains(&command.description.chars().count()));
            let text = format!("/{}\u{2003}\n", button.callback_data);
            let update = decoded(message(
                1,
                &text,
                u32::try_from(button.callback_data.len() + 1).unwrap(),
            ));
            let control = classify(&update, None).unwrap();
            assert_eq!(control.action, expected);
            assert_eq!(control.origin, origin(11, 22));
            assert_eq!(control.callback_id, None);

            let update = decoded(callback(1, button.callback_data));
            let control = classify(&update, None).unwrap();
            assert_eq!(control.action, expected);
            assert_eq!(control.origin, origin(11, 22));
            assert_eq!(control.callback_id, Some("query-1"));
        }
    }

    #[test]
    fn command_requires_the_full_leading_entity_and_matching_suffix() {
        let matching = decoded(message(1, "/status@Camera_Bot", 18));
        assert_eq!(
            classify(&matching, Some("camera_bot")).unwrap().action,
            Action::Status
        );
        assert!(classify(&matching, None).is_none());
        assert!(classify(&matching, Some("other_bot")).is_none());
        for (text, length, username) in [
            ("/status", 6, "camera_bot"),
            ("/status ", 8, "camera_bot"),
            ("/status", u32::MAX, "camera_bot"),
            (" /status", 7, "camera_bot"),
            ("/status extra", 7, "camera_bot"),
            ("/events 41", 7, "camera_bot"),
            ("/unknown", 8, "camera_bot"),
            ("/arm@", 5, ""),
            ("/arm@short@bot", 14, "short@bot"),
            ("/arm@invalid-bot", 16, "invalid-bot"),
            ("/arm@camera😀bot", 12, "camera😀bot"),
            ("/arm😀", 5, "camera_bot"),
        ] {
            assert!(
                classify(&decoded(message(1, text, length)), Some(username)).is_none(),
                "{text}"
            );
        }
        for entities in [
            json!([]),
            json!([{"type":"bold", "offset":0, "length":7}]),
            json!([{"type":"bot_command", "offset":1, "length":7}]),
            json!([
                {"type":"bot_command", "offset":0, "length":7},
                {"type":"bot_command", "offset":0, "length":7}
            ]),
            json!([
                {"type":"bot_command", "offset":0, "length":7},
                {"type":"bold", "offset":u32::MAX, "length":2}
            ]),
        ] {
            let mut value = message(1, "/status", 7);
            value["message"]["entities"] = entities;
            assert!(classify(&decoded(value), None).is_none());
        }
    }

    #[test]
    fn malformed_or_unsupported_origins_cannot_be_classified() {
        for (field, invalid) in [
            ("from", Value::Null),
            ("from", json!({"id": 0})),
            ("from", json!({"id": -11})),
            ("chat", Value::Null),
            ("chat", json!({"id": 0, "type": "private"})),
            ("chat", json!({"id": -22, "type": "private"})),
            ("chat", json!({"id": 22, "type": "channel"})),
            ("sender_chat", json!({"id": 22, "type": "private"})),
            ("message_id", json!(0)),
        ] {
            let mut value = message(1, "/start", 6);
            value["message"][field] = invalid;
            assert!(classify(&decoded(value), None).is_none(), "{field}");
        }

        for (pointer, invalid) in [
            ("/callback_query/id", json!(" ")),
            ("/callback_query/data", json!("events:41")),
            ("/callback_query/data", json!("/arm")),
            ("/callback_query/data", Value::Null),
            ("/callback_query/from", Value::Null),
            ("/callback_query/from/id", json!(0)),
            ("/callback_query/from/id", json!(-11)),
            ("/callback_query/message", Value::Null),
            ("/callback_query/message/message_id", json!(0)),
            ("/callback_query/message/date", json!(0)),
            ("/callback_query/message/chat", Value::Null),
            ("/callback_query/message/chat/id", json!(0)),
            ("/callback_query/message/chat/id", json!(-22)),
            ("/callback_query/message/chat/type", json!("group")),
        ] {
            let mut value = callback(1, "arm");
            *value.pointer_mut(pointer).unwrap() = invalid;
            assert!(classify(&decoded(value), None).is_none(), "{pointer}");
        }
        let mut inline = callback(1, "arm");
        inline["callback_query"]
            .as_object_mut()
            .unwrap()
            .remove("message");
        inline["callback_query"]["inline_message_id"] = json!("inline-id");
        assert!(classify(&decoded(inline), None).is_none());
    }

    #[derive(Default)]
    struct FakeSource {
        outcomes: VecDeque<Result<Vec<Update>, Error>>,
        calls: Vec<(i64, u32, usize)>,
    }

    impl PollSource for FakeSource {
        fn poll(
            &mut self,
            offset: i64,
            wait_seconds: u32,
            limit: usize,
        ) -> Result<Vec<Update>, Error> {
            self.calls.push((offset, wait_seconds, limit));
            self.outcomes.pop_front().unwrap()
        }
    }

    #[test]
    fn session_orders_updates_and_retains_the_batch_under_backpressure() {
        let mut source = FakeSource {
            outcomes: VecDeque::from([
                Ok([
                    callback(15, "events"),
                    message(12, "/help", 5),
                    message(12, "/help", 5),
                    json!({"update_id": 13, "edited_message": {}}),
                    message(9, "/arm", 4),
                    message(14, "/arm now", 4),
                    message(16, "/status", 7),
                ]
                .map(decoded)
                .into()),
                Ok(vec![decoded(callback(15, "events"))]),
            ]),
            ..FakeSource::default()
        };
        let mut session = PollSession::new(10, None).unwrap();
        let now = Instant::now();
        let (tx, rx) = sync_channel(1);
        let mut seen = Vec::new();
        let step = session.step(
            &mut source,
            || now,
            || false,
            |origin, action| {
                seen.push((origin, action));
                match action {
                    Action::Help => Dispatch::Refused,
                    Action::Events => Dispatch::Backpressure,
                    _ => panic!("unexpected dispatch"),
                }
            },
            &tx,
        );
        assert_eq!(step, Step::Backpressure);
        assert_eq!(
            seen,
            [
                (origin(11, 22), Action::Help),
                (origin(11, 22), Action::Events)
            ]
        );
        assert_eq!(session.offset(), 15);
        assert!(rx.try_recv().is_err());

        seen.clear();
        let step = session.step(
            &mut source,
            || now,
            || false,
            |actor_route, action| {
                seen.push((actor_route, action));
                Dispatch::Accepted
            },
            &tx,
        );
        assert_eq!(step, Step::Ready);
        assert_eq!(
            seen,
            [
                (origin(11, 22), Action::Events),
                (origin(11, 22), Action::Status)
            ]
        );
        assert_eq!(session.offset(), 17);
        assert_eq!(source.calls, [(10, POLL_WAIT_SECONDS, MAX_UPDATES)]);
        let acknowledgement = rx.try_recv().unwrap();
        assert_eq!(acknowledgement.id, "query-15");
        assert_eq!(acknowledgement.requester, origin(11, 22));

        assert_eq!(
            session.step(
                &mut source,
                || now,
                || false,
                |_, _| panic!("duplicate dispatch"),
                &tx
            ),
            Step::Ready
        );
        assert_eq!(source.calls[1].0, 17);
        assert_eq!(session.offset(), 17);
    }

    #[test]
    fn equal_ids_reach_core_and_refused_callbacks_have_no_effects() {
        let mut request = callback(1, "arm");
        request["callback_query"]["message"]["chat"]["id"] = json!(11);
        let mut start = message(2, "/start", 6);
        start["message"]["chat"]["id"] = json!(11);
        let mut source = FakeSource {
            outcomes: VecDeque::from([Ok(vec![decoded(request), decoded(start)])]),
            ..FakeSource::default()
        };
        let mut session = PollSession::new(0, None).unwrap();
        let (mut core, startup_effect) =
            Orchestrator::new(DesiredState::Disarmed, &[(ActorId(11), RouteId(22))]);
        assert!(startup_effect.is_none());
        let (tx, rx) = sync_channel(1);
        let mut seen = Vec::new();
        assert_eq!(
            session.step(
                &mut source,
                Instant::now,
                || false,
                |actor_route, action| {
                    assert_eq!(actor_route, origin(11, 11));
                    seen.push(action);
                    if action == Action::Arm {
                        assert_eq!(
                            core.request(actor_route, Command::Arm),
                            ControlResult::Denied(Denial::Unauthorized)
                        );
                    }
                    Dispatch::Refused
                },
                &tx
            ),
            Step::Ready
        );
        assert_eq!(seen, [Action::Arm, Action::Start]);
        assert_eq!(session.offset(), 3);
        assert!(rx.try_recv().is_err());
        assert_eq!(
            core.request(origin(11, 22), Command::Status),
            ControlResult::Status(crate::orchestrator::Status {
                desired: DesiredState::Disarmed,
                actual: crate::orchestrator::ActualState::Disarmed,
                adapter: crate::orchestrator::AdapterAvailability::Unavailable,
                last_media_failure: None,
                recording_write_failure: None,
            })
        );
        assert!(matches!(
            core.request(origin(11, 22), Command::Arm),
            ControlResult::WriteIntent(_)
        ));
    }

    #[test]
    fn callback_acknowledgement_saturation_does_not_block_or_replay() {
        let mut source = FakeSource {
            outcomes: VecDeque::from([Ok(vec![
                decoded(callback(1, "arm")),
                decoded(callback(2, "status")),
            ])]),
            ..FakeSource::default()
        };
        let (tx, rx) = sync_channel(1);
        let mut session = PollSession::new(0, None).unwrap();
        assert_eq!(
            session.step(
                &mut source,
                Instant::now,
                || false,
                |_, _| Dispatch::Accepted,
                &tx
            ),
            Step::Ready
        );
        let acknowledgement = rx.try_recv().unwrap();
        assert_eq!(acknowledgement.id, "query-1");
        assert_eq!(acknowledgement.requester, origin(11, 22));
        assert!(rx.try_recv().is_err());
        assert_eq!(session.dropped_acknowledgements(), 1);
        assert_eq!(session.offset(), 3);
    }

    #[test]
    fn invalid_offset_stops_before_dispatch() {
        assert!(matches!(
            PollSession::new(-1, None),
            Err(Error::Terminal(Failure::InvalidOffset))
        ));
        let mut source = FakeSource {
            outcomes: VecDeque::from([Ok(vec![decoded(message(i64::MAX, "/arm", 4))])]),
            ..FakeSource::default()
        };
        let (tx, _) = sync_channel(1);
        let mut session = PollSession::new(i64::MAX, None).unwrap();
        for _ in 0..2 {
            assert_eq!(
                session.step(
                    &mut source,
                    Instant::now,
                    || false,
                    |_, _| panic!("invalid offset dispatched"),
                    &tx
                ),
                Step::Fault(Error::Terminal(Failure::InvalidOffset))
            );
        }
        assert_eq!(session.offset(), i64::MAX);
        assert_eq!(source.calls.len(), 1);
    }

    #[test]
    fn retry_backoff_caps_and_resets_after_success() {
        let retry = || Err(Error::NotStarted);
        let mut source = FakeSource {
            outcomes: (0..7)
                .map(|index| {
                    if index % 2 == 0 {
                        retry()
                    } else {
                        Err(Error::Retryable(Failure::Exchange))
                    }
                })
                .chain([Ok(vec![]), retry()])
                .collect(),
            ..FakeSource::default()
        };
        let (tx, _) = sync_channel(1);
        let mut session = PollSession::new(42, None).unwrap();
        let mut now = Instant::now();
        for seconds in [1, 2, 4, 8, 16, 30, 30] {
            let delay = Duration::from_secs(seconds);
            let step = session.step(
                &mut source,
                || now,
                || false,
                |_, _| panic!("unexpected dispatch"),
                &tx,
            );
            assert_eq!(step, Step::Waiting(delay));
            let calls = source.calls.len();
            assert_eq!(
                session.step(
                    &mut source,
                    || now,
                    || false,
                    |_, _| panic!("unexpected dispatch"),
                    &tx
                ),
                Step::Waiting(delay)
            );
            assert_eq!(source.calls.len(), calls);
            now += delay;
        }
        assert_eq!(
            session.step(
                &mut source,
                || now,
                || false,
                |_, _| panic!("unexpected dispatch"),
                &tx
            ),
            Step::Ready
        );
        assert_eq!(
            session.step(
                &mut source,
                || now,
                || false,
                |_, _| panic!("unexpected dispatch"),
                &tx
            ),
            Step::Waiting(INITIAL_BACKOFF)
        );
        assert_eq!(session.offset(), 42);
        assert!(source.calls.iter().all(|&(offset, _, _)| offset == 42));
    }

    #[test]
    fn oversized_responses_reduce_the_limit_until_one_then_fault() {
        let oversized = Error::Retryable(Failure::ResponseTooLarge);
        let limits = [100, 50, 25, 12, 6, 3, 1];
        let mut source = FakeSource {
            outcomes: limits.map(|_| Err(oversized)).into(),
            ..FakeSource::default()
        };
        let (tx, _) = sync_channel(1);
        let mut session = PollSession::new(42, None).unwrap();
        for limit in limits {
            let expected = if limit == 1 {
                Step::Fault(oversized)
            } else {
                Step::Ready
            };
            assert_eq!(
                session.step(
                    &mut source,
                    Instant::now,
                    || false,
                    |_, _| panic!("unexpected dispatch"),
                    &tx
                ),
                expected
            );
            assert_eq!(source.calls.last(), Some(&(42, POLL_WAIT_SECONDS, limit)));
            assert_eq!(session.offset(), 42);
        }
        assert_eq!(
            session.step(
                &mut source,
                Instant::now,
                || false,
                |_, _| panic!("unexpected dispatch"),
                &tx
            ),
            Step::Fault(oversized)
        );
        assert_eq!(source.calls.len(), limits.len());
    }

    #[test]
    fn terminal_errors_and_over_limit_batches_stop_without_dispatch() {
        let terminal = Error::Terminal(Failure::Rejected);
        for (response, error) in [
            (Err(terminal), terminal),
            (
                Ok((0..=MAX_UPDATES)
                    .map(|id| decoded(message(id as i64, "/arm", 4)))
                    .collect()),
                Error::Retryable(Failure::InvalidResponse),
            ),
        ] {
            let mut source = FakeSource {
                outcomes: [response].into(),
                ..FakeSource::default()
            };
            let (tx, _) = sync_channel(1);
            let mut session = PollSession::new(0, None).unwrap();
            assert_eq!(
                session.step(
                    &mut source,
                    Instant::now,
                    || false,
                    |_, _| panic!("unexpected dispatch"),
                    &tx
                ),
                Step::Fault(error)
            );
            assert_eq!(session.offset(), 0);
        }
    }

    #[test]
    fn shutdown_stops_before_poll_after_poll_and_between_dispatches() {
        struct StoppingSource<'a>(&'a Cell<bool>);

        impl PollSource for StoppingSource<'_> {
            fn poll(&mut self, _: i64, _: u32, _: usize) -> Result<Vec<Update>, Error> {
                self.0.set(true);
                Ok(vec![decoded(message(1, "/arm", 4))])
            }
        }

        let (tx, _) = sync_channel(1);
        let stop = Cell::new(false);
        let mut session = PollSession::new(0, None).unwrap();
        let mut source = StoppingSource(&stop);
        assert_eq!(
            session.step(
                &mut source,
                Instant::now,
                || stop.get(),
                |_, _| panic!("dispatch after shutdown"),
                &tx
            ),
            Step::Stopped
        );
        assert!(stop.get());
        assert_eq!(session.offset(), 0);

        let mut source = FakeSource::default();
        let mut session = PollSession::new(0, None).unwrap();
        assert_eq!(
            session.step(
                &mut source,
                Instant::now,
                || stop.get(),
                |_, _| panic!("dispatch before shutdown"),
                &tx
            ),
            Step::Stopped
        );
        assert!(source.calls.is_empty());

        stop.set(false);
        source.outcomes.push_back(Ok(vec![
            decoded(message(1, "/arm", 4)),
            decoded(message(2, "/disarm", 7)),
        ]));
        let mut session = PollSession::new(0, None).unwrap();
        assert_eq!(
            session.step(
                &mut source,
                Instant::now,
                || stop.get(),
                |_, action| {
                    assert_eq!(action, Action::Arm);
                    stop.set(true);
                    Dispatch::Accepted
                },
                &tx
            ),
            Step::Stopped
        );
        assert_eq!(session.offset(), 2);
    }
}
